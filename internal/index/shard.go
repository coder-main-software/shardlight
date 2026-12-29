package index

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

type Options struct {
	MaxBufferedDocs int  // flush automatically once this many documents are buffered
	MergeFactor     int  // merge when a tier holds this many segments
	SyncWrites      bool // fsync the WAL on every batch
	SkipChecksum    bool // skip full-file verification on open (faster startup for large indexes)
}

func (o Options) withDefaults() Options {
	if o.MaxBufferedDocs <= 0 {
		o.MaxBufferedDocs = 5000
	}
	if o.MergeFactor < 2 {
		o.MergeFactor = 8
	}
	return o
}

// SegmentView is a segment plus its deletion bitmap at one point in time.
type SegmentView struct {
	*Segment
	Deleted Bitmap
}

func (v SegmentView) Live() int { return v.NumDocs() - v.Deleted.Count() }

type manifest struct {
	NextSeg  uint64 `json:"next_seg"`
	Segments []struct {
		Name    string `json:"name"`
		Deleted Bitmap `json:"deleted"`
	} `json:"segments"`
}

// Shard is an independently writable index partition.
type Shard struct {
	dir    string
	schema *Schema
	opts   Options

	mu       sync.Mutex // guards the mutable state below
	buf      map[string]*analyzedDoc
	deletes  map[string]bool // ids to delete from older segments at commit
	seq      uint64
	log      *wal
	lock     *os.File
	segments []SegmentView // writer state; identical to the published view
	nextSeg  uint64
	closed   bool

	viewMu  sync.Mutex // guards view and gen only, so searches never wait on a flush
	view    []SegmentView
	gen     uint64
	mergeMu sync.Mutex // only one merge runs at a time
	mergeCh chan struct{}
	done    chan struct{}
	wg      sync.WaitGroup
	lastErr atomic.Value // last background merge error
}

var ErrClosed = errors.New("index is closed")

func Open(dir string, schema *Schema, opts Options) (_ *Shard, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Shard{dir: dir, schema: schema, opts: opts.withDefaults(), nextSeg: 1,
		buf: map[string]*analyzedDoc{}, deletes: map[string]bool{},
		mergeCh: make(chan struct{}, 1), done: make(chan struct{})}
	if s.lock, err = lockDir(filepath.Join(dir, "LOCK")); err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			s.lock.Close()
		}
	}()
	if err = s.loadManifest(); err != nil {
		return nil, err
	}
	s.log, err = openWAL(filepath.Join(dir, "wal.log"), func(r walRecord) error {
		switch {
		case r.Op == "add" && r.Doc != nil:
			a, err := analyze(schema, *r.Doc)
			if err != nil {
				return fmt.Errorf("replay WAL: %w", err)
			}
			s.bufferAdd(a)
		case r.Op == "del":
			s.bufferDelete(r.ID)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.publish(s.segments)
	s.wg.Add(1)
	go s.mergeLoop()
	return s, nil
}

func (s *Shard) loadManifest() error {
	var m manifest
	raw, err := os.ReadFile(filepath.Join(s.dir, "manifest.json"))
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	default:
		if err := json.Unmarshal(raw, &m); err != nil {
			return fmt.Errorf("corrupt manifest: %w", err)
		}
		s.nextSeg = m.NextSeg
	}
	live := map[string]bool{}
	for _, e := range m.Segments {
		seg, err := openSegmentFile(e.Name, filepath.Join(s.dir, e.Name), !s.opts.SkipChecksum)
		if err != nil {
			return err
		}
		live[e.Name] = true
		s.segments = append(s.segments, SegmentView{seg, e.Deleted})
	}
	// Remove orphan files left by a crash.
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		if strings.HasSuffix(n, ".tmp") || (strings.HasSuffix(n, ".seg") && !live[n]) {
			if err := os.Remove(filepath.Join(s.dir, n)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Acquire returns a consistent point-in-time view. The segments stay mapped
// until release is called, even if a merge replaces them meanwhile.
func (s *Shard) Acquire() (views []SegmentView, release func()) {
	s.viewMu.Lock()
	views = slices.Clone(s.view)
	retain(views)
	s.viewMu.Unlock()
	return views, sync.OnceFunc(func() { releaseAll(views) })
}

// Generation changes whenever the searchable content changes.
func (s *Shard) Generation() uint64 {
	s.viewMu.Lock()
	defer s.viewMu.Unlock()
	return s.gen
}

func retain(views []SegmentView) {
	for _, v := range views {
		v.retain()
	}
}

func releaseAll(views []SegmentView) {
	for _, v := range views {
		v.release()
	}
}

func (s *Shard) publish(next []SegmentView) {
	next = slices.Clone(next)
	retain(next)
	s.viewMu.Lock()
	old := s.view
	s.view = next
	s.gen++
	s.viewMu.Unlock()
	releaseAll(old)
}

func (s *Shard) bufferAdd(a *analyzedDoc) {
	s.seq++
	a.seq = s.seq
	s.buf[a.id] = a
	s.deletes[a.id] = true // supersede older versions
}

func (s *Shard) bufferDelete(id string) {
	delete(s.buf, id)
	s.deletes[id] = true
}

// Batch is a set of analyzed and validated documents that is not yet written.
type Batch struct {
	docs []*analyzedDoc
	recs []walRecord
}

// Prepare analyzes outside the lock so writers use all cores. One invalid document fails the batch.
func (s *Shard) Prepare(docs []Document) (*Batch, error) {
	b := &Batch{docs: make([]*analyzedDoc, len(docs)), recs: make([]walRecord, len(docs))}
	for i := range docs {
		a, err := analyze(s.schema, docs[i])
		if err != nil {
			return nil, err
		}
		b.docs[i], b.recs[i] = a, walRecord{Op: "add", Doc: &docs[i]}
	}
	return b, nil
}

// Apply logs the batch and buffers it. Documents become searchable after a flush.
func (s *Shard) Apply(b *Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if err := s.log.append(b.recs, s.opts.SyncWrites); err != nil {
		return err
	}
	for _, a := range b.docs {
		s.bufferAdd(a)
	}
	if len(s.buf) >= s.opts.MaxBufferedDocs {
		return s.flushLocked()
	}
	return nil
}

// Add inserts or replaces documents.
func (s *Shard) Add(docs ...Document) error {
	b, err := s.Prepare(docs)
	if err != nil {
		return err
	}
	return s.Apply(b)
}

func (s *Shard) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if err := s.log.append([]walRecord{{Op: "del", ID: id}}, s.opts.SyncWrites); err != nil {
		return err
	}
	s.bufferDelete(id)
	return nil
}

// Get is a real-time read: it sees writes that are not flushed yet.
func (s *Shard) Get(id string) ([]byte, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, ErrClosed
	}
	if a, ok := s.buf[id]; ok {
		return a.source, true, nil
	}
	if s.deletes[id] {
		return nil, false, nil
	}
	for _, v := range s.segments {
		if d, ok := v.DocNum(id); ok && !v.Deleted.Has(d) {
			src, err := v.Source(d)
			return src, err == nil, err
		}
	}
	return nil, false, nil
}

// Flush atomically commits the buffer, making it durable and searchable.
func (s *Shard) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.flushLocked()
}

func (s *Shard) flushLocked() error {
	if len(s.buf) == 0 && len(s.deletes) == 0 {
		return nil
	}
	var next []SegmentView
	for _, v := range s.segments {
		bm, changed := v.Deleted, false
		for id := range s.deletes {
			if d, ok := v.DocNum(id); ok && !bm.Has(d) {
				if !changed {
					bm, changed = v.Deleted.Clone(), true
				}
				bm.Set(d)
			}
		}
		if nv := (SegmentView{v.Segment, bm}); nv.Live() > 0 {
			next = append(next, nv)
		}
	}
	nextSeg := s.nextSeg
	if len(s.buf) > 0 {
		seg, err := s.writeSegment(nextSeg, buildData(s.schema, s.buf))
		if err != nil {
			return err
		}
		nextSeg++
		next = append(next, SegmentView{seg, NewBitmap(seg.NumDocs())})
	}
	if err := s.commit(next, nextSeg); err != nil {
		if nextSeg != s.nextSeg { // the new segment was never published
			_ = next[len(next)-1].unmap()
		}
		return err
	}
	clear(s.buf)
	clear(s.deletes)
	// A crash here is safe: replaying the WAL is idempotent.
	if err := s.log.truncate(0); err != nil {
		return err
	}
	select {
	case s.mergeCh <- struct{}{}:
	default:
	}
	return nil
}

// commit atomically replaces the manifest, publishes the view and removes dead segment files.
func (s *Shard) commit(next []SegmentView, nextSeg uint64) error {
	m := manifest{NextSeg: nextSeg}
	keep := map[string]bool{}
	for _, v := range next {
		m.Segments = append(m.Segments, struct {
			Name    string `json:"name"`
			Deleted Bitmap `json:"deleted"`
		}{v.Name, v.Deleted})
		keep[v.Name] = true
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if err := WriteFileAtomic(filepath.Join(s.dir, "manifest.json"), raw); err != nil {
		return err
	}
	old := s.segments
	s.segments, s.nextSeg = next, max(s.nextSeg, nextSeg)
	s.publish(next)
	for _, v := range old {
		if !keep[v.Name] {
			// Readers keep their mappings, so unlinking is safe; leftovers are removed on the next open.
			_ = os.Remove(filepath.Join(s.dir, v.Name))
		}
	}
	return nil
}

func (s *Shard) writeSegment(n uint64, d *segmentData) (*Segment, error) {
	data, err := encodeSegment(d)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("%012d.seg", n)
	if err := WriteFileAtomic(filepath.Join(s.dir, name), data); err != nil {
		return nil, err
	}
	return openSegmentFile(name, filepath.Join(s.dir, name), false)
}

// WriteFileAtomic writes a temp file, fsyncs it, renames it and fsyncs the directory.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// WordsField holds unstemmed surface words; it powers suggestions and spelling correction.
const WordsField = "_words"

// buildData turns the buffer into encoder input.
func buildData(schema *Schema, buf map[string]*analyzedDoc) *segmentData {
	docs := make([]*analyzedDoc, 0, len(buf))
	for _, a := range buf {
		docs = append(docs, a)
	}
	sort.Slice(docs, func(i, j int) bool { return docs[i].seq < docs[j].seq })
	n := len(docs)
	d := newSegmentData()
	for _, a := range docs {
		d.ids = append(d.ids, a.id)
		d.sources = append(d.sources, a.source)
	}
	inverted := func(name string) {
		fd := &fieldData{lengths: make([]uint32, n)}
		postings := map[string][]Posting{}
		for i, a := range docs {
			fd.lengths[i] = a.lengths[name]
			for term, pos := range a.terms[name] {
				postings[term] = append(postings[term], Posting{uint32(i), pos})
			}
		}
		for _, term := range sortedKeys(postings) {
			fd.terms = append(fd.terms, termData{term, postings[term]})
		}
		d.fields[name] = fd
	}
	inverted(WordsField)
	for _, f := range schema.Fields {
		if f.Type == Numeric {
			c := &numericData{values: make([]float64, n), present: make([]bool, n)}
			for i, a := range docs {
				c.values[i], c.present[i] = a.numbers[f.Name]
			}
			d.numeric[f.Name] = c
			continue
		}
		inverted(f.Name)
		if f.Type == Keyword {
			col := make([][]string, n)
			for i, a := range docs {
				col[i] = a.keywords[f.Name]
			}
			d.keywords[f.Name] = col
		}
	}
	return d
}

// Stats describes the state of a shard.
type Stats struct {
	Segments, LiveDocs, DeletedDocs, BufferedDocs, Bytes int
	MergeError                                           string `json:",omitempty"`
}

func (s *Shard) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Stats{Segments: len(s.segments), BufferedDocs: len(s.buf)}
	for _, v := range s.segments {
		st.LiveDocs += v.Live()
		st.DeletedDocs += v.Deleted.Count()
		st.Bytes += v.SizeBytes()
	}
	st.MergeError, _ = s.lastErr.Load().(string)
	return st
}

// Close stops merging, commits the buffer and releases the lock.
func (s *Shard) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()
	close(s.done)
	s.wg.Wait()
	s.mergeMu.Lock() // wait for a manually triggered merge
	defer s.mergeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.flushLocked()
	s.publish(nil) // outstanding readers keep their own references
	s.segments = nil
	return errors.Join(err, s.log.f.Close(), s.lock.Close())
}
