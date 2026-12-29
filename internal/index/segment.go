package index

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"
	"sync/atomic"
)

// Segment is an open read-only segment, safe for concurrent use. Its memory
// mapping is reference counted and every string it returns is a copy.
type Segment struct {
	Name  string
	data  []byte
	toc   toc
	refs  atomic.Int32
	unmap func() error
}

func openSegmentFile(name, path string, verify bool) (*Segment, error) {
	data, unmap, err := mapFile(path)
	if err != nil {
		return nil, err
	}
	s, err := parseSegment(name, data, verify)
	if err != nil {
		return nil, errors.Join(err, unmap())
	}
	s.unmap = unmap
	return s, nil
}

func parseSegment(name string, data []byte, verify bool) (*Segment, error) {
	n := len(data)
	if n < len(magic)+footerSize || string(data[:4]) != magic || string(data[n-4:]) != magic {
		return nil, fmt.Errorf("segment %s: unsupported or damaged format (want %s; older indexes must be rebuilt)", name, magic)
	}
	body := data[:n-footerSize]
	if verify && crc32.ChecksumIEEE(body) != binary.LittleEndian.Uint32(data[n-8:]) {
		return nil, fmt.Errorf("segment %s: checksum mismatch", name)
	}
	off := binary.LittleEndian.Uint64(data[n-footerSize:])
	if off > uint64(len(body)) {
		return nil, fmt.Errorf("segment %s: TOC offset out of range", name)
	}
	s := &Segment{Name: name, data: data, unmap: func() error { return nil }}
	if err := gob.NewDecoder(bytes.NewReader(body[off:])).Decode(&s.toc); err != nil {
		return nil, fmt.Errorf("segment %s: %w", name, err)
	}
	return s, nil
}

func (s *Segment) retain() { s.refs.Add(1) }

func (s *Segment) release() {
	if s.refs.Add(-1) == 0 {
		_ = s.unmap()
	}
}

func (s *Segment) bytes(sec section) []byte { return s.data[sec.Off : sec.Off+sec.Len] }

func (s *Segment) NumDocs() int   { return s.toc.Docs }
func (s *Segment) SizeBytes() int { return len(s.data) }

func (s *Segment) tableEntry(sec section, i uint32) []byte {
	t := s.bytes(sec)
	lo := binary.LittleEndian.Uint32(t[4*i:])
	hi := binary.LittleEndian.Uint32(t[4*i+4:])
	blob := t[4*(s.toc.Docs+1):]
	return blob[lo:hi]
}

// IDBytes returns the id without copying. It is valid only while the segment is acquired.
func (s *Segment) IDBytes(doc uint32) []byte { return s.tableEntry(s.toc.IDs, doc) }
func (s *Segment) ID(doc uint32) string      { return string(s.IDBytes(doc)) }

// DocNum finds a document by id with a binary search; no per-document heap map is needed.
func (s *Segment) DocNum(id string) (uint32, bool) {
	order := s.bytes(s.toc.SortedIDs)
	at := func(i int) uint32 { return binary.LittleEndian.Uint32(order[4*i:]) }
	i := sort.Search(s.toc.Docs, func(i int) bool { return string(s.IDBytes(at(i))) >= id })
	if i < s.toc.Docs && string(s.IDBytes(at(i))) == id {
		return at(i), true
	}
	return 0, false
}

// Lengths is a column of per-document field lengths.
type Lengths []byte

func (l Lengths) At(doc uint32) uint32 {
	if int(doc)*4+4 > len(l) {
		return 0
	}
	return binary.LittleEndian.Uint32(l[4*doc:])
}

func (s *Segment) FieldStats(field string) (Lengths, uint64) {
	if f := s.toc.Fields[field]; f != nil {
		return Lengths(s.bytes(f.Lengths)), f.SumLen
	}
	return nil, 0
}

type NumericColumn struct{ present, values []byte }

func (c *NumericColumn) Get(doc uint32) (float64, bool) {
	if binary.LittleEndian.Uint64(c.present[8*(doc/64):])&(1<<(doc%64)) == 0 {
		return 0, false
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(c.values[8*doc:])), true
}

// Numeric returns the column, or nil if this segment has no such field.
func (s *Segment) Numeric(field string) *NumericColumn {
	sec, ok := s.toc.Numeric[field]
	if !ok {
		return nil
	}
	b := s.bytes(sec)
	words := 8 * ((s.toc.Docs + 63) / 64)
	return &NumericColumn{b[:words], b[words:]}
}

func (s *Segment) Keywords(field string, doc uint32) []string {
	sec, ok := s.toc.Keywords[field]
	if !ok {
		return nil
	}
	r := &byteReader{b: s.tableEntry(sec, doc)}
	out := make([]string, r.uvarint())
	for i := range out {
		n := int(r.uvarint())
		out[i] = string(r.b[r.i : r.i+n])
		r.i += n
	}
	return out
}

// Source decompresses and returns the stored JSON of a document.
func (s *Segment) Source(doc uint32) ([]byte, error) {
	if int(doc) >= s.NumDocs() {
		return nil, fmt.Errorf("docnum %d out of range", doc)
	}
	raw, err := io.ReadAll(flate.NewReader(bytes.NewReader(s.bytes(s.toc.Stored[doc/storedSize]))))
	if err != nil {
		return nil, err
	}
	for i := uint32(0); ; i++ {
		n, k := binary.Uvarint(raw)
		if k <= 0 || uint64(len(raw)-k) < n {
			return nil, errors.New("damaged stored block")
		}
		if i == doc%storedSize {
			return raw[k : k+int(n)], nil
		}
		raw = raw[k+int(n):]
	}
}
