// Package engine combines shards into a complete search engine.
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
)

type Config struct {
	Shards        int           // only used when the index is created
	Schema        *index.Schema // only used when the index is created
	Index         index.Options
	FlushInterval time.Duration // > 0 flushes periodically (near-real-time search)
	CacheSize     int           // cached search responses; 0 disables the cache
}

type meta struct {
	Shards int           `json:"shards"`
	Schema *index.Schema `json:"schema"`
}

type Engine struct {
	schema *index.Schema
	shards []*index.Shard
	stop   chan struct{}
	wg     sync.WaitGroup
	once   sync.Once
	cache  *lru // nil when disabled
	closed atomic.Bool
}

func Open(dir string, cfg Config) (*Engine, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "engine.json")
	var m meta
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		m = meta{Shards: max(1, cfg.Shards), Schema: cfg.Schema}
		if m.Schema == nil {
			m.Schema = index.DefaultSchema()
		}
		if err := m.Schema.Validate(); err != nil {
			return nil, err
		}
		if raw, err = json.MarshalIndent(m, "", "  "); err != nil {
			return nil, err
		}
		if err := index.WriteFileAtomic(path, raw); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, fmt.Errorf("corrupt engine.json: %w", err)
		}
		if m.Shards < 1 || m.Schema == nil {
			return nil, errors.New("invalid engine.json")
		}
		if cfg.Schema != nil && !sameSchema(cfg.Schema, m.Schema) {
			return nil, errors.New("schema differs from the one the index was created with; reindex into a new directory")
		}
	}
	e := &Engine{schema: m.Schema, stop: make(chan struct{})}
	if cfg.CacheSize > 0 {
		e.cache = newLRU(cfg.CacheSize)
	}
	for i := range m.Shards {
		s, err := index.Open(filepath.Join(dir, fmt.Sprintf("shard-%03d", i)), m.Schema, cfg.Index)
		if err != nil {
			e.Close()
			return nil, fmt.Errorf("open shard %d: %w", i, err)
		}
		e.shards = append(e.shards, s)
	}
	if cfg.FlushInterval > 0 {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			t := time.NewTicker(cfg.FlushInterval)
			defer t.Stop()
			for {
				select {
				case <-e.stop:
					return
				case <-t.C:
					if err := e.Flush(); err != nil {
						log.Printf("background flush failed: %v", err)
					}
				}
			}
		}()
	}
	return e, nil
}

func sameSchema(a, b *index.Schema) bool {
	x, errA := json.Marshal(a)
	y, errB := json.Marshal(b)
	return errA == nil && errB == nil && bytes.Equal(x, y)
}

func (e *Engine) Schema() *index.Schema { return e.schema }

func (e *Engine) route(id string) int {
	h := fnv.New32a()
	h.Write([]byte(id))
	return int(h.Sum32() % uint32(len(e.shards)))
}

// each runs fn on every shard in parallel.
func (e *Engine) each(fn func(i int, s *index.Shard) error) error {
	errs := make([]error, len(e.shards))
	var wg sync.WaitGroup
	for i, s := range e.shards {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = fn(i, s)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Index inserts or replaces documents. Nothing is written unless all are valid.
func (e *Engine) Index(docs ...index.Document) error {
	groups := make([][]index.Document, len(e.shards))
	for _, d := range docs {
		i := e.route(d.ID)
		groups[i] = append(groups[i], d)
	}
	batches := make([]*index.Batch, len(e.shards))
	if err := e.each(func(i int, s *index.Shard) (err error) {
		if len(groups[i]) > 0 {
			if batches[i], err = s.Prepare(groups[i]); err != nil {
				err = &InputError{err}
			}
		}
		return err
	}); err != nil {
		return err
	}
	return e.each(func(i int, s *index.Shard) error {
		if batches[i] == nil {
			return nil
		}
		return s.Apply(batches[i])
	})
}

func (e *Engine) Delete(id string) error { return e.shards[e.route(id)].Delete(id) }

func (e *Engine) Get(id string) ([]byte, bool, error) { return e.shards[e.route(id)].Get(id) }

func (e *Engine) Flush() error {
	return e.each(func(_ int, s *index.Shard) error { return s.Flush() })
}

func (e *Engine) ForceMerge() error {
	return e.each(func(_ int, s *index.Shard) error {
		if err := s.Flush(); err != nil {
			return err
		}
		return s.ForceMerge()
	})
}

// Acquire returns the searchable segments of all shards. Call release when done.
func (e *Engine) Acquire() ([]index.SegmentView, func()) {
	var all []index.SegmentView
	releases := make([]func(), len(e.shards))
	for i, s := range e.shards {
		var views []index.SegmentView
		views, releases[i] = s.Acquire()
		all = append(all, views...)
	}
	return all, func() {
		for _, r := range releases {
			r()
		}
	}
}

func (e *Engine) generation() string {
	var b []byte
	for _, s := range e.shards {
		b = strconv.AppendUint(append(b, '.'), s.Generation(), 36)
	}
	return string(b)
}

// Search validates, executes and caches a request.
func (e *Engine) Search(ctx context.Context, p search.Params) (*search.Response, error) {
	if e.closed.Load() {
		return nil, index.ErrClosed
	}
	req, err := p.Request(e.schema)
	if err != nil {
		return nil, &QueryError{err}
	}
	var key string
	if e.cache != nil {
		raw, err := json.Marshal(p)
		if err != nil {
			return nil, err
		}
		// Generation is read before Acquire so a racing commit can't leave a stale entry.
		key = e.generation() + string(raw)
		if res, ok := e.cache.get(key); ok {
			hit := *res
			hit.Cached, hit.TookMicros = true, 0
			return &hit, nil
		}
	}
	segs, release := e.Acquire()
	defer release()
	res, err := search.Execute(ctx, segs, req)
	if err != nil {
		if errors.Is(err, search.ErrTooManyBuckets) {
			return nil, &QueryError{err}
		}
		return nil, err
	}
	if res.Total == 0 {
		res.DidYouMean = search.DidYouMean(segs, p.Q)
	}
	if e.cache != nil {
		e.cache.put(key, res)
	}
	return res, nil
}

// LocalStats is phase one of a distributed search: local statistics for a query.
func (e *Engine) LocalStats(p search.Params) (*search.Stats, error) {
	req, err := p.Request(e.schema)
	if err != nil {
		return nil, &QueryError{err}
	}
	segs, release := e.Acquire()
	defer release()
	return search.LocalStats(segs, req.Query), nil
}

// SearchShard is phase two: it scores with cluster-wide statistics and returns
// every candidate the coordinator needs to merge.
func (e *Engine) SearchShard(ctx context.Context, p search.Params, global *search.Stats) (*search.Response, error) {
	req, err := p.Request(e.schema)
	if err != nil {
		return nil, &QueryError{err}
	}
	req.Size, req.From, req.Global, req.AllFacets = req.From+req.Size, 0, global, true
	segs, release := e.Acquire()
	defer release()
	res, err := search.Execute(ctx, segs, req)
	if errors.Is(err, search.ErrTooManyBuckets) {
		return nil, &QueryError{err}
	}
	return res, err
}

// Suggest completes a word prefix.
func (e *Engine) Suggest(prefix string, limit int) []search.Suggestion {
	segs, release := e.Acquire()
	defer release()
	return search.Suggest(segs, prefix, limit)
}

// InputError marks an invalid document (HTTP 400), as opposed to a server fault.
type InputError struct{ Err error }

func (e *InputError) Error() string { return e.Err.Error() }
func (e *InputError) Unwrap() error { return e.Err }

// QueryError marks invalid user input (HTTP 400).
type QueryError struct{ Err error }

func (q *QueryError) Error() string { return "invalid query: " + q.Err.Error() }
func (q *QueryError) Unwrap() error { return q.Err }

// CacheCounters returns result cache hits and misses.
func (e *Engine) CacheCounters() (hits, misses uint64) {
	if e.cache == nil {
		return 0, 0
	}
	return e.cache.counters()
}

func (e *Engine) Stats() []index.Stats {
	out := make([]index.Stats, len(e.shards))
	for i, s := range e.shards {
		out[i] = s.Stats()
	}
	return out
}

func (e *Engine) Close() (err error) {
	e.once.Do(func() {
		e.closed.Store(true)
		close(e.stop)
		e.wg.Wait()
		for _, s := range e.shards {
			err = errors.Join(err, s.Close())
		}
	})
	return err
}
