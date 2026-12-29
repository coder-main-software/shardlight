// Package shardlight is an embeddable full-text search engine.
//
// An Index lives in one directory and is opened by one process at a time.
// Writes go to a write-ahead log and become searchable after Flush, or
// automatically when Options.FlushInterval is set.
package shardlight

import (
	"context"
	"encoding/json"
	"time"

	"github.com/coder-main-software/shardlight/internal/engine"
	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
)

type (
	Document  = index.Document
	Schema    = index.Schema
	Field     = index.FieldDef
	FieldType = index.FieldType
	Stats     = index.Stats

	Query      = search.Params
	Result     = search.Response
	Hit        = search.Hit
	FacetValue = search.FacetValue
	AggSpec    = search.AggSpec
	Agg        = search.Agg
	Bucket     = search.Bucket
	Suggestion = search.Suggestion

	// QueryError reports a query that could not be parsed or validated.
	QueryError = engine.QueryError
)

const (
	Text    = index.Text
	Keyword = index.Keyword
	Numeric = index.Numeric
)

var ErrClosed = index.ErrClosed

// DefaultSchema has title and body text fields plus a few keyword and numeric
// fields. It is used when Options.Schema is nil.
func DefaultSchema() *Schema { return index.DefaultSchema() }

// Limit sets Query.Size, which is a pointer so that zero and unset differ.
func Limit(n int) *int { return &n }

type Options struct {
	Shards        int           // fixed when the index is created; default 1
	Schema        *Schema       // fixed when the index is created
	FlushInterval time.Duration // 0 disables background flushing
	CacheSize     int           // cached results (shared, so treat them as read-only); 0 disables
	SyncWrites    bool          // fsync the log on every Add and Delete
}

// Index is safe for concurrent use.
type Index struct{ e *engine.Engine }

// Open opens or creates the index in dir. opts may be nil.
func Open(dir string, opts *Options) (*Index, error) {
	var o Options
	if opts != nil {
		o = *opts
	}
	e, err := engine.Open(dir, engine.Config{
		Shards:        o.Shards,
		Schema:        o.Schema,
		FlushInterval: o.FlushInterval,
		CacheSize:     o.CacheSize,
		Index:         index.Options{SyncWrites: o.SyncWrites},
	})
	if err != nil {
		return nil, err
	}
	return &Index{e}, nil
}

// Add inserts documents, replacing any with the same ID.
func (x *Index) Add(docs ...Document) error { return x.e.Index(docs...) }

func (x *Index) Delete(id string) error { return x.e.Delete(id) }

// Get returns a document, including one that has not been flushed yet.
// Numbers come back as float64, as with encoding/json.
func (x *Index) Get(id string) (Document, bool, error) {
	var d Document
	raw, ok, err := x.e.Get(id)
	if err != nil || !ok {
		return d, false, err
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return d, false, err
	}
	return d, true, nil
}

func (x *Index) Search(ctx context.Context, q Query) (*Result, error) { return x.e.Search(ctx, q) }

// Suggest completes a word prefix, most frequent words first.
func (x *Index) Suggest(prefix string, limit int) []Suggestion { return x.e.Suggest(prefix, limit) }

// Flush commits buffered writes and makes them searchable.
func (x *Index) Flush() error { return x.e.Flush() }

// Compact flushes, merges each shard into one segment and drops deleted documents.
func (x *Index) Compact() error { return x.e.ForceMerge() }

// Stats returns one entry per shard.
func (x *Index) Stats() []Stats { return x.e.Stats() }

// Close flushes and releases the directory.
func (x *Index) Close() error { return x.e.Close() }
