package search

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/json"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder-main-software/shardlight/internal/index"
)

type Request struct {
	Query      Query
	From, Size int
	SortField  string // empty sorts by relevance
	Ascending  bool
	RankField  string // static quality signal, e.g. pagerank
	RankWeight float64
	Facets     []string
	FacetSize  int
	Aggs       []AggSpec
	Highlight  []string
	ExactTotal bool    // require an exact hit count (disables WAND pruning)
	After      *Cursor // return hits ranked strictly after this one

	Global    *Stats // cluster-wide statistics; nil means use local ones
	AllFacets bool   // do not truncate facets (a coordinator merges them first)

	sortSpec string
}

type Hit struct {
	ID         string              `json:"id"`
	Score      float64             `json:"score"`
	SortKey    float64             `json:"sort_key"`
	Fields     map[string]any      `json:"fields,omitempty"`
	Highlights map[string][]string `json:"highlights,omitempty"`
}

type FacetValue struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

type Response struct {
	Total      int                     `json:"total"`
	Relation   string                  `json:"total_relation"` // eq | gte
	Hits       []Hit                   `json:"hits"`
	Facets     map[string][]FacetValue `json:"facets,omitempty"`
	Aggs       map[string]*Agg         `json:"aggs,omitempty"`
	NextCursor string                  `json:"next_cursor,omitempty"`
	DidYouMean string                  `json:"did_you_mean,omitempty"`
	Algorithm  string                  `json:"algorithm"`
	Query      string                  `json:"rewritten_query"`
	TookMicros int64                   `json:"took_us"`
	Cached     bool                    `json:"cached,omitempty"`
}

// MissingKey is the sort key of documents without the sort field. It is finite
// so that it survives JSON encoding.
const MissingKey = -math.MaxFloat64

type candidate struct {
	key, score float64 // larger key ranks first
	id         []byte  // tie-break; independent of segment and shard layout
	seg        int
	doc        uint32
}

func compare(a, b candidate) int { // negative when a ranks before b
	return cmp.Or(cmp.Compare(b.key, a.key), bytes.Compare(a.id, b.id))
}

type candHeap []candidate

func (h candHeap) Len() int           { return len(h) }
func (h candHeap) Less(i, j int) bool { return compare(h[i], h[j]) > 0 }
func (h candHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *candHeap) Push(x any)        { *h = append(*h, x.(candidate)) }
func (h *candHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type topK struct {
	k, seg, seen int
	view         index.SegmentView
	after        *Cursor
	h            candHeap
}

// threshold is the key a document must reach to matter.
func (t *topK) threshold() float64 {
	if len(t.h) < t.k {
		return math.Inf(-1)
	}
	return t.h[0].key
}

func (t *topK) offer(key, score float64, doc uint32) {
	t.seen++ // counts every match, including those before the cursor
	if t.after != nil && key > t.after.Key {
		return
	}
	if len(t.h) == t.k && key < t.h[0].key {
		return
	}
	c := candidate{key, score, t.view.IDBytes(doc), t.seg, doc}
	if t.after != nil && key == t.after.Key && string(c.id) <= t.after.ID {
		return
	}
	if len(t.h) < t.k {
		heap.Push(&t.h, c)
	} else if compare(c, t.h[0]) < 0 {
		t.h[0] = c
		heap.Fix(&t.h, 0)
	}
}

type segResult struct {
	top    topK
	facets map[string]map[string]int
	aggs   []*aggCollector
	err    error
}

// MaxWindow limits deep pagination; use cursors beyond it.
const MaxWindow = 10000

// LocalStats is phase one of a distributed search.
func LocalStats(segs []index.SegmentView, q Query) *Stats {
	return gatherStats(rewrite(q, segs), segs)
}

// Execute runs a request over segments, which may come from any number of
// shards. The caller must keep the segments acquired until it returns.
func Execute(ctx context.Context, segs []index.SegmentView, req Request) (*Response, error) {
	start := time.Now()
	req.Size = min(max(req.Size, 0), MaxWindow)
	req.From = min(max(req.From, 0), MaxWindow-req.Size)
	if req.FacetSize <= 0 {
		req.FacetSize = 10
	}
	q := rewrite(req.Query, segs)
	st := req.Global
	if st == nil {
		st = gatherStats(q, segs)
	}

	// A pure term disjunction is evaluated as a flat one by both algorithms, so
	// floating point sums (and therefore tie-breaks) are identical.
	var terms []TermQuery
	flat := flatten(q, 1, &terms) && len(terms) > 0
	useWand := flat && !req.ExactTotal && req.SortField == "" && req.RankField == "" &&
		len(req.Facets) == 0 && len(req.Aggs) == 0 && req.After == nil

	results := make([]segResult, len(segs))
	shared := newThreshold()
	var wg sync.WaitGroup
	slots := make(chan struct{}, runtime.GOMAXPROCS(0))
	for i := range segs {
		wg.Add(1)
		slots <- struct{}{}
		go func() {
			defer func() { <-slots; wg.Done() }()
			r, s := &results[i], segs[i]
			r.top = topK{k: max(1, req.From+req.Size), seg: i, view: s, after: req.After}
			if useWand {
				r.err = blockMaxWand(terms, s, st, &r.top, shared, ctx.Err)
				return
			}
			var it iterator
			if flat {
				subs := make([]iterator, len(terms))
				for j := range terms {
					subs[j] = build(&terms[j], s, st, 1)
				}
				it = newDisj(subs, 1)
			} else {
				it = build(q, s, st, 1)
			}
			r.err = collect(ctx, it, s, &req, r)
		}()
	}
	wg.Wait()

	resp := &Response{Relation: "eq", Algorithm: "exhaustive", Query: q.String(), Hits: []Hit{}}
	if useWand {
		resp.Algorithm = "block-max-wand"
		// Nothing is skipped until some segment fills its heap; until then the count is exact.
		if !math.IsInf(shared.load(), -1) {
			resp.Relation = "gte"
		}
	}
	var all []candidate
	counts := map[string]map[string]int{}
	for _, a := range req.Aggs {
		if resp.Aggs == nil {
			resp.Aggs = map[string]*Agg{}
		}
		resp.Aggs[a.Field] = &Agg{}
	}
	for i := range results {
		r := &results[i]
		if r.err != nil {
			return nil, r.err
		}
		resp.Total += r.top.seen
		all = append(all, r.top.h...)
		for f, m := range r.facets {
			if counts[f] == nil {
				counts[f] = map[string]int{}
			}
			for v, n := range m {
				counts[f][v] += n
			}
		}
		for _, c := range r.aggs {
			if err := resp.Aggs[c.spec.Field].Merge(&c.agg); err != nil {
				return nil, err
			}
		}
	}
	for _, a := range resp.Aggs {
		a.Finish()
	}
	slices.SortFunc(all, compare)

	matchTerms := map[string]map[string]bool{}
	collectTerms(q, func(f, t string) {
		if matchTerms[f] == nil {
			matchTerms[f] = map[string]bool{}
		}
		matchTerms[f][t] = true
	})
	page := all[min(req.From, len(all)):min(req.From+req.Size, len(all))]
	for _, c := range page {
		src, err := segs[c.seg].Source(c.doc)
		if err != nil {
			return nil, err
		}
		var d index.Document
		if err := json.Unmarshal(src, &d); err != nil {
			return nil, err
		}
		hit := Hit{ID: d.ID, Score: c.score, SortKey: c.key, Fields: d.Fields}
		for _, f := range req.Highlight {
			if frags := highlight(d.Fields[f], matchTerms[f]); len(frags) > 0 {
				if hit.Highlights == nil {
					hit.Highlights = map[string][]string{}
				}
				hit.Highlights[f] = frags
			}
		}
		resp.Hits = append(resp.Hits, hit)
	}
	if req.Size > 0 && len(page) == req.Size {
		last := page[len(page)-1]
		resp.NextCursor = Cursor{last.key, string(last.id), req.sortSpec}.Encode()
	}
	for _, f := range req.Facets {
		size := req.FacetSize
		if req.AllFacets {
			size = math.MaxInt
		}
		if resp.Facets == nil {
			resp.Facets = map[string][]FacetValue{}
		}
		resp.Facets[f] = TopFacets(counts[f], size)
	}
	resp.TookMicros = time.Since(start).Microseconds()
	return resp, nil
}

// TopFacets orders facet counts and keeps the first size values.
func TopFacets(counts map[string]int, size int) []FacetValue {
	values := []FacetValue{}
	for v, n := range counts {
		values = append(values, FacetValue{v, n})
	}
	slices.SortFunc(values, func(a, b FacetValue) int {
		return cmp.Or(b.Count-a.Count, strings.Compare(a.Value, b.Value))
	})
	return values[:min(len(values), size)]
}

// collect drains an iterator for one segment.
func collect(ctx context.Context, it iterator, s index.SegmentView, req *Request, r *segResult) error {
	var rank, order *index.NumericColumn
	if req.RankField != "" {
		rank = s.Numeric(req.RankField)
	}
	if req.SortField != "" {
		order = s.Numeric(req.SortField)
	}
	for _, a := range req.Aggs {
		r.aggs = append(r.aggs, &aggCollector{spec: a, column: s.Numeric(a.Field)})
	}
	r.facets = map[string]map[string]int{}
	for doc, n := it.Doc(), 0; doc != noMore; doc, n = it.Next(), n+1 {
		if n%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		if s.Deleted.Has(doc) {
			continue
		}
		score := it.Score()
		if rank != nil {
			if v, ok := rank.Get(doc); ok {
				score += req.RankWeight * math.Log1p(math.Max(0, v))
			}
		}
		key := score
		if req.SortField != "" {
			key = MissingKey // missing values sort last
			if order != nil {
				if v, ok := order.Get(doc); ok {
					key = v
					if req.Ascending {
						key = -v
					}
				}
			}
		}
		r.top.offer(key, score, doc)
		for _, f := range req.Facets {
			for _, v := range s.Keywords(f, doc) {
				if r.facets[f] == nil {
					r.facets[f] = map[string]int{}
				}
				r.facets[f][v]++
			}
		}
		for _, c := range r.aggs {
			if err := c.collect(doc); err != nil {
				return err
			}
		}
	}
	return nil
}
