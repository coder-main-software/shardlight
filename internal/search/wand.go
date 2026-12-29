package search

import (
	"math"
	"slices"
	"sync/atomic"

	"github.com/coder-main-software/shardlight/internal/index"
)

// flatten reports whether q is a pure term disjunction (the Block-Max WAND case).
func flatten(q Query, boost float64, out *[]TermQuery) bool {
	switch x := q.(type) {
	case *TermQuery:
		*out = append(*out, TermQuery{x.Field, x.Term, boostOr1(x.Boost) * boost})
		return true
	case *MatchNoneQuery:
		return true
	case *BoolQuery:
		if len(x.Must)+len(x.MustNot)+len(x.Filter) > 0 || x.MinShouldMatch > 1 {
			return false
		}
		for _, c := range x.Should {
			if !flatten(c, boost*boostOr1(x.Boost), out) {
				return false
			}
		}
		return true
	}
	return false
}

type wandCursor struct {
	*termIter
	order int
	upper float64
	doc   uint32 // cached current document
}

func (c *wandCursor) advance(target uint32) { c.doc = c.Advance(target) }

// sortCursors is an insertion sort: only a few cursors move per step, so the
// slice is nearly sorted and this is close to linear.
func sortCursors(cs []*wandCursor) {
	for i := 1; i < len(cs); i++ {
		c, j := cs[i], i
		for ; j > 0 && cs[j-1].doc > c.doc; j-- {
			cs[j] = cs[j-1]
		}
		cs[j] = c
	}
}

// Summation order can differ by an ulp; inflate bounds slightly to avoid false pruning.
const slack = 1 + 1e-9

// blockMaxWand is Block-Max WAND. Pruning is strict (below the threshold, not
// equal to it) because a tied score can still win on id.
func blockMaxWand(terms []TermQuery, s index.SegmentView, st *Stats, top *topK, shared *threshold, check func() error) error {
	var cs []*wandCursor
	for i, t := range terms {
		info, ok := s.Lookup(t.Field, t.Term)
		if !ok {
			continue
		}
		it := build(&t, s, st, 1).(*termIter)
		upper := bm25(it.weight, float64(info.MaxTF), float64(info.MinLen), it.avg) * slack
		cs = append(cs, &wandCursor{it, i, upper, it.Doc()})
	}
	var matched []*wandCursor
	for steps := 0; ; steps++ {
		if steps%1024 == 0 {
			if err := check(); err != nil {
				return err
			}
		}
		sortCursors(cs)
		for len(cs) > 0 && cs[len(cs)-1].doc == noMore { // exhausted cursors sort last
			cs = cs[:len(cs)-1]
		}
		bar := math.Max(top.threshold(), shared.load())

		pivot, acc := -1, 0.0
		for i, c := range cs {
			if acc += c.upper; acc >= bar {
				pivot = i
				break
			}
		}
		if pivot < 0 {
			return nil // no remaining document can enter the top-k
		}
		doc := cs[pivot].doc
		for pivot+1 < len(cs) && cs[pivot+1].doc == doc {
			pivot++
		}

		// Second check: use current block bounds instead of whole-list bounds.
		blockSum, blockEnd := 0.0, noMore
		for _, c := range cs[:pivot+1] {
			if maxTF, minLen, last, ok := c.BlockBound(doc); ok {
				blockSum += bm25(c.weight, float64(maxTF), float64(minLen), c.avg) * slack
				blockEnd = min(blockEnd, last)
			}
		}
		if blockSum < bar {
			next := noMore
			if blockEnd != noMore {
				next = blockEnd + 1
			}
			if pivot+1 < len(cs) {
				next = min(next, cs[pivot+1].doc)
			}
			next = max(next, doc+1)
			for _, c := range cs[:pivot+1] {
				c.advance(next)
			}
			continue
		}
		if cs[0].doc != doc { // first align lagging cursors with the pivot
			for _, c := range cs[:pivot] {
				if c.doc < doc {
					c.advance(doc)
					break
				}
			}
			continue
		}
		matched = append(matched[:0], cs[:pivot+1]...)
		slices.SortFunc(matched, func(a, b *wandCursor) int { return a.order - b.order })
		if !s.Deleted.Has(doc) {
			score := 0.0
			for _, c := range matched {
				score += c.Score()
			}
			top.offer(score, score, doc)
			shared.raise(top.threshold())
		}
		for _, c := range matched {
			c.doc = c.Next()
		}
	}
}

// threshold is the best k-th score found by any segment so far. Sharing it lets
// later segments prune against results from earlier ones.
type threshold struct{ bits atomic.Uint64 }

func newThreshold() *threshold {
	t := &threshold{}
	t.bits.Store(math.Float64bits(math.Inf(-1)))
	return t
}

func (t *threshold) load() float64 { return math.Float64frombits(t.bits.Load()) }

func (t *threshold) raise(v float64) {
	for {
		old := t.bits.Load()
		if v <= math.Float64frombits(old) || t.bits.CompareAndSwap(old, math.Float64bits(v)) {
			return
		}
	}
}
