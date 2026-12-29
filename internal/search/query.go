// Package search executes queries against index snapshots.
package search

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/coder-main-software/shardlight/internal/index"
)

// Query is a node of the query syntax tree.
type Query interface{ String() string }

type TermQuery struct {
	Field, Term string
	Boost       float64
}

type PhraseQuery struct {
	Field     string
	Terms     []string
	Positions []int // relative position of each term inside the phrase
	Slop      int
	Boost     float64
}

type BoolQuery struct {
	Must, Should, MustNot, Filter []Query
	MinShouldMatch                int
	Boost                         float64
}

type PrefixQuery struct {
	Field, Prefix string
	Boost         float64
}

type FuzzyQuery struct {
	Field, Term string
	MaxEdits    int
	Boost       float64
}

type RangeQuery struct {
	Field        string
	Min, Max     float64 // use +/-Inf for an unbounded side
	ExMin, ExMax bool
}

type MatchAllQuery struct{}
type MatchNoneQuery struct{}

func (q *TermQuery) String() string { return q.Field + ":" + q.Term }
func (q *PhraseQuery) String() string {
	return fmt.Sprintf("%s:%q~%d", q.Field, strings.Join(q.Terms, " "), q.Slop)
}
func (q *PrefixQuery) String() string  { return q.Field + ":" + q.Prefix + "*" }
func (q *FuzzyQuery) String() string   { return fmt.Sprintf("%s:%s~%d", q.Field, q.Term, q.MaxEdits) }
func (q *RangeQuery) String() string   { return fmt.Sprintf("%s:[%g TO %g]", q.Field, q.Min, q.Max) }
func (*MatchAllQuery) String() string  { return "*:*" }
func (*MatchNoneQuery) String() string { return "-*:*" }

func (q *BoolQuery) String() string {
	var parts []string
	for _, c := range []struct {
		prefix string
		qs     []Query
	}{{"+", q.Must}, {"", q.Should}, {"-", q.MustNot}, {"#", q.Filter}} {
		for _, s := range c.qs {
			parts = append(parts, c.prefix+s.String())
		}
	}
	return "(" + strings.Join(parts, " ") + ")"
}

const maxExpansions = 128

// rewrite expands prefix/fuzzy queries into term disjunctions using every segment's
// dictionary, so the result does not depend on sharding. Expansions are capped.
func rewrite(q Query, segs []index.SegmentView) Query {
	all := func(qs []Query) []Query {
		out := make([]Query, len(qs))
		for i, s := range qs {
			out[i] = rewrite(s, segs)
		}
		return out
	}
	switch x := q.(type) {
	case *BoolQuery:
		c := *x
		c.Must, c.Should, c.MustNot, c.Filter = all(x.Must), all(x.Should), all(x.MustNot), all(x.Filter)
		return &c
	case *PrefixQuery:
		return expand(segs, x.Field, x.Boost, func(seg index.SegmentView, add func(index.TermInfo, float64)) {
			it := seg.Terms(x.Field, x.Prefix)
			for t, ok := it.Next(); ok && strings.HasPrefix(t.Term, x.Prefix); t, ok = it.Next() {
				add(t, 1)
			}
		})
	case *FuzzyQuery:
		target := []rune(x.Term)
		return expand(segs, x.Field, x.Boost, func(seg index.SegmentView, add func(index.TermInfo, float64)) {
			fuzzyWalk(seg.Terms(x.Field, ""), target, x.MaxEdits, func(t index.TermInfo, d int) {
				add(t, 1-float64(d)/float64(max(len(target), 1)+1)) // more edits, lower weight
			})
		})
	}
	return q
}

func expand(segs []index.SegmentView, field string, boost float64,
	match func(index.SegmentView, func(index.TermInfo, float64))) Query {
	type cand struct {
		term   string
		df     uint64
		weight float64
	}
	found := map[string]*cand{}
	for _, s := range segs {
		match(s, func(t index.TermInfo, w float64) {
			c := found[t.Term]
			if c == nil {
				c = &cand{term: t.Term, weight: w}
				found[t.Term] = c
			}
			c.df += uint64(t.DocFreq)
		})
	}
	if len(found) == 0 {
		return &MatchNoneQuery{}
	}
	cs := make([]*cand, 0, len(found))
	for _, c := range found {
		cs = append(cs, c)
	}
	// Keep the closest, then most frequent terms...
	slices.SortFunc(cs, func(a, b *cand) int {
		return cmp.Or(cmp.Compare(b.weight, a.weight), cmp.Compare(b.df, a.df), cmp.Compare(a.term, b.term))
	})
	cs = cs[:min(len(cs), maxExpansions)]
	// ...then order them independently of local frequencies, so that every node
	// sums scores in the same order.
	slices.SortFunc(cs, func(a, b *cand) int {
		return cmp.Or(cmp.Compare(b.weight, a.weight), cmp.Compare(a.term, b.term))
	})
	if boost == 0 {
		boost = 1
	}
	out := &BoolQuery{}
	for _, c := range cs {
		out.Should = append(out.Should, &TermQuery{field, c.term, boost * c.weight})
	}
	return out
}

// collectTerms gathers the positive terms used for scoring and highlighting.
func collectTerms(q Query, add func(field, term string)) {
	switch x := q.(type) {
	case *TermQuery:
		add(x.Field, x.Term)
	case *PhraseQuery:
		for _, t := range x.Terms {
			add(x.Field, t)
		}
	case *BoolQuery:
		for _, group := range [][]Query{x.Must, x.Should, x.Filter} {
			for _, s := range group {
				collectTerms(s, add)
			}
		}
	}
}
