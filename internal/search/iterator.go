package search

import (
	"slices"

	"github.com/coder-main-software/shardlight/internal/index"
)

const noMore = index.NoMore

// iterator enumerates matches in docnum order. It is positioned on the first match when built.
type iterator interface {
	Doc() uint32
	Next() uint32
	Advance(target uint32) uint32
	Score() float64
}

type emptyIter struct{}

func (emptyIter) Doc() uint32           { return noMore }
func (emptyIter) Next() uint32          { return noMore }
func (emptyIter) Advance(uint32) uint32 { return noMore }
func (emptyIter) Score() float64        { return 0 }

type termIter struct {
	*index.Postings
	weight, avg float64
	lengths     index.Lengths
}

func (t *termIter) Score() float64 {
	return bm25(t.weight, float64(t.TF()), float64(t.lengths.At(t.Doc())), t.avg)
}

type scanIter struct {
	doc, n uint32
	match  func(uint32) bool
	score  float64
}

func newScan(n int, score float64, match func(uint32) bool) *scanIter {
	s := &scanIter{n: uint32(n), match: match, score: score}
	s.seek(0)
	return s
}

func (s *scanIter) seek(from uint32) uint32 {
	for ; from < s.n; from++ {
		if s.match(from) {
			s.doc = from
			return from
		}
	}
	s.doc = noMore
	return noMore
}

func (s *scanIter) Doc() uint32    { return s.doc }
func (s *scanIter) Score() float64 { return s.score }
func (s *scanIter) Next() uint32 {
	if s.doc == noMore {
		return noMore
	}
	return s.seek(s.doc + 1)
}
func (s *scanIter) Advance(t uint32) uint32 {
	if s.doc >= t {
		return s.doc
	}
	return s.seek(t)
}

type conjIter struct {
	all    []iterator
	scored int // the first scored iterators contribute to the score; the rest only filter
	doc    uint32
}

func newConj(must, filter []iterator) iterator {
	c := &conjIter{all: append(slices.Clone(must), filter...), scored: len(must)}
	if len(c.all) == 0 {
		return emptyIter{}
	}
	c.align(c.all[0].Doc())
	return c
}

func (c *conjIter) align(target uint32) uint32 {
	for target != noMore {
		agreed := true
		for _, it := range c.all {
			if d := it.Advance(target); d != target {
				target, agreed = d, false
				break
			}
		}
		if agreed {
			break
		}
	}
	c.doc = target
	return target
}

func (c *conjIter) Doc() uint32 { return c.doc }
func (c *conjIter) Next() uint32 {
	if c.doc == noMore {
		return noMore
	}
	return c.align(c.all[0].Next())
}
func (c *conjIter) Advance(t uint32) uint32 {
	if c.doc >= t {
		return c.doc
	}
	return c.align(c.all[0].Advance(t))
}
func (c *conjIter) Score() (s float64) {
	for _, it := range c.all[:c.scored] {
		s += it.Score()
	}
	return s
}

type disjIter struct {
	subs     []iterator
	minMatch int
	doc      uint32
}

func newDisj(subs []iterator, minMatch int) iterator {
	d := &disjIter{subs: subs, minMatch: max(1, minMatch)}
	d.settle()
	return d
}

func (d *disjIter) settle() uint32 {
	for {
		low, count := noMore, 0
		for _, s := range d.subs {
			switch doc := s.Doc(); {
			case doc < low:
				low, count = doc, 1
			case doc == low:
				count++
			}
		}
		if low == noMore || count >= d.minMatch {
			d.doc = low
			return low
		}
		for _, s := range d.subs {
			if s.Doc() == low {
				s.Next()
			}
		}
	}
}

func (d *disjIter) Doc() uint32 { return d.doc }
func (d *disjIter) Next() uint32 {
	if d.doc == noMore {
		return noMore
	}
	for _, s := range d.subs {
		if s.Doc() == d.doc {
			s.Next()
		}
	}
	return d.settle()
}
func (d *disjIter) Advance(t uint32) uint32 {
	if d.doc >= t {
		return d.doc
	}
	for _, s := range d.subs {
		s.Advance(t)
	}
	return d.settle()
}
func (d *disjIter) Score() (sum float64) {
	for _, s := range d.subs {
		if s.Doc() == d.doc {
			sum += s.Score()
		}
	}
	return sum
}

type boostIter struct {
	iterator
	optional iterator
}

func (b *boostIter) Score() float64 {
	s := b.iterator.Score()
	if d := b.Doc(); b.optional.Advance(d) == d {
		s += b.optional.Score()
	}
	return s
}

type exclIter struct {
	iterator
	excluded iterator
}

func newExcl(in, ex iterator) iterator {
	e := &exclIter{in, ex}
	e.skip()
	return e
}

func (e *exclIter) skip() uint32 {
	d := e.iterator.Doc()
	for d != noMore && e.excluded.Advance(d) == d {
		d = e.iterator.Next()
	}
	return d
}
func (e *exclIter) Next() uint32 { e.iterator.Next(); return e.skip() }
func (e *exclIter) Advance(t uint32) uint32 {
	if e.Doc() >= t {
		return e.Doc()
	}
	e.iterator.Advance(t)
	return e.skip()
}

type phraseIter struct {
	conj        iterator
	terms       []*index.Postings
	offsets     []int
	slop        int
	weight, avg float64
	lengths     index.Lengths
	freq        int
	buf         [][]uint32
	cursor      []int
}

func (p *phraseIter) verify(d uint32) uint32 {
	for d != noMore {
		if p.freq = p.count(); p.freq > 0 {
			break
		}
		d = p.conj.Next()
	}
	return d
}

// count computes phrase frequency: after subtracting each term's offset in the phrase,
// it looks for position sets spanning at most slop. slop=0 is an exact phrase.
func (p *phraseIter) count() int {
	clear(p.cursor)
	cursor := p.cursor
	for i, t := range p.terms {
		p.buf[i] = t.Positions(p.buf[i][:0])
	}
	matches := 0
	for {
		low, lowAt, high := int(^uint(0)>>1), 0, -int(^uint(0)>>1)
		for i := range p.terms {
			if cursor[i] >= len(p.buf[i]) {
				return matches
			}
			v := int(p.buf[i][cursor[i]]) - p.offsets[i]
			if v < low {
				low, lowAt = v, i
			}
			high = max(high, v)
		}
		if high-low <= p.slop {
			matches++
		}
		cursor[lowAt]++
	}
}

func (p *phraseIter) Doc() uint32  { return p.conj.Doc() }
func (p *phraseIter) Next() uint32 { p.conj.Next(); return p.verify(p.conj.Doc()) }
func (p *phraseIter) Advance(t uint32) uint32 {
	if p.Doc() >= t {
		return p.Doc()
	}
	return p.verify(p.conj.Advance(t))
}
func (p *phraseIter) Score() float64 {
	return bm25(p.weight, float64(p.freq), float64(p.lengths.At(p.Doc())), p.avg)
}

func boostOr1(v float64) float64 {
	if v == 0 {
		return 1
	}
	return v
}

func build(q Query, s index.SegmentView, st *Stats, boost float64) iterator {
	switch x := q.(type) {
	case *TermQuery:
		p := s.Postings(x.Field, x.Term)
		if p == nil {
			return emptyIter{}
		}
		lengths, _ := s.FieldStats(x.Field)
		return &termIter{p, st.idf(x.Field, x.Term) * boostOr1(x.Boost) * boost, st.avgLen(x.Field), lengths}
	case *PhraseQuery:
		ph := &phraseIter{offsets: x.Positions, slop: x.Slop, avg: st.avgLen(x.Field),
			buf: make([][]uint32, len(x.Terms)), cursor: make([]int, len(x.Terms))}
		var subs []iterator
		for _, t := range x.Terms {
			p := s.Postings(x.Field, t)
			if p == nil {
				return emptyIter{}
			}
			ph.terms = append(ph.terms, p)
			subs = append(subs, &termIter{Postings: p})
			ph.weight += st.idf(x.Field, t)
		}
		ph.weight *= boostOr1(x.Boost) * boost
		ph.lengths, _ = s.FieldStats(x.Field)
		ph.conj = newConj(nil, subs)
		ph.verify(ph.conj.Doc())
		return ph
	case *RangeQuery:
		c := s.Numeric(x.Field)
		if c == nil {
			return emptyIter{}
		}
		return newScan(s.NumDocs(), 0, func(d uint32) bool {
			v, ok := c.Get(d)
			return ok && v >= x.Min && v <= x.Max && !(x.ExMin && v == x.Min) && !(x.ExMax && v == x.Max)
		})
	case *MatchAllQuery:
		return newScan(s.NumDocs(), boost, func(uint32) bool { return true })
	case *BoolQuery:
		boost *= boostOr1(x.Boost)
		many := func(qs []Query, bst float64) []iterator {
			out := make([]iterator, len(qs))
			for i, c := range qs {
				out[i] = build(c, s, st, bst)
			}
			return out
		}
		must, filter, should := many(x.Must, boost), many(x.Filter, boost), many(x.Should, boost)
		var it iterator
		switch {
		case len(must)+len(filter) > 0:
			if x.MinShouldMatch > 0 {
				it = newConj(must, append(filter, newDisj(should, x.MinShouldMatch)))
				it = &boostIter{it, newDisj(many(x.Should, boost), 1)}
			} else {
				it = newConj(must, filter)
				if len(should) > 0 {
					it = &boostIter{it, newDisj(should, 1)}
				}
			}
		case len(should) > 0:
			it = newDisj(should, x.MinShouldMatch)
		case len(x.MustNot) > 0: // pure negation: exclude from the full set
			it = newScan(s.NumDocs(), 0, func(uint32) bool { return true })
		default:
			return emptyIter{}
		}
		if len(x.MustNot) > 0 {
			it = newExcl(it, newDisj(many(x.MustNot, 1), 1))
		}
		return it
	}
	return emptyIter{}
}
