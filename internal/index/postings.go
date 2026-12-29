package index

import (
	"encoding/binary"
	"math"
	"sort"
)

// NoMore marks an exhausted iterator.
const NoMore = uint32(math.MaxUint32)

type skipEntry struct {
	lastDoc, maxTF, minLen uint32
	start, end             int
}

// Postings lazily decodes a postings list block by block. It starts on the first doc. Not concurrency-safe.
type Postings struct {
	data  []byte
	skips []skipEntry
	blk   int
	i, n  int
	docs  [blockSize]uint32
	tfs   [blockSize]uint32
	pos   [blockSize][]byte
}

type byteReader struct {
	b []byte
	i int
}

func (r *byteReader) uvarint() uint64 {
	v, n := binary.Uvarint(r.b[r.i:])
	r.i += n
	return v
}

// Postings returns an iterator for the term, or nil if the term is absent.
func (s *Segment) Postings(field, term string) *Postings {
	info, ok := s.Lookup(field, term)
	if !ok {
		return nil
	}
	return s.postings(info)
}

func (s *Segment) postings(info TermInfo) *Postings {
	r := &byteReader{b: s.data[info.Offset : info.Offset+info.Len]}
	p := &Postings{skips: make([]skipEntry, r.uvarint())}
	last, off := int64(-1), 0
	for i := range p.skips {
		last += int64(r.uvarint())
		e := &p.skips[i]
		e.lastDoc, e.maxTF, e.minLen = uint32(last), uint32(r.uvarint()), uint32(r.uvarint())
		n := int(r.uvarint())
		e.start, e.end = off, off+n
		off += n
	}
	p.data = r.b[r.i:]
	p.load(0)
	return p
}

func (p *Postings) load(blk int) {
	p.blk, p.i, p.n = blk, 0, 0
	if blk >= len(p.skips) {
		return
	}
	prev := int64(-1)
	if blk > 0 {
		prev = int64(p.skips[blk-1].lastDoc)
	}
	e := p.skips[blk]
	r := &byteReader{b: p.data[e.start:e.end]}
	for r.i < len(r.b) {
		prev += int64(r.uvarint())
		p.docs[p.n] = uint32(prev)
		p.tfs[p.n] = uint32(r.uvarint())
		n := int(r.uvarint())
		p.pos[p.n] = r.b[r.i : r.i+n]
		r.i += n
		p.n++
	}
}

func (p *Postings) Doc() uint32 {
	if p.i < p.n {
		return p.docs[p.i]
	}
	return NoMore
}

func (p *Postings) TF() uint32 { return p.tfs[p.i] }

func (p *Postings) Next() uint32 {
	if p.i < p.n {
		p.i++
		if p.i == p.n {
			p.load(p.blk + 1)
		}
	}
	return p.Doc()
}

// seekBlock returns the first block that may contain target, without decoding.
func (p *Postings) seekBlock(target uint32) int {
	rest := p.skips[min(p.blk, len(p.skips)):]
	return p.blk + sort.Search(len(rest), func(i int) bool { return rest[i].lastDoc >= target })
}

// Advance moves to the first document >= target.
func (p *Postings) Advance(target uint32) uint32 {
	if p.Doc() >= target {
		return p.Doc()
	}
	if b := p.seekBlock(target); b != p.blk {
		p.load(b)
	}
	for p.i < p.n && p.docs[p.i] < target {
		p.i++
	}
	return p.Doc()
}

// BlockBound reads only the skip table and returns the bounds of the block covering target.
func (p *Postings) BlockBound(target uint32) (maxTF, minLen, lastDoc uint32, ok bool) {
	b := p.seekBlock(target)
	if b >= len(p.skips) {
		return 0, 0, NoMore, false
	}
	e := p.skips[b]
	return e.maxTF, e.minLen, e.lastDoc, true
}

// Positions appends the current document's term positions to buf.
func (p *Postings) Positions(buf []uint32) []uint32 {
	r := &byteReader{b: p.pos[p.i]}
	last := uint32(0)
	for r.i < len(r.b) {
		last += uint32(r.uvarint())
		buf = append(buf, last)
	}
	return buf
}
