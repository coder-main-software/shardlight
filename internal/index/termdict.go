package index

import "sort"

type TermInfo struct {
	Term          string
	Offset, Len   uint64
	DocFreq       uint32
	MaxTF, MinLen uint32
}

// TermIterator walks a field's front-coded dictionary in byte order.
type TermIterator struct {
	seg    *Segment
	blocks []blockRef
	next   int
	r      byteReader
	term   []byte
	info   TermInfo
}

// Terms returns an iterator positioned before the first term >= from.
func (s *Segment) Terms(field, from string) *TermIterator {
	it := &TermIterator{seg: s}
	f := s.toc.Fields[field]
	if f == nil {
		return it
	}
	it.blocks = f.Blocks
	// Start at the last block whose first term is <= from.
	i := sort.Search(len(f.Blocks), func(i int) bool { return f.Blocks[i].First > from })
	it.next = max(i-1, 0)
	for it.decode() {
		if string(it.term) >= from {
			it.info.Term = string(it.term) // leave it pending for the first Next
			break
		}
	}
	return it
}

func (it *TermIterator) decode() bool {
	if it.r.i >= len(it.r.b) {
		if it.next >= len(it.blocks) {
			return false
		}
		b := it.blocks[it.next]
		it.r = byteReader{b: it.seg.data[b.Off : b.Off+b.Len]}
		it.next++
		it.term = it.term[:0]
	}
	shared, n := int(it.r.uvarint()), int(it.r.uvarint())
	it.term = append(it.term[:shared], it.r.b[it.r.i:it.r.i+n]...)
	it.r.i += n
	it.info = TermInfo{DocFreq: uint32(it.r.uvarint()), MaxTF: uint32(it.r.uvarint()),
		MinLen: uint32(it.r.uvarint()), Offset: it.r.uvarint(), Len: it.r.uvarint()}
	return true
}

// Next advances and reports whether a term is available.
func (it *TermIterator) Next() (TermInfo, bool) {
	if it.info.Term != "" { // entry left pending by the initial seek
		info := it.info
		it.info.Term = ""
		return info, true
	}
	if !it.decode() {
		return TermInfo{}, false
	}
	info := it.info
	info.Term = string(it.term)
	return info, true
}

// Lookup scans a single dictionary block after a binary search of the sparse index.
func (s *Segment) Lookup(field, term string) (TermInfo, bool) {
	if term == "" {
		return TermInfo{}, false
	}
	info, ok := s.Terms(field, term).Next()
	return info, ok && info.Term == term
}
