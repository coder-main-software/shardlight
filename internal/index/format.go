package index

// Segment file layout, version 2 (immutable, little-endian):
//
//	"GSG2"
//	stored blocks     flate-compressed source documents, 16 per block
//	per field         postings lists, term dictionary blocks, document lengths (u32 per doc)
//	numeric columns   presence bitmap (u64 words) + float64 per doc
//	keyword columns   string table, one record per doc
//	id table          string table + docnums sorted by id (u32)
//	TOC               gob: section offsets and the sparse term index
//	footer            tocOffset(u64) crc32(u32) "GSG2"
//
// Postings list:     nBlocks | [lastDocDelta maxTF minLen byteLen]*nBlocks | blocks
//                    block := [docDelta tf posLen posDelta...] * (<=128)
// Term block:        [shared suffixLen suffix docFreq maxTF minLen offset length] * (<=32)
// String table:      u32 offsets[n+1] | bytes

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"sort"
)

const (
	magic         = "GSG2"
	blockSize     = 128 // documents per postings block
	storedSize    = 16  // documents per stored block
	termBlockSize = 32  // terms per dictionary block
	footerSize    = 8 + 4 + 4
)

type Posting struct {
	Doc       uint32
	Positions []uint32 // len is the term frequency
}

type termData struct {
	term     string
	postings []Posting
}

type fieldData struct {
	lengths []uint32
	terms   []termData // sorted by term
}

type numericData struct {
	values  []float64
	present []bool
}

// segmentData is the only input of the encoder; flush and merge both produce it.
type segmentData struct {
	ids      []string
	sources  [][]byte
	fields   map[string]*fieldData
	numeric  map[string]*numericData
	keywords map[string][][]string
}

func newSegmentData() *segmentData {
	return &segmentData{fields: map[string]*fieldData{}, numeric: map[string]*numericData{},
		keywords: map[string][][]string{}}
}

type section struct{ Off, Len uint64 }

type blockRef struct {
	First    string
	Off, Len uint64
}

type fieldTOC struct {
	SumLen  uint64
	Lengths section
	Blocks  []blockRef // sparse index, the only part of the dictionary kept on the heap
}

type toc struct {
	Docs      int
	Stored    []section
	Fields    map[string]*fieldTOC
	Numeric   map[string]section
	Keywords  map[string]section
	IDs       section
	SortedIDs section
}

type encoder struct{ bytes.Buffer }

func (e *encoder) since(start int) section {
	return section{uint64(start), uint64(e.Len() - start)}
}

func (e *encoder) u32(v uint32) { e.Write(binary.LittleEndian.AppendUint32(nil, v)) }
func (e *encoder) u64(v uint64) { e.Write(binary.LittleEndian.AppendUint64(nil, v)) }

func (e *encoder) stringTable(n int, record func(int) []byte) (section, error) {
	start := e.Len()
	var blob []byte
	e.u32(0)
	for i := range n {
		blob = append(blob, record(i)...)
		if uint64(len(blob)) > math.MaxUint32 {
			return section{}, fmt.Errorf("string table exceeds 4GB")
		}
		e.u32(uint32(len(blob)))
	}
	e.Write(blob)
	return e.since(start), nil
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func encodeSegment(d *segmentData) ([]byte, error) {
	e := &encoder{}
	e.WriteString(magic)
	n := len(d.ids)
	t := toc{Docs: n, Fields: map[string]*fieldTOC{}, Numeric: map[string]section{}, Keywords: map[string]section{}}

	for start := 0; start < len(d.sources); start += storedSize {
		var raw []byte
		for _, s := range d.sources[start:min(start+storedSize, len(d.sources))] {
			raw = binary.AppendUvarint(raw, uint64(len(s)))
			raw = append(raw, s...)
		}
		begin := e.Len()
		w, err := flate.NewWriter(e, flate.BestSpeed)
		if err != nil {
			return nil, err
		}
		if _, err = w.Write(raw); err != nil {
			return nil, err
		}
		if err = w.Close(); err != nil {
			return nil, err
		}
		t.Stored = append(t.Stored, e.since(begin))
	}

	for _, name := range sortedKeys(d.fields) {
		fd := d.fields[name]
		ft := &fieldTOC{}
		var block []byte
		var prev, first string
		count := 0
		var blocks [][]byte
		var firsts []string
		for _, term := range fd.terms {
			info := TermInfo{Offset: uint64(e.Len()), DocFreq: uint32(len(term.postings))}
			encodePostings(e, term.postings, fd.lengths, &info)
			info.Len = uint64(e.Len()) - info.Offset
			shared := 0
			if count == 0 {
				first = term.term
			} else {
				for shared < len(prev) && shared < len(term.term) && prev[shared] == term.term[shared] {
					shared++
				}
			}
			block = binary.AppendUvarint(block, uint64(shared))
			block = binary.AppendUvarint(block, uint64(len(term.term)-shared))
			block = append(block, term.term[shared:]...)
			for _, v := range []uint64{uint64(info.DocFreq), uint64(info.MaxTF), uint64(info.MinLen), info.Offset, info.Len} {
				block = binary.AppendUvarint(block, v)
			}
			prev = term.term
			if count++; count == termBlockSize {
				blocks, firsts = append(blocks, block), append(firsts, first)
				block, count = nil, 0
			}
		}
		if count > 0 {
			blocks, firsts = append(blocks, block), append(firsts, first)
		}
		for i, b := range blocks {
			begin := e.Len()
			e.Write(b)
			ft.Blocks = append(ft.Blocks, blockRef{firsts[i], uint64(begin), uint64(len(b))})
		}
		begin := e.Len()
		for _, l := range fd.lengths {
			ft.SumLen += uint64(l)
			e.u32(l)
		}
		ft.Lengths = e.since(begin)
		t.Fields[name] = ft
	}

	for _, name := range sortedKeys(d.numeric) {
		c := d.numeric[name]
		begin := e.Len()
		words := NewBitmap(n)
		for i, p := range c.present {
			if p {
				words.Set(uint32(i))
			}
		}
		for _, w := range words {
			e.u64(w)
		}
		for _, v := range c.values {
			e.u64(math.Float64bits(v))
		}
		t.Numeric[name] = e.since(begin)
	}

	for _, name := range sortedKeys(d.keywords) {
		col := d.keywords[name]
		sec, err := e.stringTable(n, func(i int) []byte {
			rec := binary.AppendUvarint(nil, uint64(len(col[i])))
			for _, v := range col[i] {
				rec = binary.AppendUvarint(rec, uint64(len(v)))
				rec = append(rec, v...)
			}
			return rec
		})
		if err != nil {
			return nil, err
		}
		t.Keywords[name] = sec
	}

	var err error
	if t.IDs, err = e.stringTable(n, func(i int) []byte { return []byte(d.ids[i]) }); err != nil {
		return nil, err
	}
	order := make([]uint32, n)
	for i := range order {
		order[i] = uint32(i)
	}
	slices.SortFunc(order, func(a, b uint32) int { return bytes.Compare([]byte(d.ids[a]), []byte(d.ids[b])) })
	begin := e.Len()
	for _, v := range order {
		e.u32(v)
	}
	t.SortedIDs = e.since(begin)

	tocOffset := uint64(e.Len())
	if err := gob.NewEncoder(e).Encode(&t); err != nil {
		return nil, fmt.Errorf("encode segment TOC: %w", err)
	}
	crc := crc32.ChecksumIEEE(e.Bytes())
	e.u64(tocOffset)
	e.u32(crc)
	e.WriteString(magic)
	return e.Bytes(), nil
}

func encodePostings(out *encoder, ps []Posting, lengths []uint32, info *TermInfo) {
	var skips, blocks, pos []byte
	prev, prevLast := int64(-1), int64(-1)
	nBlocks := 0
	info.MinLen = ^uint32(0)
	for start := 0; start < len(ps); start += blockSize {
		blk := ps[start:min(start+blockSize, len(ps))]
		begin := len(blocks)
		maxTF, minLen := uint32(0), ^uint32(0)
		for _, p := range blk {
			pos = pos[:0]
			last := uint32(0)
			for _, x := range p.Positions {
				pos = binary.AppendUvarint(pos, uint64(x-last))
				last = x
			}
			blocks = binary.AppendUvarint(blocks, uint64(int64(p.Doc)-prev))
			blocks = binary.AppendUvarint(blocks, uint64(len(p.Positions)))
			blocks = binary.AppendUvarint(blocks, uint64(len(pos)))
			blocks = append(blocks, pos...)
			prev = int64(p.Doc)
			maxTF = max(maxTF, uint32(len(p.Positions)))
			minLen = min(minLen, lengths[p.Doc])
		}
		for _, v := range []uint64{uint64(prev - prevLast), uint64(maxTF), uint64(minLen), uint64(len(blocks) - begin)} {
			skips = binary.AppendUvarint(skips, v)
		}
		prevLast = prev
		nBlocks++
		info.MaxTF = max(info.MaxTF, maxTF)
		info.MinLen = min(info.MinLen, minLen)
	}
	out.Write(binary.AppendUvarint(nil, uint64(nBlocks)))
	out.Write(skips)
	out.Write(blocks)
}
