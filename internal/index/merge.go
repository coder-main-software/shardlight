package index

import (
	"math"
	"slices"
)

func (s *Shard) mergeLoop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case <-s.mergeCh:
		}
		for {
			select {
			case <-s.done:
				return
			default:
			}
			merged, err := s.mergeOnce(s.pickTiered)
			if err != nil {
				s.lastErr.Store(err.Error())
			}
			if !merged || err != nil {
				break
			}
		}
	}
}

// pickTiered groups segments by live-document tier and merges a tier holding MergeFactor segments.
// A segment with more than half of its documents deleted is rewritten on its own.
func (s *Shard) pickTiered(views []SegmentView) []SegmentView {
	tiers := map[int][]SegmentView{}
	for _, v := range views {
		if v.Deleted.Count()*2 > v.NumDocs() {
			return []SegmentView{v}
		}
		t := int(math.Log(math.Max(1, float64(v.Live())/100)) / math.Log(float64(s.opts.MergeFactor)))
		tiers[t] = append(tiers[t], v)
		if len(tiers[t]) >= s.opts.MergeFactor {
			return tiers[t]
		}
	}
	return nil
}

// ForceMerge merges all segments into one and drops deleted documents.
func (s *Shard) ForceMerge() error {
	_, err := s.mergeOnce(func(v []SegmentView) []SegmentView {
		if len(v) > 1 || (len(v) == 1 && v[0].Deleted.Count() > 0) {
			return v
		}
		return nil
	})
	return err
}

// mergeOnce merges without holding the write lock, then applies deletes that happened meanwhile.
func (s *Shard) mergeOnce(pick func([]SegmentView) []SegmentView) (bool, error) {
	s.mergeMu.Lock()
	defer s.mergeMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false, ErrClosed
	}
	sources := slices.Clone(pick(slices.Clone(s.segments)))
	if len(sources) == 0 {
		s.mu.Unlock()
		return false, nil
	}
	number := s.nextSeg
	s.nextSeg++
	retain(sources) // a concurrent flush may drop a source while we are reading it
	s.mu.Unlock()
	defer releaseAll(sources)

	data, remap, err := mergeData(sources)
	if err != nil {
		return false, err
	}
	seg, err := s.writeSegment(number, data)
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	current := map[string]SegmentView{}
	for _, v := range s.segments {
		current[v.Name] = v
	}
	deleted := NewBitmap(seg.NumDocs())
	replaced := map[string]bool{}
	for i, src := range sources {
		replaced[src.Name] = true
		now, ok := current[src.Name]
		for old, nw := range remap[i] {
			// A source segment that vanished had all of its documents deleted.
			if nw >= 0 && (!ok || now.Deleted.Has(uint32(old))) {
				deleted.Set(uint32(nw))
			}
		}
	}
	var next []SegmentView
	merged := SegmentView{seg, deleted}
	inserted := false
	for _, v := range s.segments {
		if !replaced[v.Name] {
			next = append(next, v)
		} else if !inserted && merged.Live() > 0 {
			next = append(next, merged)
			inserted = true
		}
	}
	err = s.commit(next, s.nextSeg)
	if err != nil || merged.Live() == 0 {
		_ = seg.unmap() // never published; an orphan file is removed on the next open
	}
	return true, err
}

// mergeData merges postings directly, without re-analysis. remap[i][old] = new docnum or -1.
func mergeData(views []SegmentView) (*segmentData, [][]int, error) {
	d := newSegmentData()
	remap := make([][]int, len(views))
	names, numerics, keywords := map[string]bool{}, map[string]bool{}, map[string]bool{}
	total := 0
	for i, v := range views {
		remap[i] = make([]int, v.NumDocs())
		for doc := range uint32(v.NumDocs()) {
			if v.Deleted.Has(doc) {
				remap[i][doc] = -1
				continue
			}
			src, err := v.Source(doc)
			if err != nil {
				return nil, nil, err
			}
			remap[i][doc] = total
			total++
			d.ids = append(d.ids, v.ID(doc))
			d.sources = append(d.sources, src)
		}
		for n := range v.toc.Fields {
			names[n] = true
		}
		for n := range v.toc.Numeric {
			numerics[n] = true
		}
		for n := range v.toc.Keywords {
			keywords[n] = true
		}
	}
	for name := range numerics {
		d.numeric[name] = &numericData{values: make([]float64, total), present: make([]bool, total)}
	}
	for name := range keywords {
		d.keywords[name] = make([][]string, total)
	}
	for i, v := range views {
		for name := range numerics {
			if c := v.Numeric(name); c != nil {
				for old, nw := range remap[i] {
					if nw >= 0 {
						d.numeric[name].values[nw], d.numeric[name].present[nw] = c.Get(uint32(old))
					}
				}
			}
		}
		for name := range keywords {
			for old, nw := range remap[i] {
				if nw >= 0 {
					d.keywords[name][nw] = v.Keywords(name, uint32(old))
				}
			}
		}
	}
	for name := range names {
		fd := &fieldData{lengths: make([]uint32, total)}
		postings := map[string][]Posting{}
		for i, v := range views { // segments are processed in order, so new docnums increase
			lengths, _ := v.FieldStats(name)
			for old, nw := range remap[i] {
				if nw >= 0 {
					fd.lengths[nw] = lengths.At(uint32(old))
				}
			}
			terms := v.Terms(name, "")
			for t, ok := terms.Next(); ok; t, ok = terms.Next() {
				for p := v.postings(t); p.Doc() != NoMore; p.Next() {
					if nw := remap[i][p.Doc()]; nw >= 0 {
						postings[t.Term] = append(postings[t.Term], Posting{uint32(nw), p.Positions(nil)})
					}
				}
			}
		}
		for _, term := range sortedKeys(postings) {
			fd.terms = append(fd.terms, termData{term, postings[term]})
		}
		d.fields[name] = fd
	}
	return d, remap, nil
}
