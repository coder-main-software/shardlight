package search

import (
	"math"

	"github.com/coder-main-software/shardlight/internal/index"
)

const (
	k1 = 1.2
	b  = 0.75
)

// Stats are the collection statistics BM25 needs. They are additive and
// serializable, so a coordinator can sum them across nodes before scoring.
type Stats struct {
	Docs     int               `json:"docs"`
	FieldLen map[string]uint64 `json:"field_len"`
	DF       map[string]int    `json:"df"` // key: field \x00 term
}

func termKey(field, term string) string { return field + "\x00" + term }

// Merge adds other into s.
func (s *Stats) Merge(other *Stats) {
	if s.FieldLen == nil {
		s.FieldLen, s.DF = map[string]uint64{}, map[string]int{}
	}
	s.Docs += other.Docs
	for k, v := range other.FieldLen {
		s.FieldLen[k] += v
	}
	for k, v := range other.DF {
		s.DF[k] += v
	}
}

func gatherStats(q Query, segs []index.SegmentView) *Stats {
	st := &Stats{FieldLen: map[string]uint64{}, DF: map[string]int{}}
	for _, s := range segs {
		st.Docs += s.NumDocs() // as in Lucene, includes deletions not yet merged away
	}
	collectTerms(q, func(f, t string) {
		key := termKey(f, t)
		if _, done := st.DF[key]; done {
			return
		}
		st.DF[key] = 0
		for _, s := range segs {
			if info, ok := s.Lookup(f, t); ok {
				st.DF[key] += int(info.DocFreq)
			}
		}
		if _, done := st.FieldLen[f]; !done {
			for _, s := range segs {
				_, n := s.FieldStats(f)
				st.FieldLen[f] += n
			}
		}
	})
	return st
}

func (s *Stats) avgLen(field string) float64 {
	return math.Max(1, float64(s.FieldLen[field])/math.Max(1, float64(s.Docs)))
}

func (s *Stats) idf(f, t string) float64 {
	// Clamp: on a cluster the index may change between the two phases.
	df := float64(min(s.DF[termKey(f, t)], s.Docs))
	return math.Log(1 + (float64(s.Docs)-df+0.5)/(df+0.5))
}

// bm25 increases with tf and decreases with dl, so bm25(maxTF, minLen) bounds a block.
func bm25(weight, tf, dl, avg float64) float64 {
	return weight * tf * (k1 + 1) / (tf + k1*(1-b+b*dl/avg))
}
