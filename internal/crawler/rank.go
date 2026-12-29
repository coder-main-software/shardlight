package crawler

import (
	"hash/fnv"
	"math"
	"math/bits"

	"github.com/coder-main-software/shardlight/internal/analysis"
)

// PageRank computes link authority; the mean score is 1.
func PageRank(pages []*Page) map[string]float64 {
	n := len(pages)
	if n == 0 {
		return nil
	}
	id := map[string]int{}
	for i, p := range pages {
		id[p.URL] = i
	}
	out := make([][]int, n)
	for i, p := range pages {
		for _, l := range p.Links {
			if j, ok := id[l]; ok && j != i {
				out[i] = append(out[i], j)
			}
		}
	}
	const d = 0.85
	rank := make([]float64, n)
	for i := range rank {
		rank[i] = 1
	}
	for range 100 {
		next := make([]float64, n)
		dangling := 0.0
		for i, links := range out {
			if len(links) == 0 {
				dangling += rank[i]
				continue
			}
			for _, j := range links {
				next[j] += rank[i] / float64(len(links))
			}
		}
		delta := 0.0
		for i := range next {
			next[i] = (1 - d) + d*(next[i]+dangling/float64(n))
			delta += math.Abs(next[i] - rank[i])
		}
		rank = next
		if delta < 1e-8*float64(n) {
			break
		}
	}
	res := make(map[string]float64, n)
	for i, p := range pages {
		res[p.URL] = rank[i]
	}
	return res
}

// SimHash returns a 64-bit fingerprint; similar texts have a small Hamming distance.
func SimHash(text string) uint64 {
	var weights [64]int
	for _, t := range analysis.QueryTokens(text) {
		h := fnv.New64a()
		h.Write([]byte(t.Term))
		v := h.Sum64()
		for i := range 64 {
			if v&(1<<i) != 0 {
				weights[i]++
			} else {
				weights[i]--
			}
		}
	}
	var out uint64
	for i, w := range weights {
		if w > 0 {
			out |= 1 << i
		}
	}
	return out
}

// Dedup drops near-duplicate pages (Hamming distance <= 3). O(n^2), fine up to ~10k pages.
func Dedup(pages []*Page) []*Page {
	var out []*Page
	var prints []uint64
next:
	for _, p := range pages {
		h := SimHash(p.Title + " " + p.Text)
		for _, o := range prints {
			if bits.OnesCount64(h^o) <= 3 {
				continue next
			}
		}
		out, prints = append(out, p), append(prints, h)
	}
	return out
}
