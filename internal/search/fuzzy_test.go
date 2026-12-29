package search

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/coder-main-software/shardlight/internal/index"
)

// The prefix-pruned dictionary walk must agree with brute force edit distance.
func TestFuzzyWalkMatchesBruteForce(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	word := func() string {
		b := make([]byte, 1+r.Intn(8))
		for i := range b {
			b[i] = "abcd"[r.Intn(4)]
		}
		return string(b)
	}
	words := map[string]bool{}
	for range 3000 {
		words[word()] = true
	}
	var values []string
	for w := range words {
		values = append(values, w)
	}
	s, err := index.Open(t.TempDir(), index.DefaultSchema(), index.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Add(index.Document{ID: "a", Fields: map[string]any{"tags": strings.Fields(strings.Join(values, " "))}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	segs, release := s.Acquire()
	defer release()
	for range 200 {
		target, k := []rune(word()), 1+r.Intn(2)
		got := map[string]int{}
		fuzzyWalk(segs[0].Terms("tags", ""), target, k, func(info index.TermInfo, d int) { got[info.Term] = d })
		want := 0
		for w := range words {
			if d := editDistance(target, []rune(w), k); d <= k {
				want++
				if got[w] != d {
					t.Fatalf("target=%s k=%d term=%s: got %d want %d", string(target), k, w, got[w], d)
				}
			}
		}
		if len(got) != want {
			t.Fatalf("target=%s k=%d: %d matches, want %d", string(target), k, len(got), want)
		}
	}
}

// editDistance is the straightforward full-matrix reference implementation.
func editDistance(a, b []rune, limit int) int {
	d := make([][]int, len(a)+1)
	for i := range d {
		d[i] = make([]int, len(b)+1)
		d[i][0] = i
	}
	for j := range d[0] {
		d[0][j] = j
	}
	for i := 1; i <= len(a); i++ {
		for j := 1; j <= len(b); j++ {
			cost := 1
			if a[i-1] == b[j-1] {
				cost = 0
			}
			d[i][j] = min(d[i-1][j]+1, d[i][j-1]+1, d[i-1][j-1]+cost)
			if i > 1 && j > 1 && a[i-1] == b[j-2] && a[i-2] == b[j-1] {
				d[i][j] = min(d[i][j], d[i-2][j-2]+1)
			}
		}
	}
	return min(d[len(a)][len(b)], limit+1)
}
