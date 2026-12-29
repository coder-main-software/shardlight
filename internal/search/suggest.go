package search

import (
	"cmp"
	"slices"
	"strings"

	"github.com/coder-main-software/shardlight/internal/analysis"
	"github.com/coder-main-software/shardlight/internal/index"
)

type Suggestion struct {
	Word string `json:"word"`
	Docs int    `json:"docs"`
}

// Suggest completes a prefix with indexed words, most frequent first. Counts may
// include deleted documents until segments are merged.
func Suggest(segs []index.SegmentView, prefix string, limit int) []Suggestion {
	prefix = strings.ToLower(strings.TrimSpace(prefix))
	out := []Suggestion{}
	if prefix == "" {
		return out
	}
	counts := map[string]int{}
	for _, s := range segs {
		it := s.Terms(index.WordsField, prefix)
		for t, ok := it.Next(); ok && strings.HasPrefix(t.Term, prefix); t, ok = it.Next() {
			counts[t.Term] += int(t.DocFreq)
		}
	}
	for w, n := range counts {
		out = append(out, Suggestion{w, n})
	}
	return TopSuggestions(out, limit)
}

// TopSuggestions orders by frequency and truncates.
func TopSuggestions(s []Suggestion, limit int) []Suggestion {
	slices.SortFunc(s, func(a, b Suggestion) int {
		return cmp.Or(b.Docs-a.Docs, strings.Compare(a.Word, b.Word))
	})
	return s[:min(len(s), max(limit, 0))]
}

// DidYouMean replaces query words that occur nowhere with the closest indexed
// word. It returns "" when there is nothing to correct.
func DidYouMean(segs []index.SegmentView, query string) string {
	tokens := analysis.QueryTokens(query)
	var out strings.Builder
	last, corrections := 0, 0
	for _, t := range tokens {
		fieldName := t.End < len(query) && query[t.End] == ':'
		if fieldName || len(t.Word) < 4 || strings.ContainsAny(t.Word, "0123456789") || corrections >= 5 || known(segs, t.Word) {
			continue
		}
		maxEdits := 1
		if len(t.Word) > 5 {
			maxEdits = 2
		}
		type found struct{ dist, docs int }
		best := map[string]found{}
		for _, s := range segs {
			fuzzyWalk(s.Terms(index.WordsField, ""), []rune(t.Word), maxEdits, func(info index.TermInfo, d int) {
				f := best[info.Term]
				best[info.Term] = found{d, f.docs + int(info.DocFreq)}
			})
		}
		word, choice := "", found{dist: maxEdits + 1}
		for w, f := range best {
			if cmp.Or(f.dist-choice.dist, choice.docs-f.docs, strings.Compare(w, word)) < 0 {
				word, choice = w, f
			}
		}
		if word == "" {
			continue
		}
		out.WriteString(query[last:t.Start])
		out.WriteString(word)
		last = t.End
		corrections++
	}
	if corrections == 0 {
		return ""
	}
	out.WriteString(query[last:])
	return out.String()
}

func known(segs []index.SegmentView, word string) bool {
	for _, s := range segs {
		if _, ok := s.Lookup(index.WordsField, word); ok {
			return true
		}
	}
	return false
}
