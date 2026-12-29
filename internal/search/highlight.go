package search

import (
	"html"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/coder-main-software/shardlight/internal/analysis"
)

const (
	fragmentBytes = 180
	maxFragments  = 2
)

type span struct{ start, end int }

// highlight re-analyzes the text and picks the densest fragments. Output is HTML-escaped.
func highlight(value any, terms map[string]bool) []string {
	var texts []string
	switch v := value.(type) {
	case string:
		texts = []string{v}
	case []any:
		for _, e := range v {
			if s, ok := e.(string); ok {
				texts = append(texts, s)
			}
		}
	}
	var out []string
	for _, text := range texts {
		var spans []span
		for _, t := range analysis.IndexTokens(text) {
			if terms[t.Term] {
				spans = append(spans, span{t.Start, t.End})
			}
		}
		slices.SortFunc(spans, func(a, b span) int { return a.start - b.start })
		merged := spans[:0]
		for _, s := range spans {
			if n := len(merged); n > 0 && s.start <= merged[n-1].end {
				merged[n-1].end = max(merged[n-1].end, s.end)
			} else {
				merged = append(merged, s)
			}
		}
		for len(merged) > 0 && len(out) < maxFragments {
			best, bestN := 0, 0
			for i := range merged {
				n := 0
				for n+i < len(merged) && merged[i+n].end-merged[i].start <= fragmentBytes {
					n++
				}
				if n > bestN {
					best, bestN = i, n
				}
			}
			bestN = max(bestN, 1)
			hits := merged[best : best+bestN]
			lo := max(0, hits[0].start-40)
			hi := min(len(text), max(hits[len(hits)-1].end, lo+fragmentBytes))
			for lo > 0 && !utf8.RuneStart(text[lo]) {
				lo--
			}
			for hi < len(text) && !utf8.RuneStart(text[hi]) {
				hi++
			}
			var b strings.Builder
			if lo > 0 {
				b.WriteString("\u2026")
			}
			at := lo
			for _, h := range hits {
				b.WriteString(html.EscapeString(text[at:h.start]))
				b.WriteString("<em>" + html.EscapeString(text[h.start:h.end]) + "</em>")
				at = h.end
			}
			b.WriteString(html.EscapeString(text[at:max(at, hi)]))
			if hi < len(text) {
				b.WriteString("\u2026")
			}
			out = append(out, b.String())
			// Drop matches already covered and look for the next fragment.
			merged = slices.DeleteFunc(slices.Clone(merged), func(s span) bool { return s.start < hi && s.end > lo })
		}
	}
	return out
}
