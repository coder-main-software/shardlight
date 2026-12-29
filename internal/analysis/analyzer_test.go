package analysis

import "testing"

func TestStem(t *testing.T) {
	for in, want := range map[string]string{
		"caresses": "caress", "ponies": "poni", "running": "run", "relational": "relat",
		"happiness": "happi", "agreed": "agre", "hopping": "hop", "generalization": "gener",
		"systems": "system", "go": "go",
	} {
		if got := Stem(in); got != want {
			t.Errorf("Stem(%q)=%q, want %q", in, got, want)
		}
	}
}

func TestCJKAndOffsets(t *testing.T) {
	text := "\uff27\uff4f\u641c\u7d22\u5f15\u64ce" // full-width "Go" + "search engine" in Chinese
	for _, tok := range QueryTokens(text) {
		if tok.Start < 0 || tok.End > len(text) || tok.Start >= tok.End {
			t.Fatalf("offset out of range: %+v", tok)
		}
	}
	q := QueryTokens(text)
	if len(q) != 4 || q[0].Term != "go" || q[1].Term != "\u641c\u7d22" || q[3].Term != "\u5f15\u64ce" {
		t.Fatalf("wrong query tokens: %+v", q)
	}
	if n := len(IndexTokens(text)); n != 8 { // go + 4 unigrams + 3 bigrams
		t.Fatalf("index token count=%d", n)
	}
}
