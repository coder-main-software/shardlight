// Package analysis turns raw text into a stream of indexable tokens.
//
// CJK text is indexed as N-grams: unigrams and bigrams at index time, bigrams
// only at query time (except single characters). No dictionary is required.
package analysis

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// Token is a single term. Start/End are byte offsets used for highlighting.
type Token struct {
	Term       string
	Pos        int
	Start, End int
	Word       string // unstemmed form; empty for CJK n-grams
}

var stopwords = func() map[string]bool {
	m := map[string]bool{}
	for _, w := range strings.Fields("a an and are as at be but by for if in into is it no not of on or " +
		"such that the their then there these they this to was will with s t") {
		m[w] = true
	}
	return m
}()

// IndexTokens is used for indexing and highlighting.
func IndexTokens(text string) []Token { return tokenize(text, true) }

// QueryTokens is used for query parsing.
func QueryTokens(text string) []Token { return tokenize(text, false) }

func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

// normalize folds full-width forms to ASCII and lowercases.
func normalize(r rune) rune {
	if r >= 0xFF01 && r <= 0xFF5E {
		r -= 0xFEE0
	}
	return unicode.ToLower(r)
}

type char struct {
	r          rune
	start, end int
}

func tokenize(text string, indexing bool) []Token {
	var (
		out  []Token
		word []char
		cjk  []char
		pos  int
	)
	flushWord := func() {
		if len(word) == 0 {
			return
		}
		var b strings.Builder
		for _, c := range word {
			b.WriteRune(c.r)
		}
		term := b.String()
		// Stopwords are dropped but still consume a position, so phrase distances stay correct.
		if !stopwords[term] && len(term) <= 255 {
			out = append(out, Token{Stem(term), pos, word[0].start, word[len(word)-1].end, term})
		}
		pos++
		word = word[:0]
	}
	flushCJK := func() {
		n := len(cjk)
		for i := 0; i < n; i++ {
			if indexing || n == 1 {
				out = append(out, Token{string(cjk[i].r), pos + i, cjk[i].start, cjk[i].end, ""})
			}
			if i+1 < n {
				out = append(out, Token{string([]rune{cjk[i].r, cjk[i+1].r}), pos + i, cjk[i].start, cjk[i+1].end, ""})
			}
		}
		pos += n
		cjk = cjk[:0]
	}
	for i := 0; i < len(text); {
		r, size := utf8.DecodeRuneInString(text[i:])
		c := char{normalize(r), i, i + size}
		switch {
		case isCJK(c.r):
			flushWord()
			cjk = append(cjk, c)
		case unicode.IsLetter(c.r) || unicode.IsDigit(c.r):
			flushCJK()
			word = append(word, c)
		default:
			flushWord()
			flushCJK()
		}
		i += size
	}
	flushWord()
	flushCJK()
	return out
}
