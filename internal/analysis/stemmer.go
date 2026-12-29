package analysis

import "strings"

// Stem implements the classic Porter algorithm for lowercase ASCII words.
func Stem(s string) string {
	if len(s) <= 2 {
		return s
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 'a' || s[i] > 'z' {
			return s
		}
	}
	s = step1a(s)
	s = step1b(s)
	if strings.HasSuffix(s, "y") && hasVowel(s[:len(s)-1]) {
		s = s[:len(s)-1] + "i"
	}
	s = replaceByMeasure(s, step2, 0)
	s = replaceByMeasure(s, step3, 0)
	s = step4(s)
	return step5(s)
}

func isConsonant(s string, i int) bool {
	switch s[i] {
	case 'a', 'e', 'i', 'o', 'u':
		return false
	case 'y':
		return i == 0 || !isConsonant(s, i-1)
	}
	return true
}

// measure returns m in the form [C](VC)^m[V].
func measure(s string) int {
	m, prevVowel := 0, false
	for i := range len(s) {
		c := isConsonant(s, i)
		if c && prevVowel {
			m++
		}
		prevVowel = !c
	}
	return m
}

func hasVowel(s string) bool {
	for i := range len(s) {
		if !isConsonant(s, i) {
			return true
		}
	}
	return false
}

func doubleConsonant(s string) bool {
	n := len(s)
	return n >= 2 && s[n-1] == s[n-2] && isConsonant(s, n-1)
}

func cvc(s string) bool {
	n := len(s)
	if n < 3 || !isConsonant(s, n-3) || isConsonant(s, n-2) || !isConsonant(s, n-1) {
		return false
	}
	return s[n-1] != 'w' && s[n-1] != 'x' && s[n-1] != 'y'
}

func step1a(s string) string {
	switch {
	case strings.HasSuffix(s, "sses"), strings.HasSuffix(s, "ies"):
		return s[:len(s)-2]
	case strings.HasSuffix(s, "ss"):
		return s
	case strings.HasSuffix(s, "s"):
		return s[:len(s)-1]
	}
	return s
}

func step1b(s string) string {
	if strings.HasSuffix(s, "eed") {
		if measure(s[:len(s)-3]) > 0 {
			return s[:len(s)-1]
		}
		return s
	}
	var stem string
	switch {
	case strings.HasSuffix(s, "ed") && hasVowel(s[:len(s)-2]):
		stem = s[:len(s)-2]
	case strings.HasSuffix(s, "ing") && hasVowel(s[:len(s)-3]):
		stem = s[:len(s)-3]
	default:
		return s
	}
	switch {
	case strings.HasSuffix(stem, "at"), strings.HasSuffix(stem, "bl"), strings.HasSuffix(stem, "iz"):
		return stem + "e"
	case doubleConsonant(stem) && !strings.ContainsRune("lsz", rune(stem[len(stem)-1])):
		return stem[:len(stem)-1]
	case measure(stem) == 1 && cvc(stem):
		return stem + "e"
	}
	return stem
}

type rule struct{ from, to string }

// Rules are ordered longest suffix first.
var step2 = []rule{{"ational", "ate"}, {"tional", "tion"}, {"enci", "ence"}, {"anci", "ance"},
	{"izer", "ize"}, {"abli", "able"}, {"alli", "al"}, {"entli", "ent"}, {"eli", "e"}, {"ousli", "ous"},
	{"ization", "ize"}, {"ation", "ate"}, {"ator", "ate"}, {"alism", "al"}, {"iveness", "ive"},
	{"fulness", "ful"}, {"ousness", "ous"}, {"aliti", "al"}, {"iviti", "ive"}, {"biliti", "ble"}}

var step3 = []rule{{"icate", "ic"}, {"ative", ""}, {"alize", "al"}, {"iciti", "ic"}, {"ical", "ic"},
	{"ful", ""}, {"ness", ""}}

func replaceByMeasure(s string, rules []rule, min int) string {
	for _, r := range rules {
		if strings.HasSuffix(s, r.from) {
			if stem := s[:len(s)-len(r.from)]; measure(stem) > min {
				return stem + r.to
			}
			return s
		}
	}
	return s
}

func step4(s string) string {
	for _, suf := range []string{"ement", "ance", "ence", "able", "ible", "ment", "ant", "ent", "ion",
		"ism", "ate", "iti", "ous", "ive", "ize", "al", "er", "ic", "ou"} {
		if !strings.HasSuffix(s, suf) {
			continue
		}
		stem := s[:len(s)-len(suf)]
		if suf == "ion" && !(strings.HasSuffix(stem, "s") || strings.HasSuffix(stem, "t")) {
			return s
		}
		if measure(stem) > 1 {
			return stem
		}
		return s
	}
	return s
}

func step5(s string) string {
	if strings.HasSuffix(s, "e") {
		stem := s[:len(s)-1]
		if m := measure(stem); m > 1 || (m == 1 && !cvc(stem)) {
			s = stem
		}
	}
	if strings.HasSuffix(s, "ll") && measure(s) > 1 {
		s = s[:len(s)-1]
	}
	return s
}
