package search

// Query syntax:
//   terms are OR-ed       go search
//   required / excluded   +go -java   NOT java
//   boolean and grouping  (a OR b) AND c
//   phrase and proximity  "distributed system"   "quick fox"~2
//   field scoping         title:go  tags:db  title:(a b)
//   prefix, fuzzy, boost  dist*   serch~1   go^3
//   numeric               views:[10 TO 100]  views:{10 TO *]  views:>=10
//   everything            *

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"

	"github.com/coder-main-software/shardlight/internal/analysis"
	"github.com/coder-main-software/shardlight/internal/index"
)

const (
	maxQueryBytes = 4096
	maxDepth      = 32
)

type parser struct {
	src    []rune
	i      int
	depth  int
	schema *index.Schema
}

// Parse turns user input into a query tree.
func Parse(input string, schema *index.Schema) (Query, error) {
	if len(input) > maxQueryBytes {
		return nil, errors.New("query too long")
	}
	p := &parser{src: []rune(input), schema: schema}
	if p.skip(); p.eof() {
		return &MatchAllQuery{}, nil
	}
	q, err := p.expr("")
	if err == nil && !p.eof() {
		err = fmt.Errorf("unexpected %[2]q at position %[1]d", p.i, string(p.src[p.i]))
	}
	return q, err
}

func (p *parser) eof() bool { return p.i >= len(p.src) }
func (p *parser) peek() rune {
	if p.eof() {
		return 0
	}
	return p.src[p.i]
}
func (p *parser) skip() {
	for !p.eof() && unicode.IsSpace(p.src[p.i]) {
		p.i++
	}
}

// keyword consumes a standalone operator word (AND/OR/NOT).
func (p *parser) keyword(w string) bool {
	p.skip()
	end := p.i + len(w)
	if end > len(p.src) || string(p.src[p.i:end]) != w || (end < len(p.src) && !unicode.IsSpace(p.src[end]) && p.src[end] != '(') {
		return false
	}
	p.i = end
	return true
}

// expr := list (OR list)*     list := and+     and := unary (AND unary)*
func (p *parser) expr(field string) (Query, error) {
	out := &BoolQuery{}
	sawOR := false
	for {
		p.skip()
		if p.eof() || p.peek() == ')' {
			break
		}
		if p.keyword("OR") {
			sawOR = true
			continue
		}
		q, occur, err := p.unary(field)
		if err != nil {
			return nil, err
		}
		if p.keyword("AND") {
			and := &BoolQuery{}
			add(and, q, orMust(occur))
			for {
				next, o, err := p.unary(field)
				if err != nil {
					return nil, err
				}
				add(and, next, orMust(o))
				if !p.keyword("AND") {
					break
				}
			}
			q, occur = and, 0
		}
		add(out, q, occur)
	}
	// Without an explicit OR, a bare range is a filter, but at least one keyword must still match.
	if sawOR {
		out.Should, out.Filter = append(out.Should, out.Filter...), nil
	} else if len(out.Filter) > 0 && len(out.Must) == 0 && len(out.Should) > 0 {
		out.MinShouldMatch = 1
	}
	if len(out.Must)+len(out.MustNot)+len(out.Filter) == 0 && len(out.Should) == 1 {
		return out.Should[0], nil
	}
	return out, nil
}

func orMust(o rune) rune {
	if o == 0 {
		return '+'
	}
	return o
}

func add(b *BoolQuery, q Query, occur rune) {
	switch occur {
	case '+':
		b.Must = append(b.Must, q)
	case '-':
		b.MustNot = append(b.MustNot, q)
	default:
		if _, ok := q.(*RangeQuery); ok { // ranges do not score, so they are always filters
			b.Filter = append(b.Filter, q)
		} else {
			b.Should = append(b.Should, q)
		}
	}
}

func (p *parser) unary(field string) (Query, rune, error) {
	p.skip()
	var occur rune
	switch {
	case p.keyword("NOT"):
		occur = '-'
	case p.peek() == '+' || p.peek() == '-':
		occur = p.src[p.i]
		p.i++
	}
	q, err := p.primary(field)
	return q, occur, err
}

// word reads up to a delimiter, honoring backslash escapes. Inside a field, ':' is part of the value.
func (p *parser) word(colonStops bool) string {
	var b strings.Builder
	for !p.eof() {
		r := p.src[p.i]
		if unicode.IsSpace(r) || strings.ContainsRune(`()"^~[]{}`, r) || (r == ':' && colonStops) {
			break
		}
		if r == '\\' && p.i+1 < len(p.src) {
			p.i++
			r = p.src[p.i]
		}
		b.WriteRune(r)
		p.i++
	}
	return b.String()
}

func (p *parser) number() (float64, bool) {
	start := p.i
	for !p.eof() && (unicode.IsDigit(p.peek()) || p.peek() == '.') {
		p.i++
	}
	v, err := strconv.ParseFloat(string(p.src[start:p.i]), 64)
	return v, err == nil
}

func (p *parser) primary(field string) (Query, error) {
	p.skip()
	var (
		q   Query
		err error
	)
	switch p.peek() {
	case 0, ')':
		return nil, errors.New("incomplete query")
	case '(':
		if p.depth++; p.depth > maxDepth {
			return nil, errors.New("parentheses nested too deeply")
		}
		p.i++
		if q, err = p.expr(field); err != nil {
			return nil, err
		}
		if p.peek() != ')' {
			return nil, errors.New("missing closing parenthesis")
		}
		p.i++
		p.depth--
	case '"':
		if q, err = p.phrase(field); err != nil {
			return nil, err
		}
	case '[', '{':
		if q, err = p.rangeQuery(field); err != nil {
			return nil, err
		}
	default:
		w := p.word(field == "")
		if w == "" {
			return nil, fmt.Errorf("syntax error at position %d", p.i)
		}
		if p.peek() == ':' && field == "" {
			if _, ok := p.schema.Field(w); !ok {
				return nil, fmt.Errorf("unknown field %q", w)
			}
			p.i++
			if p.depth++; p.depth > maxDepth {
				return nil, errors.New("query nested too deeply")
			}
			defer func() { p.depth-- }()
			return p.primary(w)
		}
		if q, err = p.term(field, w); err != nil {
			return nil, err
		}
	}
	if p.peek() == '^' {
		p.i++
		v, ok := p.number()
		if !ok || v <= 0 {
			return nil, errors.New("^ must be followed by a positive number")
		}
		q = &BoolQuery{Should: []Query{q}, Boost: v}
	}
	return q, nil
}

// onFields builds a query on the given field, or on all default fields.
func (p *parser) onFields(field string, make func(index.FieldDef) (Query, error)) (Query, error) {
	if field != "" {
		def, _ := p.schema.Field(field)
		def.Boost = 1
		return make(def)
	}
	out := &BoolQuery{}
	for _, def := range p.schema.DefaultFields() {
		q, err := make(def)
		if err != nil {
			return nil, err
		}
		out.Should = append(out.Should, q)
	}
	return out, nil
}

func (p *parser) term(field, w string) (Query, error) {
	if w == "*" && field == "" {
		return &MatchAllQuery{}, nil
	}
	fuzzy := -1
	if p.peek() == '~' {
		p.i++
		fuzzy = 1
		if unicode.IsDigit(p.peek()) {
			v, _ := p.number()
			fuzzy = min(int(v), 2)
		}
	}
	if def, _ := p.schema.Field(field); def.Type == index.Numeric {
		if field != "" {
			return numericComparison(field, w)
		}
	}
	return p.onFields(field, func(def index.FieldDef) (Query, error) {
		name, boost := def.Name, def.Boost
		switch {
		case def.Type == index.Numeric:
			return numericComparison(name, w)
		case strings.HasSuffix(w, "*") && len(w) > 1:
			prefix := strings.TrimSuffix(w, "*")
			if def.Type == index.Text {
				prefix = strings.ToLower(prefix)
			}
			return &PrefixQuery{name, prefix, boost}, nil
		case def.Type == index.Keyword:
			if fuzzy >= 0 {
				return &FuzzyQuery{name, w, fuzzy, boost}, nil
			}
			return &TermQuery{name, w, boost}, nil
		}
		tokens := analysis.QueryTokens(w)
		if alts := p.schema.Synonyms[strings.ToLower(w)]; len(alts) > 0 && fuzzy < 0 {
			return synonymQuery(name, append([]string{w}, alts...), boost), nil
		}
		var parts []Query
		for _, t := range tokens {
			if fuzzy >= 0 {
				parts = append(parts, &FuzzyQuery{name, t.Term, fuzzy, boost})
			} else {
				parts = append(parts, &TermQuery{name, t.Term, boost})
			}
		}
		switch len(parts) {
		case 0:
			return &MatchNoneQuery{}, nil // stopwords only
		case 1:
			return parts[0], nil
		}
		// A word split into several tokens (e.g. CJK text) must match about 60% of them.
		return &BoolQuery{Should: parts, MinShouldMatch: int(math.Ceil(float64(len(parts)) * 0.6))}, nil
	})
}

func numericComparison(field, w string) (Query, error) {
	r := &RangeQuery{Field: field, Min: math.Inf(-1), Max: math.Inf(1)}
	op := w[:len(w)-len(strings.TrimLeft(w, "<>="))]
	v, err := strconv.ParseFloat(w[len(op):], 64)
	if err != nil {
		return nil, fmt.Errorf("field %s requires a number, got %q", field, w)
	}
	switch op {
	case "", "=":
		r.Min, r.Max = v, v
	case ">", ">=":
		r.Min, r.ExMin = v, op == ">"
	case "<", "<=":
		r.Max, r.ExMax = v, op == "<"
	default:
		return nil, fmt.Errorf("unknown operator %q", op)
	}
	return r, nil
}

func (p *parser) phrase(field string) (Query, error) {
	p.i++
	start := p.i
	for !p.eof() && p.peek() != '"' {
		p.i++
	}
	if p.eof() {
		return nil, errors.New("unterminated quote")
	}
	text := string(p.src[start:p.i])
	p.i++
	slop := 0
	if p.peek() == '~' {
		p.i++
		v, ok := p.number()
		if !ok {
			return nil, errors.New("~ must be followed by an integer")
		}
		slop = int(v)
	}
	return p.onFields(field, func(def index.FieldDef) (Query, error) {
		switch def.Type {
		case index.Keyword:
			return &TermQuery{def.Name, text, def.Boost}, nil
		case index.Numeric:
			return numericComparison(def.Name, text)
		}
		ph := &PhraseQuery{Field: def.Name, Slop: slop, Boost: def.Boost}
		for _, t := range analysis.QueryTokens(text) {
			ph.Terms = append(ph.Terms, t.Term)
			ph.Positions = append(ph.Positions, t.Pos)
		}
		switch len(ph.Terms) {
		case 0:
			return &MatchNoneQuery{}, nil
		case 1:
			return &TermQuery{def.Name, ph.Terms[0], def.Boost}, nil
		}
		return ph, nil
	})
}

func (p *parser) rangeQuery(field string) (Query, error) {
	if def, _ := p.schema.Field(field); def.Type != index.Numeric {
		return nil, errors.New("range queries need a numeric field, e.g. views:[1 TO 10]")
	}
	r := &RangeQuery{Field: field, Min: math.Inf(-1), Max: math.Inf(1), ExMin: p.peek() == '{'}
	p.i++
	bound := func(dst *float64) error {
		p.skip()
		w := p.word(true)
		if w == "*" {
			return nil
		}
		v, err := strconv.ParseFloat(w, 64)
		if err != nil {
			return fmt.Errorf("invalid range bound %q", w)
		}
		*dst = v
		return nil
	}
	if err := bound(&r.Min); err != nil {
		return nil, err
	}
	if !p.keyword("TO") {
		return nil, errors.New("range is missing TO")
	}
	if err := bound(&r.Max); err != nil {
		return nil, err
	}
	p.skip()
	if p.peek() != ']' && p.peek() != '}' {
		return nil, errors.New("unterminated range")
	}
	r.ExMax = p.peek() == '}'
	p.i++
	return r, nil
}

// synonymQuery matches any alternative; a multi-word alternative is a phrase.
func synonymQuery(field string, alternatives []string, boost float64) Query {
	out := &BoolQuery{}
	for _, alt := range alternatives {
		ph := &PhraseQuery{Field: field, Boost: boost}
		for _, t := range analysis.QueryTokens(alt) {
			ph.Terms, ph.Positions = append(ph.Terms, t.Term), append(ph.Positions, t.Pos)
		}
		switch len(ph.Terms) {
		case 0:
		case 1:
			out.Should = append(out.Should, &TermQuery{field, ph.Terms[0], boost})
		default:
			out.Should = append(out.Should, ph)
		}
	}
	return out
}
