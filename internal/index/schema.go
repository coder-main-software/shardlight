// Package index implements storage: analysis, segment format, WAL, commits and merging.
package index

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"

	"github.com/coder-main-software/shardlight/internal/analysis"
)

type FieldType string

const (
	Text    FieldType = "text"    // tokenized, supports phrase queries
	Keyword FieldType = "keyword" // indexed as a whole value, facetable
	Numeric FieldType = "numeric" // columnar, supports ranges, sorting and aggregations
)

type FieldDef struct {
	Name  string    `json:"name"`
	Type  FieldType `json:"type"`
	Boost float64   `json:"boost,omitempty"` // text fields with Boost > 0 are searched by default
}

type Schema struct {
	Fields   []FieldDef          `json:"fields"`
	Synonyms map[string][]string `json:"synonyms,omitempty"` // lowercase word -> alternatives, applied at query time
}

func DefaultSchema() *Schema {
	return &Schema{Fields: []FieldDef{
		{Name: "title", Type: Text, Boost: 2},
		{Name: "body", Type: Text, Boost: 1},
		{Name: "tags", Type: Keyword},
		{Name: "author", Type: Keyword},
		{Name: "url", Type: Keyword},
		{Name: "published", Type: Numeric},
		{Name: "views", Type: Numeric},
		{Name: "pagerank", Type: Numeric},
	}}
}

func (s *Schema) Field(name string) (FieldDef, bool) {
	for _, f := range s.Fields {
		if f.Name == name {
			return f, true
		}
	}
	return FieldDef{}, false
}

func (s *Schema) DefaultFields() []FieldDef {
	var out []FieldDef
	for _, f := range s.Fields {
		if f.Type == Text && f.Boost > 0 {
			out = append(out, f)
		}
	}
	return out
}

func (s *Schema) Validate() error {
	seen := map[string]bool{}
	for _, f := range s.Fields {
		if f.Name == "" || f.Name == "id" || f.Name[0] == '_' || seen[f.Name] {
			return fmt.Errorf("schema: invalid or duplicate field name %q", f.Name)
		}
		if f.Type != Text && f.Type != Keyword && f.Type != Numeric {
			return fmt.Errorf("schema: field %q has unknown type %q", f.Name, f.Type)
		}
		seen[f.Name] = true
	}
	return nil
}

// Document is the unit of writing. Fields outside the schema are stored, not indexed.
type Document struct {
	ID     string         `json:"id"`
	Fields map[string]any `json:"fields"`
}

// analyzedDoc is an analyzed document waiting to be flushed.
type analyzedDoc struct {
	seq      uint64
	id       string
	source   []byte
	terms    map[string]map[string][]uint32 // field → term → positions
	lengths  map[string]uint32
	numbers  map[string]float64
	keywords map[string][]string
}

func toNumber(v any) (float64, bool) {
	if n, ok := v.(json.Number); ok {
		f, err := n.Float64()
		return f, err == nil
	}
	r := reflect.ValueOf(v)
	switch {
	case r.CanInt():
		return float64(r.Int()), true
	case r.CanUint():
		return float64(r.Uint()), true
	case r.CanFloat():
		return r.Float(), true
	}
	return 0, false
}

func toStrings(v any) ([]string, error) {
	switch x := v.(type) {
	case nil:
		return nil, nil
	case string:
		return []string{x}, nil
	case []string:
		return x, nil
	case []any:
		out := make([]string, 0, len(x))
		for _, e := range x {
			s, ok := e.(string)
			if !ok {
				return nil, fmt.Errorf("array element must be a string, got %T", e)
			}
			out = append(out, s)
		}
		return out, nil
	}
	return nil, fmt.Errorf("expected a string or string array, got %T", v)
}

func analyze(schema *Schema, d Document) (*analyzedDoc, error) {
	if d.ID == "" {
		return nil, errors.New("document is missing an id")
	}
	src, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("document %s: %w", d.ID, err)
	}
	a := &analyzedDoc{id: d.ID, source: src, terms: map[string]map[string][]uint32{},
		lengths: map[string]uint32{}, numbers: map[string]float64{}, keywords: map[string][]string{}}
	words := map[string][]uint32{}
	a.terms[WordsField], a.lengths[WordsField] = words, 1
	for _, f := range schema.Fields {
		v, ok := d.Fields[f.Name]
		if !ok || v == nil {
			continue
		}
		if f.Type == Numeric {
			n, ok := toNumber(v)
			if !ok {
				return nil, fmt.Errorf("document %s: field %s must be a number", d.ID, f.Name)
			}
			if math.IsNaN(n) || math.IsInf(n, 0) {
				return nil, fmt.Errorf("document %s: field %s is not a finite number", d.ID, f.Name)
			}
			a.numbers[f.Name] = n
			continue
		}
		values, err := toStrings(v)
		if err != nil {
			return nil, fmt.Errorf("document %s: field %s: %w", d.ID, f.Name, err)
		}
		terms := map[string][]uint32{}
		if f.Type == Keyword {
			var uniq []string
			for _, s := range values {
				if _, dup := terms[s]; !dup && s != "" {
					terms[s] = []uint32{0}
					uniq = append(uniq, s)
				}
			}
			sort.Strings(uniq)
			a.keywords[f.Name] = uniq
			a.lengths[f.Name] = uint32(len(uniq))
		} else {
			base, length := 0, 0
			for _, s := range values {
				last, max := -1, -1
				for _, t := range analysis.IndexTokens(s) {
					terms[t.Term] = append(terms[t.Term], uint32(base+t.Pos))
					if len(t.Word) >= 2 && len(t.Word) <= 40 {
						words[t.Word] = []uint32{0}
					}
					if t.Pos != last {
						length++
						last = t.Pos
					}
					max = t.Pos
				}
				base += max + 101 // gap between values so phrases never match across them
			}
			a.lengths[f.Name] = uint32(length)
		}
		a.terms[f.Name] = terms
	}
	return a, nil
}
