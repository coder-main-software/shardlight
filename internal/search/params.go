package search

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/coder-main-software/shardlight/internal/index"
)

// Params is the external form of a search request, shared by the HTTP API, the
// CLI, the result cache and the cluster protocol.
type Params struct {
	Q          string    `json:"q"`
	From       int       `json:"from,omitempty"`
	Size       *int      `json:"size,omitempty"`
	Sort       string    `json:"sort,omitempty"` // "field" (descending) or "field:asc"
	RankField  string    `json:"rank_field,omitempty"`
	RankWeight float64   `json:"rank_weight,omitempty"`
	Facets     []string  `json:"facets,omitempty"`
	FacetSize  int       `json:"facet_size,omitempty"`
	Aggs       []AggSpec `json:"aggs,omitempty"`
	Highlight  []string  `json:"highlight,omitempty"`
	ExactTotal bool      `json:"exact_total,omitempty"`
	Cursor     string    `json:"cursor,omitempty"` // next_cursor of the previous page
}

// Cursor marks the last hit of a page. It identifies it by sort key and id, not
// by internal document number, so it stays valid across merges.
type Cursor struct {
	Key  float64 `json:"k"`
	ID   string  `json:"i"`
	Sort string  `json:"s"`
}

func (c Cursor) Encode() string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func decodeCursor(s string) (*Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, errors.New("invalid cursor")
	}
	var c Cursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, errors.New("invalid cursor")
	}
	return &c, nil
}

// Request validates the parameters against the schema and parses the query.
func (p Params) Request(schema *index.Schema) (Request, error) {
	r := Request{From: p.From, Size: 10, RankField: p.RankField, RankWeight: p.RankWeight, Facets: p.Facets,
		FacetSize: p.FacetSize, Aggs: p.Aggs, Highlight: p.Highlight, ExactTotal: p.ExactTotal, sortSpec: p.Sort}
	if p.Size != nil {
		r.Size = *p.Size
	}
	require := func(field string, typ index.FieldType) error {
		if def, ok := schema.Field(field); !ok || def.Type != typ {
			return fmt.Errorf("%q is not a %s field", field, typ)
		}
		return nil
	}
	if p.Sort != "" {
		field, dir, _ := strings.Cut(p.Sort, ":")
		if dir != "" && dir != "asc" && dir != "desc" {
			return r, fmt.Errorf("unknown sort direction %q", dir)
		}
		r.SortField, r.Ascending = field, dir == "asc"
		if err := require(field, index.Numeric); err != nil {
			return r, err
		}
	}
	if p.RankField != "" {
		if err := require(p.RankField, index.Numeric); err != nil {
			return r, err
		}
	}
	for _, f := range p.Facets {
		if err := require(f, index.Keyword); err != nil {
			return r, err
		}
	}
	seen := map[string]bool{}
	for _, a := range p.Aggs {
		if seen[a.Field] {
			return r, fmt.Errorf("duplicate aggregation on %q", a.Field)
		}
		seen[a.Field] = true
		if err := require(a.Field, index.Numeric); err != nil {
			return r, err
		}
		if a.Interval < 0 {
			return r, errors.New("histogram interval must not be negative")
		}
	}
	if p.Cursor != "" {
		c, err := decodeCursor(p.Cursor)
		if err != nil {
			return r, err
		}
		if c.Sort != p.Sort || p.From != 0 {
			return r, errors.New("cursor must be used with the same sort and without from")
		}
		r.After = c
	}
	var err error
	r.Query, err = Parse(p.Q, schema)
	return r, err
}
