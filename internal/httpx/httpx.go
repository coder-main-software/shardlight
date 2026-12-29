// Package httpx holds the HTTP plumbing shared by data nodes and the coordinator.
package httpx

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
)

const maxWriteBody = 32 << 20

type Options struct {
	WriteToken    string // required for writes and the cluster protocol
	ReadToken     string // required for reads; the write token is also accepted
	MaxConcurrent int    // concurrent searches before answering 429; 0 is unlimited
	Timeout       time.Duration
	Logger        *slog.Logger
}

type Access int

const (
	Public Access = iota
	Read
	Write
)

// Router is a ServeMux with authentication, limits, logging and metrics.
type Router struct {
	*http.ServeMux
	Metrics *Metrics
	opts    Options
	slots   chan struct{}
}

func NewRouter(opts Options) *Router {
	r := &Router{ServeMux: http.NewServeMux(), Metrics: NewMetrics(), opts: opts}
	if opts.MaxConcurrent > 0 {
		r.slots = make(chan struct{}, opts.MaxConcurrent)
	}
	r.Route("GET /healthz", Public, func(w http.ResponseWriter, _ *http.Request) {
		Reply(w, map[string]string{"status": "ok"})
	})
	return r
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func authorized(r *http.Request, tokens ...string) bool {
	got := []byte(r.Header.Get("Authorization"))
	for _, t := range tokens {
		if t != "" && subtle.ConstantTimeCompare(got, []byte("Bearer "+t)) == 1 {
			return true
		}
	}
	return false
}

// Route registers a handler with the given access level.
func (rt *Router) Route(pattern string, access Access, h http.HandlerFunc) {
	rt.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &recorder{w, http.StatusOK}
		defer func() {
			took := time.Since(start)
			rt.Metrics.Observe(pattern, rec.status, took)
			if rt.opts.Logger != nil {
				rt.opts.Logger.Info("request", "route", pattern, "status", rec.status, "took", took)
			}
		}()
		o := rt.opts
		switch {
		case access == Write && o.WriteToken != "" && !authorized(r, o.WriteToken),
			access == Read && o.ReadToken != "" && !authorized(r, o.ReadToken, o.WriteToken):
			Fail(rec, http.StatusUnauthorized, errors.New("unauthorized"))
			return
		}
		if access == Write {
			// Refuse cross-site "simple requests" from browsers.
			ct := r.Header.Get("Content-Type")
			if r.Method == http.MethodPost && r.ContentLength != 0 &&
				!strings.HasPrefix(ct, "application/json") && !strings.HasPrefix(ct, "application/x-ndjson") {
				Fail(rec, http.StatusUnsupportedMediaType, errors.New("Content-Type must be application/json"))
				return
			}
		}
		r.Body = http.MaxBytesReader(rec, r.Body, maxWriteBody)
		if o.Timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), o.Timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		h(rec, r)
	})
}

// Limited applies the concurrency limit: overload is rejected, not queued.
func (rt *Router) Limited(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if rt.slots != nil {
			select {
			case rt.slots <- struct{}{}:
				defer func() { <-rt.slots }()
			default:
				w.Header().Set("Retry-After", "1")
				Fail(w, http.StatusTooManyRequests, errors.New("too many concurrent searches"))
				return
			}
		}
		h(w, r)
	}
}

func Reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(v)
}

func Fail(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}

// SearchParams reads a search request from a JSON body (POST) or the query string.
func SearchParams(r *http.Request) (search.Params, error) {
	var p search.Params
	if r.Method == http.MethodPost {
		dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&p); err != nil {
			return p, fmt.Errorf("invalid request body: %w", err)
		}
		return p, nil
	}
	v := r.URL.Query()
	list := func(key string) []string {
		if v.Get(key) == "" {
			return nil
		}
		return strings.Split(v.Get(key), ",")
	}
	var bad error
	number := func(key string) float64 {
		if v.Get(key) == "" {
			return 0
		}
		n, err := strconv.ParseFloat(v.Get(key), 64)
		if err != nil {
			bad = fmt.Errorf("parameter %s must be a number", key)
		}
		return n
	}
	p = search.Params{Q: v.Get("q"), From: int(number("from")), Sort: v.Get("sort"), RankField: v.Get("rank_field"),
		RankWeight: number("rank_weight"), Facets: list("facets"), FacetSize: int(number("facet_size")),
		Highlight: list("highlight"), ExactTotal: v.Get("exact_total") == "true", Cursor: v.Get("cursor")}
	if v.Get("size") != "" {
		n := int(number("size"))
		p.Size = &n
	}
	for _, a := range list("aggs") { // "views" or "views:100"
		field, interval, has := strings.Cut(a, ":")
		spec := search.AggSpec{Field: field}
		if has {
			n, err := strconv.ParseFloat(interval, 64)
			if err != nil {
				bad = fmt.Errorf("invalid histogram interval %q", interval)
			}
			spec.Interval = n
		}
		p.Aggs = append(p.Aggs, spec)
	}
	return p, bad
}

// DecodeDocs reads a JSON object, an array, or NDJSON. Documents are flat
// objects: {"id":"1","title":"...","views":3}
func DecodeDocs(r io.Reader) ([]index.Document, error) {
	dec := json.NewDecoder(r)
	var docs []index.Document
	for {
		var v any
		if err := dec.Decode(&v); err == io.EOF {
			return docs, nil
		} else if err != nil {
			return nil, err
		}
		items, ok := v.([]any)
		if !ok {
			items = []any{v}
		}
		for _, item := range items {
			m, ok := item.(map[string]any)
			if !ok {
				return nil, errors.New("a document must be a JSON object")
			}
			id, _ := m["id"].(string)
			if id == "" {
				return nil, errors.New("every document needs a non-empty string id")
			}
			delete(m, "id")
			docs = append(docs, index.Document{ID: id, Fields: m})
		}
	}
}
