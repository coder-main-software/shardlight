// Package cluster distributes an index over data nodes. A coordinator routes
// writes to every replica of a shard and searches in two phases, so scores equal
// those of a single node.
//
// This is deliberately not a consensus system. Run one coordinator. A replica
// that misses an acknowledged write is marked stale (persistently) and receives
// no traffic until an operator resynchronizes it and clears the mark.
package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
	"github.com/coder-main-software/shardlight/internal/server"
)

const writeTimeout = 30 * time.Second

type ShardConfig struct {
	Replicas []string `json:"replicas"` // base URLs, e.g. http://10.0.0.1:8080
}

type Config struct {
	Shards []ShardConfig `json:"shards"`
}

type Coordinator struct {
	cfg       Config
	token     string
	statePath string
	client    *http.Client
	writeMu   []sync.Mutex // one writer per shard keeps replicas in the same order
	rr        atomic.Uint64

	mu    sync.Mutex
	stale map[string]bool
}

// New creates a coordinator. token is the write token of the data nodes and
// statePath stores the stale replica set.
func New(cfg Config, token, statePath string) (*Coordinator, error) {
	if len(cfg.Shards) == 0 {
		return nil, errors.New("cluster config has no shards")
	}
	seen := map[string]bool{}
	for i, s := range cfg.Shards {
		if len(s.Replicas) == 0 {
			return nil, fmt.Errorf("shard %d has no replicas", i)
		}
		for j, u := range s.Replicas {
			u = strings.TrimRight(u, "/")
			parsed, err := url.Parse(u)
			if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || seen[u] {
				return nil, fmt.Errorf("invalid or duplicate replica URL %q", u)
			}
			seen[u], cfg.Shards[i].Replicas[j] = true, u
		}
	}
	c := &Coordinator{cfg: cfg, token: token, statePath: statePath, stale: map[string]bool{},
		writeMu: make([]sync.Mutex, len(cfg.Shards)),
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse // never forward the token elsewhere
		}}}
	raw, err := os.ReadFile(statePath)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	default:
		var list []string
		if err := json.Unmarshal(raw, &list); err != nil {
			return nil, fmt.Errorf("corrupt cluster state: %w", err)
		}
		for _, u := range list {
			c.stale[u] = true
		}
	}
	return c, nil
}

// StatusError carries the HTTP status a node answered with.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string { return e.Message }

// clientFault reports whether retrying on another replica is pointless.
func clientFault(err error) bool {
	var se *StatusError
	return errors.As(err, &se) && (se.Code == http.StatusBadRequest || se.Code == http.StatusNotFound)
}

func (c *Coordinator) call(ctx context.Context, method, url string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		var e struct{ Error string }
		_ = json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&e)
		if e.Error == "" {
			e.Error = res.Status
		}
		return &StatusError{res.StatusCode, e.Error}
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// Stale returns the replicas currently excluded from traffic.
func (c *Coordinator) Stale() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := []string{}
	for u := range c.stale {
		out = append(out, u)
	}
	slices.Sort(out)
	return out
}

func (c *Coordinator) setStale(replica string, stale bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if stale {
		c.stale[replica] = true
	} else {
		delete(c.stale, replica)
	}
	var list []string
	for u := range c.stale {
		list = append(list, u)
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return index.WriteFileAtomic(c.statePath, raw)
}

// healthy returns the usable replicas of a shard, rotated for load balancing.
func (c *Coordinator) healthy(shard int) []string {
	c.mu.Lock()
	var out []string
	for _, u := range c.cfg.Shards[shard].Replicas {
		if !c.stale[u] {
			out = append(out, u)
		}
	}
	c.mu.Unlock()
	if len(out) > 1 {
		k := int(c.rr.Add(1) % uint64(len(out)))
		out = append(out[k:], out[:k]...)
	}
	return out
}

// failover tries replicas in turn and returns the one that answered.
func (c *Coordinator) failover(ctx context.Context, replicas []string, do func(string) error) (string, error) {
	err := errors.New("no in-sync replica")
	for _, u := range replicas {
		if err = do(u); err == nil || clientFault(err) || ctx.Err() != nil {
			return u, err
		}
	}
	return "", err
}

func (c *Coordinator) route(id string) int {
	h := fnv.New32a()
	h.Write([]byte(id))
	return int(h.Sum32() % uint32(len(c.cfg.Shards)))
}

// write applies a request to all in-sync replicas. It succeeds if at least one
// does; those that failed are marked stale before the write is acknowledged.
func (c *Coordinator) write(ctx context.Context, shard int, method, path string, body []byte) error {
	c.writeMu[shard].Lock()
	defer c.writeMu[shard].Unlock()
	replicas := c.healthy(shard)
	if len(replicas) == 0 {
		return fmt.Errorf("shard %d has no in-sync replica", shard)
	}
	// A client that disconnects must not abort replication halfway and get a
	// healthy replica marked stale, so the write has its own deadline.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	errs := make([]error, len(replicas))
	var wg sync.WaitGroup
	for i, u := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = c.call(ctx, method, u+path, body, nil)
		}()
	}
	wg.Wait()
	if !slices.Contains(errs, nil) {
		return errs[0] // nothing applied: retrying the idempotent write is safe
	}
	for i, err := range errs {
		if err != nil {
			if err := c.setStale(replicas[i], true); err != nil {
				return fmt.Errorf("record stale replica: %w", err)
			}
		}
	}
	return nil
}

func suffix(refresh bool) string {
	if refresh {
		return "?refresh=true"
	}
	return ""
}

// Index routes documents by id. It is atomic per shard, not across shards.
func (c *Coordinator) Index(ctx context.Context, docs []index.Document, refresh bool) error {
	groups := make([][]map[string]any, len(c.cfg.Shards))
	for _, d := range docs {
		flat := map[string]any{}
		for k, v := range d.Fields {
			flat[k] = v
		}
		flat["id"] = d.ID
		i := c.route(d.ID)
		groups[i] = append(groups[i], flat)
	}
	errs := make([]error, len(groups))
	var wg sync.WaitGroup
	for i, g := range groups {
		if len(g) == 0 {
			continue
		}
		body, err := json.Marshal(g)
		if err != nil {
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = c.write(ctx, i, http.MethodPost, "/docs"+suffix(refresh), body)
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (c *Coordinator) Delete(ctx context.Context, id string, refresh bool) error {
	return c.write(ctx, c.route(id), http.MethodDelete, "/docs/"+url.PathEscape(id)+suffix(refresh), nil)
}

func (c *Coordinator) Get(ctx context.Context, id string) (json.RawMessage, error) {
	var out json.RawMessage
	_, err := c.failover(ctx, c.healthy(c.route(id)), func(u string) error {
		return c.call(ctx, http.MethodGet, u+"/docs/"+url.PathEscape(id), nil, &out)
	})
	return out, err
}

func (c *Coordinator) Flush(ctx context.Context) error {
	var errs []error
	for i := range c.cfg.Shards {
		errs = append(errs, c.write(ctx, i, http.MethodPost, "/flush", nil))
	}
	return errors.Join(errs...)
}

type ShardSummary struct {
	Total      int      `json:"total"`
	Successful int      `json:"successful"`
	Failures   []string `json:"failures,omitempty"`
}

type Response struct {
	search.Response
	Shards ShardSummary `json:"shards"`
}

type shardResult struct {
	replica string
	stats   search.Stats
	res     search.Response
	err     error
}

// Search gathers statistics from every shard, then has each score with the sum.
func (c *Coordinator) Search(ctx context.Context, p search.Params, allowPartial bool) (*Response, error) {
	size := 10
	if p.Size != nil {
		size = min(max(*p.Size, 0), search.MaxWindow)
	}
	from := min(max(p.From, 0), search.MaxWindow-size)
	p.Size, p.From = &size, from

	results := make([]shardResult, len(c.cfg.Shards))
	each := func(fn func(int, *shardResult)) {
		var wg sync.WaitGroup
		for i := range results {
			if results[i].err != nil {
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				fn(i, &results[i])
			}()
		}
		wg.Wait()
	}
	phaseOne, err := json.Marshal(server.ShardRequest{Params: p})
	if err != nil {
		return nil, err
	}
	each(func(i int, r *shardResult) {
		r.replica, r.err = c.failover(ctx, c.healthy(i), func(u string) error {
			r.stats = search.Stats{}
			return c.call(ctx, http.MethodPost, u+"/_internal/stats", phaseOne, &r.stats)
		})
	})
	global := &search.Stats{}
	for i := range results {
		if results[i].err == nil {
			global.Merge(&results[i].stats)
		}
	}
	phaseTwo, err := json.Marshal(server.ShardRequest{Params: p, Stats: global})
	if err != nil {
		return nil, err
	}
	each(func(i int, r *shardResult) {
		// Prefer the replica that produced the statistics.
		replicas := append([]string{r.replica}, slices.DeleteFunc(c.healthy(i), func(u string) bool { return u == r.replica })...)
		_, r.err = c.failover(ctx, replicas, func(u string) error {
			r.res = search.Response{}
			return c.call(ctx, http.MethodPost, u+"/_internal/search", phaseTwo, &r.res)
		})
	})
	return merge(p, results, allowPartial)
}

func merge(p search.Params, results []shardResult, allowPartial bool) (*Response, error) {
	out := &Response{Shards: ShardSummary{Total: len(results)}}
	out.Relation, out.Hits = "eq", []search.Hit{}
	facets := map[string]map[string]int{}
	for i := range results {
		r := &results[i]
		if r.err != nil {
			if clientFault(r.err) || !allowPartial {
				return nil, fmt.Errorf("shard %d: %w", i, r.err)
			}
			out.Shards.Failures = append(out.Shards.Failures, fmt.Sprintf("shard %d: %v", i, r.err))
			out.Relation = "gte"
			continue
		}
		out.Shards.Successful++
		out.Total += r.res.Total
		out.Algorithm, out.Query = r.res.Algorithm, r.res.Query
		out.TookMicros = max(out.TookMicros, r.res.TookMicros)
		if r.res.Relation == "gte" {
			out.Relation = "gte"
		}
		out.Hits = append(out.Hits, r.res.Hits...)
		for field, values := range r.res.Facets {
			if facets[field] == nil {
				facets[field] = map[string]int{}
			}
			for _, v := range values {
				facets[field][v.Value] += v.Count
			}
		}
		for field, a := range r.res.Aggs {
			if out.Aggs == nil {
				out.Aggs = map[string]*search.Agg{}
			}
			if out.Aggs[field] == nil {
				out.Aggs[field] = &search.Agg{}
			}
			if err := out.Aggs[field].Merge(a); err != nil {
				return nil, &StatusError{http.StatusBadRequest, err.Error()}
			}
		}
	}
	if out.Shards.Successful == 0 {
		return nil, errors.New("all shards failed: " + strings.Join(out.Shards.Failures, "; "))
	}
	for _, a := range out.Aggs {
		a.Finish()
	}
	facetSize := p.FacetSize
	if facetSize <= 0 {
		facetSize = 10
	}
	for field, counts := range facets {
		if out.Facets == nil {
			out.Facets = map[string][]search.FacetValue{}
		}
		out.Facets[field] = search.TopFacets(counts, facetSize)
	}
	slices.SortFunc(out.Hits, func(a, b search.Hit) int {
		if a.SortKey != b.SortKey {
			if a.SortKey > b.SortKey {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	out.Hits = out.Hits[min(p.From, len(out.Hits)):min(p.From+*p.Size, len(out.Hits))]
	if *p.Size > 0 && len(out.Hits) == *p.Size {
		last := out.Hits[len(out.Hits)-1]
		out.NextCursor = search.Cursor{Key: last.SortKey, ID: last.ID, Sort: p.Sort}.Encode()
	}
	return out, nil
}
