package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/coder-main-software/shardlight/internal/engine"
	"github.com/coder-main-software/shardlight/internal/httpx"
	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
	"github.com/coder-main-software/shardlight/internal/server"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func node(t *testing.T) *httptest.Server {
	e, err := engine.Open(t.TempDir(), engine.Config{Shards: 1})
	must(t, err)
	srv := httptest.NewServer(server.New(e, httpx.Options{WriteToken: "s3cret"}))
	t.Cleanup(func() { srv.Close(); e.Close() })
	return srv
}

func TestClusterEqualsSingleNodeAndSurvivesFailures(t *testing.T) {
	ctx := context.Background()
	var cfg Config
	var nodes [3][2]*httptest.Server
	for i := range nodes {
		nodes[i] = [2]*httptest.Server{node(t), node(t)}
		cfg.Shards = append(cfg.Shards, ShardConfig{[]string{nodes[i][0].URL, nodes[i][1].URL}})
	}
	state := filepath.Join(t.TempDir(), "state.json")
	c, err := New(cfg, "s3cret", state)
	must(t, err)
	single, err := engine.Open(t.TempDir(), engine.Config{Shards: 1})
	must(t, err)
	defer single.Close()

	r := rand.New(rand.NewSource(1))
	var docs []index.Document
	for i := range 600 {
		words := make([]string, 3+r.Intn(20))
		for j := range words {
			words[j] = fmt.Sprintf("word%d", r.Intn(1+r.Intn(40)))
		}
		docs = append(docs, index.Document{ID: fmt.Sprintf("d/%d", i), Fields: map[string]any{
			"title": words[0], "body": strings.Join(words, " "), "views": float64(i % 37),
			"tags": []any{fmt.Sprintf("t%d", i%5)}}})
	}
	must(t, c.Index(ctx, docs, true))
	must(t, single.Index(docs...))
	must(t, single.Flush())

	n := 15
	compare := func(label string, p search.Params) {
		t.Helper()
		want, err := single.Search(ctx, p)
		must(t, err)
		got, err := c.Search(ctx, p, false)
		must(t, err)
		if len(got.Hits) != len(want.Hits) || len(want.Hits) == 0 {
			t.Fatalf("%s: %d hits, want %d", label, len(got.Hits), len(want.Hits))
		}
		for i, h := range got.Hits {
			if h.ID != want.Hits[i].ID || h.Score != want.Hits[i].Score {
				t.Fatalf("%s #%d: %s %v, want %s %v", label, i, h.ID, h.Score, want.Hits[i].ID, want.Hits[i].Score)
			}
		}
		if got.Relation == "eq" && want.Relation == "eq" && got.Total != want.Total {
			t.Fatalf("%s: total %d, want %d", label, got.Total, want.Total)
		}
		if fmt.Sprint(got.Facets) != fmt.Sprint(want.Facets) {
			t.Fatalf("%s: facets %v, want %v", label, got.Facets, want.Facets)
		}
		for f, a := range want.Aggs {
			g := got.Aggs[f]
			if g.Count != a.Count || g.Sum != a.Sum || fmt.Sprint(g.Buckets) != fmt.Sprint(a.Buckets) {
				t.Fatalf("%s: aggregation %+v, want %+v", label, g, a)
			}
		}
	}
	queries := []search.Params{
		{Q: "word1 word7", Size: &n},
		{Q: "word3 word9", Size: &n, From: 20, ExactTotal: true},
		{Q: `+word2 -word5`, Size: &n, Facets: []string{"tags"}, Aggs: []search.AggSpec{{Field: "views", Interval: 5}}},
		{Q: "word1*", Size: &n},
		{Q: "word12~1", Size: &n, Sort: "views:asc"},
	}
	for i, p := range queries {
		compare(fmt.Sprint("query ", i), p)
	}
	first, err := c.Search(ctx, queries[0], false)
	must(t, err)
	next := queries[0]
	next.Cursor = first.NextCursor
	compare("cursor page", next)

	got, err := c.Get(ctx, "d/7") // ids containing slashes survive routing
	must(t, err)
	if !strings.Contains(string(got), `"d/7"`) {
		t.Fatalf("wrong document %s", got)
	}

	// A rejected document is the client's fault and must not mark replicas stale.
	bad := []index.Document{{ID: "bad", Fields: map[string]any{"views": "x"}}}
	if err := c.Index(ctx, bad, false); err == nil || !clientFault(err) || len(c.Stale()) != 0 {
		t.Fatalf("validation error: %v stale=%v", err, c.Stale())
	}

	// One replica of every shard dies: searches fail over with identical results.
	for i := range nodes {
		nodes[i][0].Close()
	}
	for i, p := range queries {
		compare(fmt.Sprint("degraded query ", i), p)
	}
	// Writes succeed on the survivors and the dead replicas are recorded.
	extra := []index.Document{}
	for i := range 30 {
		extra = append(extra, index.Document{ID: fmt.Sprint("extra", i), Fields: map[string]any{"title": "zebra"}})
	}
	must(t, c.Index(ctx, extra, true))
	if len(c.Stale()) != 3 {
		t.Fatalf("stale=%v", c.Stale())
	}
	restarted, err := New(cfg, "s3cret", state)
	must(t, err)
	if len(restarted.Stale()) != 3 {
		t.Fatal("stale marks must survive a coordinator restart")
	}

	// A whole shard down: fail by default, or answer partially on request.
	nodes[0][1].Close()
	if _, err := c.Search(ctx, queries[0], false); err == nil {
		t.Fatal("expected a shard failure")
	}
	res, err := c.Search(ctx, queries[0], true)
	must(t, err)
	if res.Shards.Successful != 2 || res.Relation != "gte" {
		t.Fatalf("partial result: %+v", res.Shards)
	}
}
