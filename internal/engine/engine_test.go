package engine

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// corpus draws words from a Zipf distribution, so postings lengths vary as in real text.
func corpus(n int, seed int64) []index.Document {
	r := rand.New(rand.NewSource(seed))
	z := rand.NewZipf(r, 1.3, 2, 2000)
	docs := make([]index.Document, n)
	for i := range docs {
		words := make([]string, 5+r.Intn(60))
		for j := range words {
			words[j] = fmt.Sprintf("w%d", z.Uint64())
		}
		docs[i] = index.Document{ID: fmt.Sprintf("d%d", i), Fields: map[string]any{
			"body": strings.Join(words, " "), "title": words[0], "views": float64(i % 997)}}
	}
	return docs
}

func open(t testing.TB, shards int, docs []index.Document, batch int) *Engine {
	e, err := Open(t.TempDir(), Config{Shards: shards, Index: index.Options{MaxBufferedDocs: 700}})
	must(t, err)
	t.Cleanup(func() { e.Close() })
	for i := 0; i < len(docs); i += batch {
		must(t, e.Index(docs[i:min(i+batch, len(docs))]...))
	}
	must(t, e.Flush())
	return e
}

func run(t testing.TB, e *Engine, p search.Params) *search.Response {
	t.Helper()
	res, err := e.Search(context.Background(), p)
	must(t, err)
	return res
}

func size(n int) *int { return &n }

// sameHits requires identical order and bit-identical scores.
func sameHits(t *testing.T, label string, a, b []search.Hit) {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("%q: %d hits != %d", label, len(a), len(b))
	}
	for i := range a {
		if a[i].ID != b[i].ID || a[i].Score != b[i].Score {
			t.Fatalf("%q #%d: %s %v != %s %v", label, i, a[i].ID, a[i].Score, b[i].ID, b[i].Score)
		}
	}
}

func TestWandMatchesExhaustive(t *testing.T) {
	e := open(t, 3, corpus(6000, 1), 500)
	for i := 0; i < 6000; i += 11 {
		must(t, e.Delete(fmt.Sprintf("d%d", i)))
	}
	must(t, e.Flush())
	r := rand.New(rand.NewSource(2))
	for range 300 {
		var words []string
		for range 1 + r.Intn(5) {
			words = append(words, fmt.Sprintf("w%d", r.Intn(1+r.Intn(400))))
		}
		q, n := strings.Join(words, " "), 1+r.Intn(20)
		fast := run(t, e, search.Params{Q: q, Size: size(n)})
		slow := run(t, e, search.Params{Q: q, Size: size(n), ExactTotal: true})
		if fast.Algorithm != "block-max-wand" || slow.Algorithm != "exhaustive" {
			t.Fatal("wrong algorithm chosen")
		}
		sameHits(t, q, fast.Hits, slow.Hits)
	}
}

func TestShardingDoesNotChangeResults(t *testing.T) {
	docs := corpus(3000, 3)
	one, many := open(t, 1, docs, 3000), open(t, 5, docs, 170)
	for _, q := range []string{"w1 w7", "+w2 +w3 -w4", `"w0 w1"`, "w1*", "w12~1", "title:w0 views:[100 TO 900]"} {
		p := search.Params{Q: q, Size: size(25), ExactTotal: true}
		a, b := run(t, one, p), run(t, many, p)
		if a.Total != b.Total || a.Total == 0 {
			t.Fatalf("%q: total %d vs %d", q, a.Total, b.Total)
		}
		sameHits(t, q, a.Hits, b.Hits)
	}
}

func TestCursorPagination(t *testing.T) {
	e := open(t, 3, corpus(2000, 5), 300)
	for _, sort := range []string{"", "views", "views:asc"} {
		full := run(t, e, search.Params{Q: "w3 w9", Sort: sort, Size: size(search.MaxWindow)})
		var walked []search.Hit
		cursor := ""
		for page := 0; ; page++ {
			res := run(t, e, search.Params{Q: "w3 w9", Sort: sort, Size: size(37), Cursor: cursor})
			walked = append(walked, res.Hits...)
			if page == 2 {
				must(t, e.ForceMerge()) // cursors do not depend on document numbers
			}
			if cursor = res.NextCursor; cursor == "" {
				break
			}
		}
		if len(walked) != len(full.Hits) {
			t.Fatalf("sort=%q: walked %d of %d", sort, len(walked), len(full.Hits))
		}
		for i := range walked {
			if walked[i].ID != full.Hits[i].ID {
				t.Fatalf("sort=%q: position %d differs", sort, i)
			}
		}
	}
}

func TestAggregations(t *testing.T) {
	docs := corpus(1500, 6)
	e := open(t, 4, docs, 200)
	res := run(t, e, search.Params{Q: "*", Size: size(0), Aggs: []search.AggSpec{{Field: "views", Interval: 100}}})
	agg := res.Aggs["views"]
	sum, counts := 0.0, map[float64]int{}
	for _, d := range docs {
		v := d.Fields["views"].(float64)
		sum += v
		counts[math.Floor(v/100)*100]++
	}
	if agg.Count != 1500 || agg.Sum != sum || agg.Min != 0 || agg.Max != 996 || len(agg.Buckets) != len(counts) {
		t.Fatalf("wrong stats: %+v", agg)
	}
	for _, b := range agg.Buckets {
		if counts[b.From] != b.Count {
			t.Fatalf("bucket %v: %d want %d", b.From, b.Count, counts[b.From])
		}
	}
	_, err := e.Search(context.Background(), search.Params{Q: "*", Aggs: []search.AggSpec{{Field: "views", Interval: 0.5}}})
	if err != nil && !strings.Contains(err.Error(), "buckets") {
		t.Fatal(err)
	}
}

func doc(id, title string, views int, tags ...string) index.Document {
	return index.Document{ID: id, Fields: map[string]any{"title": title, "views": views, "tags": tags}}
}

func TestQuerySemanticsAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	e, err := Open(dir, Config{Shards: 2, CacheSize: 100})
	must(t, err)
	must(t, e.Index(
		doc("1", "the quick brown fox", 10, "animal"),
		doc("2", "brown quick dog", 20, "animal", "pet"),
		doc("3", "search engine design", 30, "tech"),
		doc("4", "engine search", 40, "tech")))
	must(t, e.Flush())
	ids := func(q string) string {
		var out []string
		for _, h := range run(t, e, search.Params{Q: q, Sort: "views:asc"}).Hits {
			out = append(out, h.ID)
		}
		return strings.Join(out, ",")
	}
	check := func(want map[string]string) {
		t.Helper()
		for q, w := range want {
			if got := ids(q); got != w {
				t.Errorf("%q => %q, want %q", q, got, w)
			}
		}
	}
	check(map[string]string{
		`"quick brown"`: "1", `"quick brown"~2`: "1,2", `"search engine"`: "3", "quick -dog": "1",
		"tags:pet": "2", "quick AND dog": "2", "quik~1": "1,2", "bro*": "1,2",
		"views:>=30": "3,4", "quick views:>15": "2", "quick OR views:>35": "1,2,4",
		"NOT tags:animal": "3,4", "(fox OR dog) AND brown": "1,2", "the": "", "*": "1,2,3,4",
	})
	facets := run(t, e, search.Params{Q: "*", Facets: []string{"tags"}}).Facets["tags"]
	if len(facets) != 3 || facets[0].Count != 2 {
		t.Errorf("wrong facets: %v", facets)
	}
	if first, second := run(t, e, search.Params{Q: "fox"}), run(t, e, search.Params{Q: "fox"}); first.Cached || !second.Cached {
		t.Error("only the repeated query should be served from the cache")
	}

	must(t, e.Delete("1"))
	must(t, e.Index(doc("2", "slow turtle", 20)))
	check(map[string]string{"quick": "1,2"}) // the old view until the next flush
	must(t, e.Flush())
	check(map[string]string{"quick": "", "turtle": "2"}) // cache is invalidated by the commit

	must(t, e.Close())
	e, err = Open(dir, Config{})
	must(t, err)
	defer e.Close()
	must(t, e.ForceMerge())
	check(map[string]string{"turtle": "2", "*": "2,3,4"})

	for _, bad := range []search.Params{{Q: "("}, {Q: `"abc`}, {Q: "views:abc"}, {Q: "nope:x"}, {Q: "a^0"},
		{Q: "views:[1 5]"}, {Q: strings.Repeat("(", 100)}, {Sort: "title"}, {Facets: []string{"views"}},
		{Cursor: "???"}, {Sort: "views:sideways"}} {
		if _, err := e.Search(context.Background(), bad); err == nil {
			t.Errorf("%+v should fail", bad)
		}
	}
	err = e.Index(doc("ok", "x", 1), index.Document{ID: "bad", Fields: map[string]any{"views": "NaN"}})
	if err == nil {
		t.Error("the whole batch should be rejected")
	}
	if _, ok, _ := e.Get("ok"); ok {
		t.Error("nothing may be written from a rejected batch")
	}
}

func TestSuggestSpellingAndSynonyms(t *testing.T) {
	schema := index.DefaultSchema()
	schema.Synonyms = map[string][]string{"car": {"automobile", "motor vehicle"}}
	e, err := Open(t.TempDir(), Config{Shards: 2, Schema: schema})
	must(t, err)
	defer e.Close()
	must(t, e.Index(doc("1", "automobile repair", 1), doc("2", "motor vehicle insurance", 2),
		doc("3", "distributed systems distribution", 3), doc("4", "distributed databases", 4)))
	must(t, e.Flush())
	if res := run(t, e, search.Params{Q: "car"}); res.Total != 2 {
		t.Errorf("synonyms: %d hits", res.Total)
	}
	s := e.Suggest("dist", 2)
	if len(s) != 2 || s[0].Word != "distributed" || s[0].Docs != 2 {
		t.Errorf("suggest: %+v", s)
	}
	if got := run(t, e, search.Params{Q: "title:databsaes"}).DidYouMean; got != "title:databases" {
		t.Errorf("did you mean: %q", got)
	}
}

func TestConcurrentIndexSearchMerge(t *testing.T) {
	e, err := Open(t.TempDir(), Config{Shards: 2, CacheSize: 8, Index: index.Options{MaxBufferedDocs: 50, MergeFactor: 3}})
	must(t, err)
	defer e.Close()
	docs := corpus(2000, 4)
	var writers, readers sync.WaitGroup
	done := make(chan struct{})
	for w := range 4 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for i := w; i < len(docs); i += 4 {
				if err := e.Index(docs[i]); err != nil {
					t.Error(err)
					return
				}
				if i%5 == 0 {
					if err := e.Delete(docs[i].ID); err != nil {
						t.Error(err)
					}
				}
			}
		}()
	}
	for i := range 3 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-done:
					return
				case <-time.After(5 * time.Millisecond): // do not starve writers on one core
				}
				p := search.Params{Q: "w0 w1 w2", Size: size(5), ExactTotal: i == 0, Highlight: []string{"body"}}
				if _, err := e.Search(context.Background(), p); err != nil {
					t.Error(err)
					return
				}
				e.Suggest("w1", 5)
			}
		}()
	}
	writers.Wait()
	close(done)
	readers.Wait()
	must(t, e.ForceMerge())
	live := 0
	for _, s := range e.Stats() {
		live += s.LiveDocs
		if s.MergeError != "" {
			t.Error(s.MergeError)
		}
	}
	if live != 1600 {
		t.Fatalf("live documents %d, want 1600", live)
	}
}

func FuzzParse(f *testing.F) {
	for _, s := range []string{`a AND (b OR "c d"~2) -e^2 views:[1 TO *]`, "title:x* y~", "(((", `\`, "url:http://a/b"} {
		f.Add(s)
	}
	schema := index.DefaultSchema()
	f.Fuzz(func(t *testing.T, s string) { search.Parse(s, schema) })
}

func BenchmarkSearch(b *testing.B) {
	e := open(b, 4, corpus(100_000, 9), 5000)
	must(b, e.ForceMerge())
	for _, mode := range []struct {
		name  string
		query string
		exact bool
	}{{"wand", "w1 w5 w300", false}, {"exhaustive", "w1 w5 w300", true}, {"phrase", `"w1 w5"`, false},
		{"fuzzy", "w123~1", false}} {
		b.Run(mode.name, func(b *testing.B) {
			for range b.N {
				run(b, e, search.Params{Q: mode.query, ExactTotal: mode.exact})
			}
		})
	}
}
