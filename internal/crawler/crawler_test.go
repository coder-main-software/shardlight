package crawler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCrawlRobotsAndPageRank(t *testing.T) {
	site := map[string]string{
		"/":  `<title>Home</title><a href="/a">a</a><a href='/b#x'>b</a><a href="/private/x">p</a><a href="http://other.invalid/">o</a><script>var s="<a href=/js>"</script>`,
		"/a": `<title>A</title>alpha page content about indexing <a href="/b">b</a>`,
		"/b": `<title>B</title>beta page content about ranking and crawling <a href="/">home</a>`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/robots.txt" {
			fmt.Fprint(w, "User-agent: *\nDisallow: /private/\n")
			return
		}
		body, ok := site[r.URL.Path]
		if !ok {
			t.Errorf("unexpected request for %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, body)
	}))
	defer srv.Close()
	pages, err := Crawl(context.Background(), Config{Seeds: []string{srv.URL}, MaxPages: 10, MaxDepth: 3, Workers: 3, AllowPrivate: true})
	if err != nil || len(pages) != 3 {
		t.Fatalf("pages=%d err=%v", len(pages), err)
	}
	blocked, err := Crawl(context.Background(), Config{Seeds: []string{srv.URL}, MaxPages: 10})
	if err != nil || len(blocked) != 0 {
		t.Fatalf("loopback must be blocked by default: pages=%d err=%v", len(blocked), err)
	}
	ranks := PageRank(pages)
	if ranks[srv.URL+"/b"] <= ranks[srv.URL+"/a"] {
		t.Errorf("b has more inbound links and should rank higher: %v", ranks)
	}
	if got := Dedup(append(pages, pages[1])); len(got) != 3 {
		t.Errorf("pages after dedup=%d", len(got))
	}
}
