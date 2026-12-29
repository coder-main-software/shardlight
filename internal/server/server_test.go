package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/coder-main-software/shardlight/internal/engine"
	"github.com/coder-main-software/shardlight/internal/httpx"
)

func TestHTTP(t *testing.T) {
	e, err := engine.Open(t.TempDir(), engine.Config{Shards: 2, CacheSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	srv := httptest.NewServer(New(e, httpx.Options{WriteToken: "secret", ReadToken: "reader", MaxConcurrent: 4}))
	defer srv.Close()
	call := func(method, path, body, token string, want int, contains string) {
		t.Helper()
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		out, _ := io.ReadAll(res.Body)
		if res.StatusCode != want || !strings.Contains(string(out), contains) {
			t.Errorf("%s %s => %d %s", method, path, res.StatusCode, out)
		}
	}
	docs := `[{"id":"1","title":"hello world","views":5},{"id":"2","title":"<b>hello</b>","views":50}]`
	call("POST", "/docs", docs, "reader", 401, "")
	call("POST", "/docs?refresh=true", docs, "secret", 200, `"indexed":2`)
	call("POST", "/docs", `[{"title":"no id"}]`, "secret", 400, "id")
	call("POST", "/docs", `{"id":"x","views":"many"}`, "secret", 400, "number")
	call("GET", "/search?q=hello", "", "", 401, "")
	call("GET", "/search?q=hello&highlight=title", "", "reader", 200, `\u0026lt;b\u0026gt;`)
	call("GET", "/search?q=*&aggs=views:10&sort=views", "", "reader", 200, `"buckets"`)
	call("POST", "/search", `{"q":"world","size":1}`, "reader", 200, `"id":"1"`)
	call("POST", "/search", `{"qq":"typo"}`, "reader", 400, "unknown field")
	call("GET", "/search?q=(", "", "reader", 400, "error")
	call("GET", "/search?size=abc", "", "reader", 400, "number")
	call("GET", "/suggest?prefix=hel", "", "reader", 200, `"word":"hello"`)
	call("GET", "/docs/1", "", "reader", 200, "hello world")
	call("DELETE", "/docs/1?refresh=true", "", "secret", 200, "true")
	call("GET", "/docs/1", "", "reader", 404, "")
	call("POST", "/merge", "", "secret", 200, "true")
	call("GET", "/stats", "", "reader", 200, `"LiveDocs"`)
	call("GET", "/metrics", "", "reader", 200, "shardlight_request_seconds_bucket")
	call("GET", "/healthz", "", "", 200, "ok")
}
