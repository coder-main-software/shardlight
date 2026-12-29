// Command shardlight runs a data node, a cluster coordinator, or one-off tasks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/coder-main-software/shardlight/internal/cluster"
	"github.com/coder-main-software/shardlight/internal/crawler"
	"github.com/coder-main-software/shardlight/internal/engine"
	"github.com/coder-main-software/shardlight/internal/httpx"
	"github.com/coder-main-software/shardlight/internal/index"
	"github.com/coder-main-software/shardlight/internal/search"
	"github.com/coder-main-software/shardlight/internal/server"
)

const usage = `usage:
  shardlight index       [-data DIR] [-shards N] [-schema FILE] FILE.jsonl
  shardlight search      [-data DIR] [-size N] QUERY
  shardlight serve       [-data DIR] [-addr HOST:PORT] [-schema FILE] [-max-concurrent N] [-cache N] [-log]
  shardlight coordinator -config cluster.json [-state FILE] [-addr HOST:PORT]
  shardlight crawl       [-data DIR] [-max N] [-depth N] [-allow-private] URL...

environment:
  SHARDLIGHT_TOKEN       protects writes and the cluster protocol
  SHARDLIGHT_READ_TOKEN  protects reads`

type flags struct {
	data, addr, schema, config, state           string
	shards, size, maxPages, depth, limit, cache int
	logRequests, allowPrivate                   bool
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) (err error) {
	if len(args) == 0 {
		return errors.New(usage)
	}
	cmd := args[0]
	var f flags
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.StringVar(&f.data, "data", "./data", "index directory")
	fs.StringVar(&f.addr, "addr", "127.0.0.1:8080", "listen address")
	fs.StringVar(&f.schema, "schema", "", "schema JSON, used when the index is created")
	fs.StringVar(&f.config, "config", "", "cluster config JSON")
	fs.StringVar(&f.state, "state", "cluster-state.json", "coordinator state file")
	fs.IntVar(&f.shards, "shards", 4, "local shards, used when the index is created")
	fs.IntVar(&f.size, "size", 10, "number of results")
	fs.IntVar(&f.maxPages, "max", 100, "maximum pages to crawl")
	fs.IntVar(&f.depth, "depth", 3, "maximum link depth")
	fs.IntVar(&f.limit, "max-concurrent", 128, "concurrent searches before rejecting")
	fs.IntVar(&f.cache, "cache", 1000, "cached search responses, 0 disables")
	fs.BoolVar(&f.logRequests, "log", false, "log every request")
	fs.BoolVar(&f.allowPrivate, "allow-private", false, "let the crawler reach private addresses")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := httpx.Options{WriteToken: os.Getenv("SHARDLIGHT_TOKEN"), ReadToken: os.Getenv("SHARDLIGHT_READ_TOKEN"),
		MaxConcurrent: f.limit, Timeout: 30 * time.Second}
	if f.logRequests {
		opts.Logger = slog.New(slog.NewJSONHandler(os.Stderr, nil))
	}

	switch cmd {
	case "coordinator":
		var cfg cluster.Config
		if err := readJSON(f.config, &cfg); err != nil {
			return fmt.Errorf("read -config: %w", err)
		}
		c, err := cluster.New(cfg, opts.WriteToken, f.state)
		if err != nil {
			return err
		}
		return serve(ctx, f.addr, c.Handler(opts))
	case "index", "crawl", "search":
		if fs.NArg() == 0 {
			return errors.New(usage)
		}
	case "serve":
	default:
		return errors.New(usage)
	}

	cfg := engine.Config{Shards: f.shards, Index: index.Options{SyncWrites: cmd == "serve"}}
	if cmd == "serve" {
		cfg.FlushInterval, cfg.CacheSize = time.Second, f.cache
	}
	if f.schema != "" {
		cfg.Schema = &index.Schema{}
		if err := readJSON(f.schema, cfg.Schema); err != nil {
			return fmt.Errorf("read -schema: %w", err)
		}
	}
	e, err := engine.Open(f.data, cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, e.Close()) }()

	switch cmd {
	case "index":
		return indexFile(e, fs.Arg(0))
	case "search":
		res, err := e.Search(ctx, search.Params{Q: strings.Join(fs.Args(), " "), Size: &f.size,
			Highlight: []string{"title", "body"}})
		if err != nil {
			return err
		}
		out := json.NewEncoder(os.Stdout)
		out.SetIndent("", "  ")
		out.SetEscapeHTML(false)
		return out.Encode(res)
	case "crawl":
		return crawl(ctx, e, crawler.Config{Seeds: fs.Args(), MaxPages: f.maxPages, MaxDepth: f.depth,
			Workers: 8, Delay: 500 * time.Millisecond, AllowPrivate: f.allowPrivate})
	default:
		return serve(ctx, f.addr, server.New(e, opts))
	}
}

func readJSON(path string, v any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}

func indexFile(e *engine.Engine, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	docs, err := httpx.DecodeDocs(f)
	if err != nil {
		return err
	}
	if err := e.Index(docs...); err != nil {
		return err
	}
	fmt.Printf("indexed %d documents\n", len(docs))
	return e.Flush()
}

func crawl(ctx context.Context, e *engine.Engine, cfg crawler.Config) error {
	pages, err := crawler.Crawl(ctx, cfg)
	if err != nil {
		return err
	}
	if len(pages) == 0 && !cfg.AllowPrivate {
		log.Print("hint: private and loopback addresses are blocked unless -allow-private is set")
	}
	pages = crawler.Dedup(pages)
	ranks := crawler.PageRank(pages)
	docs := make([]index.Document, len(pages))
	for i, p := range pages {
		docs[i] = index.Document{ID: p.URL, Fields: map[string]any{
			"url": p.URL, "title": p.Title, "body": p.Text, "pagerank": ranks[p.URL]}}
	}
	if err := e.Index(docs...); err != nil {
		return err
	}
	fmt.Printf("crawled and indexed %d pages\n", len(docs))
	return e.Flush()
}

func serve(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 60 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 2 * time.Minute}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Printf("listening on http://%s", addr)
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
