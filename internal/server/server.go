// Package server exposes a data node over HTTP.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/coder-main-software/shardlight/internal/engine"
	"github.com/coder-main-software/shardlight/internal/httpx"
	"github.com/coder-main-software/shardlight/internal/search"
)

// ShardRequest is the body of the second search phase in a cluster.
type ShardRequest struct {
	Params search.Params `json:"params"`
	Stats  *search.Stats `json:"stats"`
}

func status(err error) int {
	var qe *engine.QueryError
	var ie *engine.InputError
	switch {
	case errors.As(err, &qe), errors.As(err, &ie):
		return http.StatusBadRequest
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	}
	return http.StatusInternalServerError
}

func respond(w http.ResponseWriter, v any, err error) {
	if err != nil {
		httpx.Fail(w, status(err), err)
		return
	}
	httpx.Reply(w, v)
}

// New returns the HTTP handler of a data node.
func New(e *engine.Engine, opts httpx.Options) http.Handler {
	rt := httpx.NewRouter(opts)
	ok := map[string]bool{"acknowledged": true}

	// written answers a write, flushing first when ?refresh=true.
	written := func(w http.ResponseWriter, r *http.Request, v any, err error) {
		if err == nil && r.URL.Query().Get("refresh") == "true" {
			err = e.Flush()
		}
		respond(w, v, err)
	}
	rt.Route("POST /docs", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		docs, err := httpx.DecodeDocs(r.Body)
		if err != nil {
			httpx.Fail(w, http.StatusBadRequest, err)
			return
		}
		written(w, r, map[string]int{"indexed": len(docs)}, e.Index(docs...))
	})
	rt.Route("DELETE /docs/{id}", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		written(w, r, ok, e.Delete(r.PathValue("id")))
	})
	rt.Route("POST /flush", httpx.Write, func(w http.ResponseWriter, _ *http.Request) { respond(w, ok, e.Flush()) })
	rt.Route("POST /merge", httpx.Write, func(w http.ResponseWriter, _ *http.Request) { respond(w, ok, e.ForceMerge()) })

	rt.Route("GET /docs/{id}", httpx.Read, func(w http.ResponseWriter, r *http.Request) {
		src, found, err := e.Get(r.PathValue("id"))
		if err == nil && !found {
			httpx.Fail(w, http.StatusNotFound, errors.New("document not found"))
			return
		}
		respond(w, json.RawMessage(src), err)
	})
	handleSearch := rt.Limited(func(w http.ResponseWriter, r *http.Request) {
		p, err := httpx.SearchParams(r)
		if err != nil {
			httpx.Fail(w, http.StatusBadRequest, err)
			return
		}
		res, err := e.Search(r.Context(), p)
		respond(w, res, err)
	})
	rt.Route("GET /search", httpx.Read, handleSearch)
	rt.Route("POST /search", httpx.Read, handleSearch)
	rt.Route("GET /suggest", httpx.Read, rt.Limited(func(w http.ResponseWriter, r *http.Request) {
		limit, err := strconv.Atoi(r.URL.Query().Get("limit"))
		if err != nil || limit <= 0 || limit > 100 {
			limit = 10
		}
		httpx.Reply(w, map[string]any{"suggestions": e.Suggest(r.URL.Query().Get("prefix"), limit)})
	}))
	rt.Route("GET /stats", httpx.Read, func(w http.ResponseWriter, _ *http.Request) {
		httpx.Reply(w, map[string]any{"shards": e.Stats(), "schema": e.Schema()})
	})
	rt.Route("GET /metrics", httpx.Read, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		rt.Metrics.Write(w)
		var docs, segments, bytes int
		for _, s := range e.Stats() {
			docs, segments, bytes = docs+s.LiveDocs, segments+s.Segments, bytes+s.Bytes
		}
		hits, misses := e.CacheCounters()
		fmt.Fprintf(w, "shardlight_live_documents %d\nshardlight_segments %d\nshardlight_segment_bytes %d\n", docs, segments, bytes)
		fmt.Fprintf(w, "shardlight_cache_hits_total %d\nshardlight_cache_misses_total %d\n", hits, misses)
	})

	// Cluster protocol, used by the coordinator.
	rt.Route("POST /_internal/stats", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		var req ShardRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			httpx.Fail(w, http.StatusBadRequest, err)
			return
		}
		st, err := e.LocalStats(req.Params)
		respond(w, st, err)
	})
	rt.Route("POST /_internal/search", httpx.Write, rt.Limited(func(w http.ResponseWriter, r *http.Request) {
		var req ShardRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Stats == nil {
			httpx.Fail(w, http.StatusBadRequest, errors.New("invalid shard request"))
			return
		}
		res, err := e.SearchShard(r.Context(), req.Params, req.Stats)
		respond(w, res, err)
	}))
	return rt
}
