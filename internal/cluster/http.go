package cluster

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/coder-main-software/shardlight/internal/httpx"
)

func status(err error) int {
	var se *StatusError
	switch {
	case errors.As(err, &se) && clientFault(err):
		return se.Code
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	}
	return http.StatusBadGateway
}

// Handler exposes the public API of the cluster.
func (c *Coordinator) Handler(opts httpx.Options) http.Handler {
	rt := httpx.NewRouter(opts)
	refresh := func(r *http.Request) bool { return r.URL.Query().Get("refresh") == "true" }
	written := func(w http.ResponseWriter, err error) {
		if err != nil {
			httpx.Fail(w, status(err), err)
			return
		}
		httpx.Reply(w, map[string]any{"acknowledged": true, "stale_replicas": c.Stale()})
	}
	rt.Route("POST /docs", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		docs, err := httpx.DecodeDocs(r.Body)
		if err != nil {
			httpx.Fail(w, http.StatusBadRequest, err)
			return
		}
		written(w, c.Index(r.Context(), docs, refresh(r)))
	})
	rt.Route("DELETE /docs/{id}", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		written(w, c.Delete(r.Context(), r.PathValue("id"), refresh(r)))
	})
	rt.Route("POST /flush", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		written(w, c.Flush(r.Context()))
	})
	rt.Route("GET /docs/{id}", httpx.Read, func(w http.ResponseWriter, r *http.Request) {
		doc, err := c.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			httpx.Fail(w, status(err), err)
			return
		}
		httpx.Reply(w, doc)
	})
	handleSearch := rt.Limited(func(w http.ResponseWriter, r *http.Request) {
		p, err := httpx.SearchParams(r)
		if err != nil {
			httpx.Fail(w, http.StatusBadRequest, err)
			return
		}
		res, err := c.Search(r.Context(), p, r.URL.Query().Get("allow_partial") == "true")
		if err != nil {
			httpx.Fail(w, status(err), err)
			return
		}
		httpx.Reply(w, res)
	})
	rt.Route("GET /search", httpx.Read, handleSearch)
	rt.Route("POST /search", httpx.Read, handleSearch)
	rt.Route("GET /_cluster/health", httpx.Read, func(w http.ResponseWriter, r *http.Request) {
		type replica struct {
			Shard int    `json:"shard"`
			URL   string `json:"url"`
			State string `json:"state"` // ok | down | stale
		}
		stale := c.Stale()
		var out []replica
		for i, s := range c.cfg.Shards {
			for _, u := range s.Replicas {
				state := "ok"
				if slices.Contains(stale, u) {
					state = "stale"
				} else if err := c.call(r.Context(), http.MethodGet, u+"/healthz", nil, nil); err != nil {
					state = "down"
				}
				out = append(out, replica{i, u, state})
			}
		}
		httpx.Reply(w, map[string]any{"replicas": out})
	})
	// Clear a stale mark after the replica's data has been resynchronized.
	rt.Route("POST /_cluster/recover", httpx.Write, func(w http.ResponseWriter, r *http.Request) {
		u := r.URL.Query().Get("replica")
		if !slices.Contains(c.Stale(), u) {
			httpx.Fail(w, http.StatusNotFound, fmt.Errorf("replica %q is not marked stale", u))
			return
		}
		written(w, c.setStale(u, false))
	})
	rt.Route("GET /metrics", httpx.Read, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		rt.Metrics.Write(w)
		fmt.Fprintf(w, "shardlight_stale_replicas %d\n", len(c.Stale()))
	})
	return rt
}
