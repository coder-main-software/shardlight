# gosearch

A full-text search engine written with the Go standard library only (Go 1.22+).
It runs as a single node or as a sharded, replicated cluster.

## Quick start

```bash
go build -o gosearch ./cmd/gosearch
./gosearch index  -data ./data -schema examples/schema.json examples/docs.jsonl
./gosearch search -data ./data 'distributed search'
./gosearch serve  -data ./data                      # http://127.0.0.1:8080
./gosearch crawl  -data ./web https://example.com/  # crawl, dedupe, PageRank, index
./scripts/cluster_demo.sh                           # 4 nodes + coordinator with failover
```

Flags come before positional arguments. `search`, `index` and `serve` cannot open
the same directory at the same time (file lock).

## Features

- **Storage:** immutable memory-mapped segments, front-coded term dictionary,
  block-compressed postings with skip data, WAL, atomic commits, tiered merging.
- **Ranking:** BM25 with field boosts, Block-Max WAND, static rank signals.
- **Queries:** boolean, phrase and proximity, prefix, fuzzy, numeric ranges, synonyms.
- **Results:** highlighting, facets, numeric aggregations and histograms, sorting,
  cursor pagination, suggestions, spelling correction, result cache.
- **Cluster:** routing, replication, two-phase distributed scoring, read failover.
- **Operations:** token auth, request timeouts, overload rejection, Prometheus
  metrics, JSON request logs.

## Query syntax

| Syntax | Meaning |
|---|---|
| `go search` | match any term (OR) |
| `+go -java`, `a AND b`, `NOT c`, `(a OR b)` | boolean logic |
| `"distributed system"`, `"quick fox"~2` | phrase, proximity |
| `title:go`, `tags:search` | field scoping |
| `dist*`, `serch~1` | prefix, fuzzy |
| `go^3` | boost |
| `views:[10 TO 100]`, `views:>=10` | numeric range |

Text is stemmed, so prefix queries match stems (`runn*` does not match "running").

## HTTP API

| Method and path | Description |
|---|---|
| `POST /docs[?refresh=true]` | object, array or NDJSON; same id replaces |
| `GET /docs/{id}`, `DELETE /docs/{id}` | real-time read, delete |
| `GET /search`, `POST /search` | search |
| `GET /suggest?prefix=dis&limit=5` | word completion (node only) |
| `POST /flush`, `POST /merge` | maintenance (`/merge` node only) |
| `GET /stats` (node), `GET /_cluster/health` (coordinator) | status |
| `GET /healthz`, `GET /metrics` | monitoring |

Search parameters (query string or JSON body): `q`, `from`, `size`, `cursor`,
`sort` (`views` or `views:asc`), `facets`, `facet_size`, `aggs`, `highlight`,
`rank_field`, `rank_weight`, `exact_total`.

```bash
curl 'localhost:8080/search?q=search&facets=tags&aggs=views:1000&highlight=title'
curl -XPOST localhost:8080/search -H 'Content-Type: application/json' \
  -d '{"q":"search","size":5,"aggs":[{"field":"views","interval":1000}]}'
```

`total_relation` is `gte` when pruning skipped documents; set `exact_total=true`
for an exact count. Pass `next_cursor` back as `cursor` (same query and sort) to
page arbitrarily deep; `from + size` is limited to 10,000.

## Schema

Field types are `text`, `keyword` and `numeric`. Text fields with a `boost` are
searched by default. Fields not in the schema are stored but not indexed. The
schema and local shard count are fixed when the index is created (`-schema`,
`-shards`). See `examples/schema.json`.

## Security

Set `GOSEARCH_TOKEN` to protect writes and the cluster protocol, and
`GOSEARCH_READ_TOKEN` to protect reads. Without them the endpoints are open, so
keep the default loopback address or put an authenticating TLS gateway in front.
The server itself speaks plain HTTP. In a cluster, give nodes and coordinator the
same `GOSEARCH_TOKEN` and keep the nodes on a private network.

The crawler refuses loopback and private addresses unless `-allow-private` is set.

## Running a cluster

Start each data node with `serve -shards 1`, list them in a config such as
`examples/cluster.json`, and start `coordinator -config cluster.json`. All nodes
must use the same schema.

A write is acknowledged if at least one in-sync replica of the shard applied it;
replicas that failed are marked stale and get no more traffic. To bring one back:

1. Pause writes.
2. Stop the stale node and a healthy node of the same shard, copy the healthy
   data directory over the stale one, and start both.
3. `POST /_cluster/recover?replica=<url>` on the coordinator, then resume writes.

Search fails if a whole shard is unavailable, unless `allow_partial=true`.

## Testing

`make test` (with the race detector), `make bench`, `make fuzz`. See
`docs/ARCHITECTURE.md` for the design, the tested invariants and the limits.
