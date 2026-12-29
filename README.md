# shardlight

A full-text search engine written in Go. Use it as a library, run it as an HTTP
server, or split an index across several nodes. It depends only on the standard
library.

This is a young project. It suits prototypes, small internal tools and reading
the code to see how a search engine works. Check [Limitations](#limitations)
before relying on it for more.

## Library

```bash
go get github.com/coder-main-software/shardlight
```

```go
idx, err := shardlight.Open("./data", nil)
if err != nil {
	log.Fatal(err)
}
defer idx.Close()

err = idx.Add(shardlight.Document{
	ID:     "1",
	Fields: map[string]any{"title": "Inverted indexes", "body": "How postings lists work"},
})
if err != nil {
	log.Fatal(err)
}
if err := idx.Flush(); err != nil { // makes the writes searchable
	log.Fatal(err)
}

res, err := idx.Search(context.Background(), shardlight.Query{Q: "posting"})
```

Set `Options.FlushInterval` to flush in the background instead.

## Command line

```bash
go install github.com/coder-main-software/shardlight/cmd/shardlight@latest
```

From a checkout:

```bash
go build ./cmd/shardlight
./shardlight index  -data ./data -schema examples/schema.json examples/docs.jsonl
./shardlight search -data ./data 'distributed search'
./shardlight serve  -data ./data                      # http://127.0.0.1:8080
./shardlight crawl  -data ./web https://example.com/
```

Flags go before positional arguments. Only one process can open a data
directory at a time.

## What it does

Documents are stored in immutable, memory-mapped segments with a write-ahead log
in front and background merging behind. Ranking is BM25 with field boosts, and
Block-Max WAND skips documents that cannot make the top results.

Queries support boolean logic, phrases, proximity, prefixes, fuzzy matching,
numeric ranges and synonyms. Results can be highlighted, sorted, faceted,
aggregated and paged with cursors. There is also word completion and spelling
correction.

## Query syntax

| Syntax | Meaning |
|---|---|
| `go search` | either term |
| `+go -java`, `a AND b`, `NOT c`, `(a OR b)` | boolean logic |
| `"distributed system"`, `"quick fox"~2` | phrase, proximity |
| `title:go`, `tags:search` | one field |
| `dist*`, `serch~1` | prefix, fuzzy |
| `go^3` | boost |
| `views:[10 TO 100]`, `views:>=10` | numeric range |

Text is stemmed, so prefixes match stems: `runn*` does not find "running".

## HTTP API

| Method and path | |
|---|---|
| `POST /docs` | add or replace: one object, an array or NDJSON. `?refresh=true` flushes |
| `GET /docs/{id}`, `DELETE /docs/{id}` | read, delete |
| `GET /search`, `POST /search` | search |
| `GET /suggest?prefix=dis&limit=5` | word completion (single node only) |
| `POST /flush`, `POST /merge` | maintenance (`/merge`: single node only) |
| `GET /stats`, `GET /_cluster/health` | node status, cluster status |
| `GET /healthz`, `GET /metrics` | monitoring |

Search takes these parameters, in the query string or a JSON body: `q`, `from`,
`size`, `cursor`, `sort` (`views` or `views:asc`), `facets`, `facet_size`,
`aggs`, `highlight`, `rank_field`, `rank_weight`, `exact_total`.

```bash
curl 'localhost:8080/search?q=search&facets=tags&aggs=views:1000&highlight=title'
curl -XPOST localhost:8080/search -H 'Content-Type: application/json' \
  -d '{"q":"search","size":5,"aggs":[{"field":"views","interval":1000}]}'
```

When `total_relation` is `gte`, some matches were skipped and `total` is a lower
bound; ask for `exact_total=true` if you need the real count. To page deeply,
send `next_cursor` back as `cursor` with the same query. `from + size` is capped
at 10,000.

## Schema

Fields are `text`, `keyword` or `numeric`. Text fields with a `boost` are
searched by default. Other fields are stored but not indexed. The schema and
shard count are fixed when an index is created. See `examples/schema.json`.

## Security

Set `SHARDLIGHT_TOKEN` to protect writes and node-to-node requests, and
`SHARDLIGHT_READ_TOKEN` to protect reads. Without them anyone who can reach the
port can use it. The server speaks plain HTTP, so keep it on loopback or a private
network, or put a TLS proxy in front.

The crawler refuses loopback and private addresses unless you pass
`-allow-private`.

## Cluster

Start each data node with `shardlight serve -shards 1`, list the nodes in a file
like `examples/cluster.json`, then run
`shardlight coordinator -config cluster.json`. All nodes need the same schema and
token. `scripts/cluster_demo.sh` starts four nodes and a coordinator locally and
stops one to show failover.

A write succeeds if at least one in-sync replica takes it. Replicas that fail are
marked stale and receive no traffic. To bring one back:

1. Pause writes.
2. Stop the stale node and a healthy node of the same shard, copy the healthy
   data directory over the stale one, and start both.
3. Send `POST /_cluster/recover?replica=<url>` to the coordinator and resume.

A search fails if a whole shard is down, unless you pass `allow_partial=true`.

## Limitations

- There is one coordinator and no consensus protocol. Recovery is manual and
  shards cannot be added or moved.
- A batch spanning several shards is not atomic. Retrying a failed write is safe.
- The cluster has no suggestions or spelling correction.
- Flush, merge and log replay work in memory.
- Sorting, facets and aggregations visit every match.
- Fuzzy queries are much slower than term queries.
- The result cache is limited by entry count, not size.
- Stemming is English only. CJK text is split into n-grams, which can match
  across word boundaries.
- The crawler handles only UTF-8, parses HTML loosely and ignores wildcards in
  robots.txt.

## Development

`make test`, `make bench`, `make fuzz`. The design is described in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## License

[MIT](LICENSE)
