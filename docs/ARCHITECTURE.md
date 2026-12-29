# Architecture

| Package | Contents |
|---|---|
| `.` | public library API |
| `internal/analysis` | tokenizer, stopwords, Porter stemmer, CJK n-grams |
| `internal/index` | segments, term dictionary, postings, WAL, commit, merge |
| `internal/search` | query parser, iterators, BM25, Block-Max WAND, aggregations |
| `internal/engine` | local shards and result cache |
| `internal/httpx` | auth, limits, metrics, request decoding |
| `internal/server` | data node API |
| `internal/cluster` | coordinator |
| `internal/crawler` | crawler, SimHash, PageRank |

## Writes

A batch is analyzed outside the lock, appended to the WAL and buffered. A flush
writes a new segment and the deletion bitmaps, replaces `manifest.json`
atomically and then truncates the WAL. Replay is idempotent, so a crash between
any of these steps is harmless.

## Reads

A search takes the current segment list under a small mutex. A flush holds that
mutex only to swap the list, so searches do not wait on disk writes. Segments are
reference counted: a merge can unlink one while a search is still reading it, and
it is unmapped when the last reader releases it. Anything that outlives a request
is copied out of the mapping.

The file format is documented at the top of `internal/index/format.go`. Only
section offsets and one term in every 32 are kept on the heap.

## Scoring

Statistics are summed over all segments first, so splitting documents differently
does not change scores. The exception is deleted documents, which count until a
merge drops them. Ties are broken by document ID, which keeps cursors valid
across merges.

Each postings block stores its highest term frequency and shortest field length.
WAND turns these into score bounds, and segments share the best k-th score found
so far.

## Cluster search

The coordinator first collects term statistics from one replica of every shard,
then sends the totals back and asks each shard for its top `from + size`. Results
match a single node except when replicas have merged at different times, or a
prefix or fuzzy query expands to more than 128 terms.

## Tests

The tests check that WAND and exhaustive search return identical results, that
sharded and clustered setups match a single index, that a torn WAL is recovered
and a damaged segment rejected, and that concurrent indexing, search and merging
pass the race detector.
