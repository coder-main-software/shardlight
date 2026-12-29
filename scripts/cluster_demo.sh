#!/usr/bin/env bash
# Starts 4 data nodes and a coordinator locally, kills a replica and shows failover.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; wait || true; rm -rf "$work"' EXIT
export SHARDLIGHT_TOKEN=${SHARDLIGHT_TOKEN:-demo-token}
go build -o "$work/shardlight" ./cmd/shardlight

for port in 8181 8182 8183 8184; do
  "$work/shardlight" serve -shards 1 -data "$work/node$port" -addr 127.0.0.1:$port 2>"$work/$port.log" &
  pids+=($!)
done
"$work/shardlight" coordinator -config examples/cluster.json -state "$work/state.json" \
  -addr 127.0.0.1:8180 2>"$work/coordinator.log" &
pids+=($!)
for port in 8180 8181 8182 8183 8184; do
  curl -sf --retry 20 --retry-connrefused --retry-delay 0 --retry-max-time 10 127.0.0.1:$port/healthz >/dev/null
done

auth="Authorization: Bearer $SHARDLIGHT_TOKEN"
echo "== index";  curl -s -XPOST '127.0.0.1:8180/docs?refresh=true' -H "$auth" -H 'Content-Type: application/x-ndjson' --data-binary @examples/docs.jsonl
echo "== search"; curl -s '127.0.0.1:8180/search?q=distributed&size=2&facets=tags&aggs=views'
echo "== kill one replica"; kill "${pids[0]}"; wait "${pids[0]}" || true
echo "== search still works"; curl -s '127.0.0.1:8180/search?q=distributed&size=2'
echo "== write marks the dead replica stale"
for i in 6 7 8 9; do
  curl -s -XPOST '127.0.0.1:8180/docs?refresh=true' -H "$auth" -H 'Content-Type: application/json' \
    -d "{\"id\":\"$i\",\"title\":\"written during an outage $i\"}"
done
echo "== health"; curl -s 127.0.0.1:8180/_cluster/health
