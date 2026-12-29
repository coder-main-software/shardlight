.PHONY: build test bench fuzz serve cluster
build:
	go build -o bin/shardlight ./cmd/shardlight
test:
	go vet ./... && go test -race ./...
bench:
	go test -run '^$$' -bench . -benchmem ./internal/engine
fuzz:
	go test -run '^$$' -fuzz FuzzParse -fuzztime 60s ./internal/engine
serve: build
	./bin/shardlight index -data data -schema examples/schema.json examples/docs.jsonl && ./bin/shardlight serve -data data
cluster:
	./scripts/cluster_demo.sh
