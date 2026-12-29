package shardlight_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"testing"

	"github.com/coder-main-software/shardlight"
)

func Example() {
	dir, err := os.MkdirTemp("", "shardlight")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	idx, err := shardlight.Open(dir, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer idx.Close()

	err = idx.Add(
		shardlight.Document{ID: "1", Fields: map[string]any{"title": "Inverted indexes", "body": "How postings lists work"}},
		shardlight.Document{ID: "2", Fields: map[string]any{"title": "Raft", "body": "Consensus for replicated logs"}},
	)
	if err != nil {
		log.Fatal(err)
	}
	if err := idx.Flush(); err != nil {
		log.Fatal(err)
	}

	res, err := idx.Search(context.Background(), shardlight.Query{Q: "posting", Size: shardlight.Limit(5)})
	if err != nil {
		log.Fatal(err)
	}
	for _, hit := range res.Hits {
		fmt.Println(hit.ID, hit.Fields["title"])
	}
	// Output: 1 Inverted indexes
}

func TestPublicAPI(t *testing.T) {
	dir := t.TempDir()
	idx, err := shardlight.Open(dir, &shardlight.Options{Shards: 2})
	if err != nil {
		t.Fatal(err)
	}
	err = idx.Add(shardlight.Document{ID: "a", Fields: map[string]any{"views": uint32(7), "published": int32(3)}})
	if err != nil {
		t.Fatal(err)
	}
	d, ok, err := idx.Get("a")
	if err != nil || !ok || d.Fields["views"] != float64(7) {
		t.Fatalf("Get = %+v, %v, %v", d, ok, err)
	}
	var qe *shardlight.QueryError
	if _, err := idx.Search(context.Background(), shardlight.Query{Q: "("}); !errors.As(err, &qe) {
		t.Fatalf("want QueryError, got %v", err)
	}
	if err := idx.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Search(context.Background(), shardlight.Query{Q: "a"}); !errors.Is(err, shardlight.ErrClosed) {
		t.Fatalf("Search after Close: %v", err)
	}

	other := &shardlight.Schema{Fields: []shardlight.Field{{Name: "name", Type: shardlight.Text, Boost: 1}}}
	if _, err := shardlight.Open(dir, &shardlight.Options{Schema: other}); err == nil {
		t.Fatal("opening with a different schema should fail")
	}
	idx, err = shardlight.Open(dir, &shardlight.Options{Schema: shardlight.DefaultSchema()})
	if err != nil {
		t.Fatalf("same schema: %v", err)
	}
	idx.Close()
}
