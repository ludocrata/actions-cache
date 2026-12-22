package local

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"time"

	"github.com/ludocrata/actions-cache/internal/backend"
)

func TestLocalStoreCRUDAndExpiry(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	store, err := New(Config{Directory: dir, Prefix: "ci/node"})
	if err != nil {
		t.Fatalf("New local store: %v", err)
	}
	defer func() { _ = store.Close() }()

	if exists, err := store.Exists(ctx, "node-v1"); err != nil || exists {
		t.Fatalf("expected missing key, got exists=%v err=%v", exists, err)
	}

	payload := []byte("cached-archive-bytes")
	if err := store.Put(ctx, "node-v1", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("Put node-v1: %v", err)
	}

	// Ensure distinct modtime for recency check.
	time.Sleep(15 * time.Millisecond)
	if err := store.Put(ctx, "node-v2", bytes.NewReader([]byte("newer")), 5); err != nil {
		t.Fatalf("Put node-v2: %v", err)
	}

	res, err := backend.Resolve(ctx, store, "node-v3", []string{"node-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "node-v2" {
		t.Fatalf("expected node-v2 fallback, got %+v err=%v", res, err)
	}

	rc, err := store.Get(ctx, "node-v1")
	if err != nil {
		t.Fatalf("Get node-v1: %v", err)
	}
	got, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(got) != string(payload) {
		t.Fatalf("unexpected payload %q", got)
	}

	// Test MaxAge expiry
	oldTime := time.Now().Add(-2 * time.Hour)
	if err := os.Chtimes(store.filePath("node-v1"), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	expiring, err := New(Config{Directory: dir, Prefix: "ci/node", MaxAge: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := expiring.Exists(ctx, "node-v1"); err != nil || ok {
		t.Fatalf("expected expired node-v1 to be ignored, got ok=%v err=%v", ok, err)
	}
}
