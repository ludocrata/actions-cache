package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

type memStore struct {
	items map[string]struct {
		data    []byte
		updated time.Time
	}
}

func newMemStore() *memStore {
	return &memStore{
		items: make(map[string]struct {
			data    []byte
			updated time.Time
		}),
	}
}

func (m *memStore) Name() string { return "mem" }
func (m *memStore) Close() error { return nil }

func (m *memStore) Exists(_ context.Context, key string) (bool, error) {
	_, ok := m.items[key]
	return ok, nil
}

func (m *memStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	it, ok := m.items[key]
	if !ok {
		return nil, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(it.data)), nil
}

func (m *memStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	m.items[key] = struct {
		data    []byte
		updated time.Time
	}{data: data, updated: time.Now()}
	return nil
}

func (m *memStore) ListPrefix(_ context.Context, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	for k, v := range m.items {
		if strings.HasPrefix(k, prefix) {
			out = append(out, ObjectInfo{Key: k, Size: int64(len(v.data)), UpdatedAt: v.updated})
		}
	}
	return out, nil
}

func TestKeyEncodingPreservesPrefix(t *testing.T) {
	keys := []string{
		"Linux-go-1.27:sha256/abc",
		"Linux-go-1.27:sha256/def",
		"macOS node 24 + pnpm%test",
	}
	for _, k := range keys {
		enc := EncodeKey(k)
		dec, err := DecodeKey(enc)
		if err != nil || dec != k {
			t.Fatalf("roundtrip failed for %q: enc=%q dec=%q err=%v", k, enc, dec, err)
		}
	}

	p := EncodeKey("Linux-go-1.27:")
	full := EncodeKey("Linux-go-1.27:sha256/abc")
	if !strings.HasPrefix(full, p) {
		t.Fatalf("expected %q to have prefix %q", full, p)
	}

	obj := ObjectName("/ci/caches/", "Linux-go:v1")
	gotKey, ok := KeyFromObjectName("ci/caches", obj)
	if !ok || gotKey != "Linux-go:v1" {
		t.Fatalf("KeyFromObjectName(%q) = (%q, %v)", obj, gotKey, ok)
	}
}

func TestResolvePrecedenceAndRecency(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()

	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	t3 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)

	store.items["linux-go-old"] = struct {
		data    []byte
		updated time.Time
	}{data: []byte("1"), updated: t1}
	store.items["linux-go-new"] = struct {
		data    []byte
		updated time.Time
	}{data: []byte("2"), updated: t2}
	store.items["linux-other-newest"] = struct {
		data    []byte
		updated time.Time
	}{data: []byte("3"), updated: t3}

	// Exact match wins
	res, err := Resolve(ctx, store, "linux-go-old", []string{"linux-go-"})
	if err != nil || !res.ExactMatch || res.MatchedKey != "linux-go-old" {
		t.Fatalf("expected exact hit, got %+v err=%v", res, err)
	}

	// First matching restore-key pattern wins over later pattern even if later has newer entry
	res, err = Resolve(ctx, store, "linux-go-missing", []string{"linux-go-", "linux-"})
	if err != nil || res.ExactMatch || res.MatchedKey != "linux-go-new" {
		t.Fatalf("expected newest entry in first matching prefix (linux-go-new), got %+v err=%v", res, err)
	}

	// Miss returns ErrNotFound
	_, err = Resolve(ctx, store, "windows-go-1", []string{"windows-"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}
