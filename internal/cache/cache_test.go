package cache

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ludocrata/actions-cache/internal/archive"
	"github.com/ludocrata/actions-cache/internal/backend"
	"github.com/ludocrata/actions-cache/internal/backend/local"
)

type trackingStore struct {
	mu           sync.RWMutex
	items        map[string][]byte
	failOnPutNum int32
	putCount     atomic.Int32
	activeOps    atomic.Int32
	peakOps      atomic.Int32
	opDelay      time.Duration
}

func newTrackingStore() *trackingStore {
	return &trackingStore{items: make(map[string][]byte)}
}

func (s *trackingStore) Name() string { return "tracking" }
func (s *trackingStore) Close() error { return nil }

func (s *trackingStore) recordConcurrency() func() {
	cur := s.activeOps.Add(1)
	for {
		peak := s.peakOps.Load()
		if cur <= peak || s.peakOps.CompareAndSwap(peak, cur) {
			break
		}
	}
	if s.opDelay > 0 {
		time.Sleep(s.opDelay)
	}
	return func() { s.activeOps.Add(-1) }
}

func (s *trackingStore) Exists(_ context.Context, key string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.items[key]
	return ok, nil
}

func (s *trackingStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	done := s.recordConcurrency()
	defer done()

	s.mu.RLock()
	data, ok := s.items[key]
	s.mu.RUnlock()
	if !ok {
		return nil, backend.ErrNotFound
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return io.NopCloser(bytes.NewReader(cp)), nil
}

func (s *trackingStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	done := s.recordConcurrency()
	defer done()

	n := s.putCount.Add(1)
	if s.failOnPutNum > 0 && n == s.failOnPutNum {
		return errors.New("injected upload failure")
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.items[key] = data
	s.mu.Unlock()
	return nil
}

func (s *trackingStore) ListPrefix(_ context.Context, prefix string) ([]backend.ObjectInfo, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []backend.ObjectInfo
	for k, v := range s.items {
		if strings.HasPrefix(k, prefix) {
			out = append(out, backend.ObjectInfo{Key: k, Size: int64(len(v)), UpdatedAt: time.Now()})
		}
	}
	return out, nil
}

func createSampleTree(t *testing.T, root string, fileCount int) map[string]string {
	t.Helper()
	expected := make(map[string]string, fileCount)

	if err := os.MkdirAll(filepath.Join(root, "tree", "empty-dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range fileCount {
		sub := filepath.Join(root, "tree", fmt.Sprintf("dir-%02d", i%4))
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		// Varying payload sizes to exercise LPT bin-packing balance.
		payload := strings.Repeat(fmt.Sprintf("file-%02d-", i), (i+1)*64)
		rel := filepath.Join("tree", fmt.Sprintf("dir-%02d", i%4), fmt.Sprintf("f-%02d.txt", i))
		if err := os.WriteFile(filepath.Join(root, rel), []byte(payload), 0o644); err != nil {
			t.Fatal(err)
		}
		expected[rel] = payload
	}
	if err := os.Symlink("f-00.txt", filepath.Join(root, "tree", "dir-00", "link-00.txt")); err != nil {
		t.Fatal(err)
	}
	return expected
}

func TestShardedSaveRestoreRoundtripAndPrefixIsolation(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	srcDir := t.TempDir()
	dstDir := t.TempDir()

	expected := createSampleTree(t, srcDir, 24)

	store, err := local.New(local.Config{Directory: cacheDir, Prefix: "ci"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	saveRes, err := Save(ctx, store, SaveOptions{
		Key:         "linux-go-v1",
		Patterns:    []string{"tree"},
		WorkingDir:  srcDir,
		Compression: archive.CompressionZstd,
		Shards:      8,
		Concurrency: 8,
	})
	if err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	if !saveRes.Saved || saveRes.Shards != 8 || saveRes.FilesArchived != 24 {
		t.Fatalf("unexpected SaveResult: %+v", saveRes)
	}

	// Verify restore-keys lookup ignores internal __shard__/ entries and resolves primary manifest.
	restRes, err := Restore(ctx, store, RestoreOptions{
		PrimaryKey:  "linux-go-v2",
		RestoreKeys: []string{"linux-go-"},
		WorkingDir:  dstDir,
		Concurrency: 8,
	})
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if restRes.CacheHit || restRes.MatchedKey != "linux-go-v1" || restRes.Shards != 8 {
		t.Fatalf("unexpected RestoreResult: %+v", restRes)
	}

	for rel, want := range expected {
		got, err := os.ReadFile(filepath.Join(dstDir, rel))
		if err != nil {
			t.Fatalf("missing restored file %q: %v", rel, err)
		}
		if string(got) != want {
			t.Fatalf("content mismatch for %q", rel)
		}
	}
	if info, err := os.Stat(filepath.Join(dstDir, "tree", "empty-dir")); err != nil || !info.IsDir() {
		t.Fatalf("expected empty-dir to be preserved, err=%v", err)
	}
	target, err := os.Readlink(filepath.Join(dstDir, "tree", "dir-00", "link-00.txt"))
	if err != nil || target != "f-00.txt" {
		t.Fatalf("expected symlink target f-00.txt, got %q err=%v", target, err)
	}
}

func TestSingleArchiveBackwardCompatibility(t *testing.T) {
	ctx := context.Background()
	store := newTrackingStore()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	expected := createSampleTree(t, srcDir, 6)

	saveRes, err := Save(ctx, store, SaveOptions{
		Key:         "single-v1",
		Patterns:    []string{"tree"},
		WorkingDir:  srcDir,
		Compression: archive.CompressionZstd,
		Shards:      1,
	})
	if err != nil {
		t.Fatalf("Save single failed: %v", err)
	}
	if saveRes.Shards != 1 {
		t.Fatalf("expected 1 shard, got %d", saveRes.Shards)
	}

	restRes, err := Restore(ctx, store, RestoreOptions{
		PrimaryKey: "single-v1",
		WorkingDir: dstDir,
	})
	if err != nil {
		t.Fatalf("Restore single failed: %v", err)
	}
	if !restRes.CacheHit || restRes.Shards != 1 {
		t.Fatalf("unexpected RestoreResult: %+v", restRes)
	}
	for rel, want := range expected {
		got, err := os.ReadFile(filepath.Join(dstDir, rel))
		if err != nil || string(got) != want {
			t.Fatalf("restored file %q mismatch: err=%v", rel, err)
		}
	}
}

func TestParallelConcurrencyAndAtomicityAndTamperDetection(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	createSampleTree(t, srcDir, 16)

	// 1. Verify actual concurrent execution (>1 simultaneous Put & Get).
	concStore := newTrackingStore()
	concStore.opDelay = 25 * time.Millisecond
	if _, err := Save(ctx, concStore, SaveOptions{
		Key:         "parallel-k1",
		Patterns:    []string{"tree"},
		WorkingDir:  srcDir,
		Shards:      8,
		Concurrency: 8,
	}); err != nil {
		t.Fatalf("parallel Save failed: %v", err)
	}
	if peak := concStore.peakOps.Load(); peak < 2 {
		t.Fatalf("expected parallel uploads (peak >= 2), got %d", peak)
	}

	concStore.peakOps.Store(0)
	if _, err := Restore(ctx, concStore, RestoreOptions{
		PrimaryKey:  "parallel-k1",
		WorkingDir:  t.TempDir(),
		Concurrency: 8,
	}); err != nil {
		t.Fatalf("parallel Restore failed: %v", err)
	}
	if peak := concStore.peakOps.Load(); peak < 2 {
		t.Fatalf("expected parallel downloads (peak >= 2), got %d", peak)
	}

	// 2. Verify SHA-256 tamper detection on restore.
	var manifest Manifest
	if err := json.Unmarshal(concStore.items["parallel-k1"], &manifest); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	tamperedKey := manifest.Shards[0].Key
	concStore.items[tamperedKey][len(concStore.items[tamperedKey])-1] ^= 0xff
	if _, err := Restore(ctx, concStore, RestoreOptions{
		PrimaryKey:  "parallel-k1",
		WorkingDir:  t.TempDir(),
		Concurrency: 8,
	}); err == nil {
		t.Fatal("expected Restore to fail on tampered shard")
	}

	// 3. Verify partial shard failure NEVER commits the primary manifest key.
	failStore := newTrackingStore()
	failStore.failOnPutNum = 3
	if _, err := Save(ctx, failStore, SaveOptions{
		Key:         "atomic-k1",
		Patterns:    []string{"tree"},
		WorkingDir:  srcDir,
		Shards:      8,
		Concurrency: 4,
	}); err == nil {
		t.Fatal("expected Save to fail when a shard upload fails")
	}
	exists, _ := failStore.Exists(ctx, "atomic-k1")
	if exists {
		t.Fatal("primary manifest key must NOT be written when any shard upload fails")
	}
}

func TestOnlyAccessedPruningAndNoatimeSafety(t *testing.T) {
	ctx := context.Background()
	store := newTrackingStore()
	srcDir := t.TempDir()
	workDir := t.TempDir()

	// Create 6 files with mtime 1 hour in the past to simulate a prior build's cache.
	if err := os.MkdirAll(filepath.Join(srcDir, "deps"), 0o755); err != nil {
		t.Fatal(err)
	}
	oldTime := time.Now().Add(-1 * time.Hour)
	for i := range 6 {
		p := filepath.Join(srcDir, "deps", fmt.Sprintf("dep-%d.txt", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("dep-%d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := Save(ctx, store, SaveOptions{
		Key:        "deps-v1",
		Patterns:   []string{"deps"},
		WorkingDir: srcDir,
		Shards:     4,
	}); err != nil {
		t.Fatalf("initial Save failed: %v", err)
	}

	restRes, err := Restore(ctx, store, RestoreOptions{
		PrimaryKey: "deps-v1",
		WorkingDir: workDir,
	})
	if err != nil {
		t.Fatalf("Restore failed: %v", err)
	}
	if restRes.RestoredAt == "" {
		t.Fatal("expected RestoredAt timestamp to be populated")
	}
	cutoff, err := time.Parse(time.RFC3339Nano, restRes.RestoredAt)
	if err != nil {
		t.Fatalf("parse RestoredAt: %v", err)
	}

	// Ensure wall clock advances strictly past cutoff, then read only dep-0 and dep-1 and add dep-new.
	time.Sleep(15 * time.Millisecond)
	for _, name := range []string{"dep-0.txt", "dep-1.txt"} {
		if _, err := os.ReadFile(filepath.Join(workDir, "deps", name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(workDir, "deps", "dep-new.txt"), []byte("fresh"), 0o644); err != nil {
		t.Fatal(err)
	}

	saveRes, err := Save(ctx, store, SaveOptions{
		Key:           "deps-v2",
		Patterns:      []string{"deps"},
		WorkingDir:    workDir,
		Shards:        4,
		OnlyAccessed:  true,
		AccessedSince: cutoff,
	})
	if err != nil {
		t.Fatalf("OnlyAccessed Save failed: %v", err)
	}

	if archive.SupportsAccessTime(filepath.Join(workDir, "deps")) {
		// Filesystem tracks atime: dep-2..dep-5 (4 files) must be pruned, leaving dep-0, dep-1, dep-new (3 files).
		if saveRes.FilesPruned != 4 || saveRes.FilesArchived != 3 {
			t.Fatalf("expected 3 archived & 4 pruned files, got archived=%d pruned=%d warning=%q",
				saveRes.FilesArchived, saveRes.FilesPruned, saveRes.AccessFilterWarning)
		}

		verifyDir := t.TempDir()
		if _, err := Restore(ctx, store, RestoreOptions{
			PrimaryKey: "deps-v2",
			WorkingDir: verifyDir,
		}); err != nil {
			t.Fatalf("verify Restore failed: %v", err)
		}
		for _, kept := range []string{"dep-0.txt", "dep-1.txt", "dep-new.txt"} {
			if _, err := os.Stat(filepath.Join(verifyDir, "deps", kept)); err != nil {
				t.Fatalf("expected %s to be preserved: %v", kept, err)
			}
		}
		for _, gone := range []string{"dep-2.txt", "dep-3.txt", "dep-4.txt", "dep-5.txt"} {
			if _, err := os.Stat(filepath.Join(verifyDir, "deps", gone)); !os.IsNotExist(err) {
				t.Fatalf("expected unused %s to be pruned", gone)
			}
		}
	} else {
		// noatime mount: must safely fall back with warning and preserve all 7 files.
		if saveRes.AccessFilterWarning == "" || saveRes.FilesArchived != 7 {
			t.Fatalf("expected noatime warning and 7 preserved files, got %+v", saveRes)
		}
	}
}
