package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ludocrata/actions-cache/internal/cache"
)

func captureRun(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	origStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	runErr := fn()
	_ = w.Close()
	os.Stdout = origStdout

	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)
	_ = r.Close()
	return buf.String(), runErr
}

func TestCLISaveRestoreLifecycle(t *testing.T) {
	ctx := context.Background()
	cacheDir := t.TempDir()
	workDir := t.TempDir()

	if err := os.MkdirAll(filepath.Join(workDir, "build"), 0o755); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		p := filepath.Join(workDir, "build", fmt.Sprintf("app-%02d.out", i))
		if err := os.WriteFile(p, []byte(fmt.Sprintf("compiled-binary-%02d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Save cache (local backend defaults to "files" individual SHA-256 layout)
	outStr, err := captureRun(t, func() error {
		return runSave(ctx, []string{
			"--backend=local",
			"--local-dir=" + cacheDir,
			"--working-dir=" + workDir,
			"--key=linux-build-v1",
			"--path=build",
		})
	})
	if err != nil {
		t.Fatalf("runSave failed: %v", err)
	}
	var saved cache.SaveResult
	if err := json.Unmarshal([]byte(outStr), &saved); err != nil {
		t.Fatalf("unmarshal SaveResult %q: %v", outStr, err)
	}
	if !saved.Saved || saved.FilesArchived != 10 || saved.Layout != string(cache.LayoutFiles) {
		t.Fatalf("unexpected SaveResult: %+v", saved)
	}

	// 1b. Save with explicit --layout=chunked --shards=8
	outStr, err = captureRun(t, func() error {
		return runSave(ctx, []string{
			"--backend=local",
			"--local-dir=" + cacheDir,
			"--working-dir=" + workDir,
			"--layout=chunked",
			"--shards=8",
			"--key=linux-chunked-v1",
			"--path=build",
		})
	})
	if err != nil {
		t.Fatalf("chunked runSave failed: %v", err)
	}
	var savedChunked cache.SaveResult
	if err := json.Unmarshal([]byte(outStr), &savedChunked); err != nil {
		t.Fatal(err)
	}
	if !savedChunked.Saved || savedChunked.Layout != string(cache.LayoutChunked) || savedChunked.Shards != 8 {
		t.Fatalf("unexpected chunked SaveResult: %+v", savedChunked)
	}

	// 2. Duplicate save without --force should skip
	outStr, err = captureRun(t, func() error {
		return runSave(ctx, []string{
			"--backend=local",
			"--local-dir=" + cacheDir,
			"--working-dir=" + workDir,
			"--key=linux-build-v1",
			"--path=build",
		})
	})
	if err != nil {
		t.Fatalf("second runSave failed: %v", err)
	}
	var skipped cache.SaveResult
	_ = json.Unmarshal([]byte(outStr), &skipped)
	if skipped.Saved || skipped.SkippedReason == "" {
		t.Fatalf("expected skipped save, got %+v", skipped)
	}

	// 3. Remove workspace artifacts and restore via restore-key prefix (8 parallel downloads/extractions)
	if err := os.RemoveAll(filepath.Join(workDir, "build")); err != nil {
		t.Fatal(err)
	}

	outStr, err = captureRun(t, func() error {
		return runRestore(ctx, []string{
			"--backend=local",
			"--local-dir=" + cacheDir,
			"--working-dir=" + workDir,
			"--key=linux-build-v2",
			"--restore-key=linux-build-",
		})
	})
	if err != nil {
		t.Fatalf("runRestore failed: %v", err)
	}
	var restored cache.RestoreResult
	if err := json.Unmarshal([]byte(outStr), &restored); err != nil {
		t.Fatalf("unmarshal RestoreResult %q: %v", outStr, err)
	}
	if restored.CacheHit || restored.MatchedKey != "linux-build-v1" || restored.Layout != string(cache.LayoutFiles) {
		t.Fatalf("expected partial files-layout restore hit on linux-build-v1, got %+v", restored)
	}

	for i := range 10 {
		p := filepath.Join(workDir, "build", fmt.Sprintf("app-%02d.out", i))
		got, err := os.ReadFile(p)
		want := fmt.Sprintf("compiled-binary-%02d", i)
		if err != nil || string(got) != want {
			t.Fatalf("restored artifact %d mismatch: %q err=%v", i, got, err)
		}
	}

	// 4. Fail-on-miss returns error
	_, err = captureRun(t, func() error {
		return runRestore(ctx, []string{
			"--backend=local",
			"--local-dir=" + cacheDir,
			"--key=non-existent",
			"--fail-on-miss",
		})
	})
	if err == nil {
		t.Fatal("expected error with --fail-on-miss on cache miss")
	}
}
