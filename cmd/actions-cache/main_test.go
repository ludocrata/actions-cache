package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
	artifact := filepath.Join(workDir, "build", "app.out")
	if err := os.WriteFile(artifact, []byte("compiled-binary-v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Save cache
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
	var saved saveOutput
	if err := json.Unmarshal([]byte(outStr), &saved); err != nil {
		t.Fatalf("unmarshal saveOutput %q: %v", outStr, err)
	}
	if !saved.Saved || saved.FilesArchived != 1 {
		t.Fatalf("unexpected saveOutput: %+v", saved)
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
	var skipped saveOutput
	_ = json.Unmarshal([]byte(outStr), &skipped)
	if skipped.Saved || skipped.SkippedReason == "" {
		t.Fatalf("expected skipped save, got %+v", skipped)
	}

	// 3. Remove workspace artifact and restore via restore-key prefix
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
	var restored restoreOutput
	if err := json.Unmarshal([]byte(outStr), &restored); err != nil {
		t.Fatalf("unmarshal restoreOutput %q: %v", outStr, err)
	}
	if restored.CacheHit || restored.MatchedKey != "linux-build-v1" {
		t.Fatalf("expected partial restore hit on linux-build-v1, got %+v", restored)
	}

	got, err := os.ReadFile(artifact)
	if err != nil || string(got) != "compiled-binary-v1" {
		t.Fatalf("restored artifact mismatch: %q err=%v", got, err)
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
