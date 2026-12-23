package archive

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestFilterAccessedSince(t *testing.T) {
	dir := t.TempDir()
	usedDir := filepath.Join(dir, "used")
	staleDir := filepath.Join(dir, "stale")
	if err := os.MkdirAll(usedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(staleDir, 0o755); err != nil {
		t.Fatal(err)
	}

	accessedFile := filepath.Join(usedDir, "accessed.txt")
	modifiedFile := filepath.Join(usedDir, "modified.txt")
	staleFile := filepath.Join(staleDir, "unused.txt")
	keptLink := filepath.Join(usedDir, "link-kept.txt")
	staleLink := filepath.Join(staleDir, "link-stale.txt")

	for _, f := range []string{accessedFile, modifiedFile, staleFile} {
		if err := os.WriteFile(f, []byte("payload"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("accessed.txt", keptLink); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("unused.txt", staleLink); err != nil {
		t.Fatal(err)
	}

	cutoff := time.Now().Add(-10 * time.Minute)
	oldTime := cutoff.Add(-1 * time.Hour)
	newTime := cutoff.Add(5 * time.Minute)

	// accessedFile: old mtime, recent atime -> MUST BE KEPT
	if err := os.Chtimes(accessedFile, newTime, oldTime); err != nil {
		t.Fatal(err)
	}
	// modifiedFile: old atime, recent mtime -> MUST BE KEPT
	if err := os.Chtimes(modifiedFile, oldTime, newTime); err != nil {
		t.Fatal(err)
	}
	// staleFile + staleDir: both atime and mtime before cutoff -> MUST BE PRUNED
	if err := os.Chtimes(staleFile, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(staleDir, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	// Make symlink timestamps old via lutimes-not-required: test keptLink via target, staleLink pruned if old.
	// Note: newly created symlinks have recent mtime, so FilterAccessedSince keeps recently created symlinks.
	paths, err := ResolvePatterns(dir, []string{"used", "stale"})
	if err != nil {
		t.Fatal(err)
	}

	kept, pruned, err := FilterAccessedSince(paths, cutoff)
	if err != nil {
		t.Fatalf("FilterAccessedSince failed: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 pruned file (unused.txt), got %d (kept=%v)", pruned, kept)
	}

	keptSet := make(map[string]bool, len(kept))
	for _, k := range kept {
		keptSet[k] = true
	}
	if !keptSet[accessedFile] || !keptSet[modifiedFile] || !keptSet[keptLink] {
		t.Fatalf("expected accessed/modified files to be kept, got %v", kept)
	}
	if keptSet[staleFile] {
		t.Fatalf("expected stale file %q to be pruned", staleFile)
	}
}
