package archive

import (
	"archive/tar"
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestPackUnpackAllCompressions(t *testing.T) {
	compressions := []Compression{CompressionZstd, CompressionGzip, CompressionNone}

	for _, comp := range compressions {
		t.Run(string(comp), func(t *testing.T) {
			src := t.TempDir()
			if err := os.MkdirAll(filepath.Join(src, "pkg", "nested"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(src, "pkg", "a.txt"), []byte("hello world"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(src, "pkg", "nested", "b.txt"), []byte("nested data"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(src, "pkg", "skip.log"), []byte("ignore me"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("a.txt", filepath.Join(src, "pkg", "link.txt")); err != nil {
				t.Fatal(err)
			}

			var buf bytes.Buffer
			packStats, err := Pack(&buf, PackOptions{
				BaseDir:     src,
				Patterns:    []string{"pkg", "!pkg/*.log"},
				Compression: comp,
			})
			if err != nil {
				t.Fatalf("Pack failed: %v", err)
			}
			if packStats.FilesArchived != 2 {
				t.Fatalf("expected 2 regular files archived, got %d", packStats.FilesArchived)
			}
			if packStats.BytesWritten == 0 {
				t.Fatalf("expected non-zero archive bytes")
			}

			dst := t.TempDir()
			unpackStats, err := Unpack(&buf, UnpackOptions{BaseDir: dst})
			if err != nil {
				t.Fatalf("Unpack failed: %v", err)
			}
			if unpackStats.FilesExtracted < 2 {
				t.Fatalf("expected at least 2 extracted entries, got %d", unpackStats.FilesExtracted)
			}

			gotA, err := os.ReadFile(filepath.Join(dst, "pkg", "a.txt"))
			if err != nil || string(gotA) != "hello world" {
				t.Fatalf("unexpected a.txt: %q, err=%v", gotA, err)
			}
			gotB, err := os.ReadFile(filepath.Join(dst, "pkg", "nested", "b.txt"))
			if err != nil || string(gotB) != "nested data" {
				t.Fatalf("unexpected b.txt: %q, err=%v", gotB, err)
			}
			if _, err := os.Stat(filepath.Join(dst, "pkg", "skip.log")); !os.IsNotExist(err) {
				t.Fatalf("expected skip.log to be excluded")
			}
			linkTarget, err := os.Readlink(filepath.Join(dst, "pkg", "link.txt"))
			if err != nil || linkTarget != "a.txt" {
				t.Fatalf("unexpected symlink target: %q, err=%v", linkTarget, err)
			}
		})
	}
}

func TestPackUnpackAbsolutePath(t *testing.T) {
	baseDir := t.TempDir()
	externalDir := t.TempDir()
	extFile := filepath.Join(externalDir, "cached.bin")
	if err := os.WriteFile(extFile, []byte("external cache payload"), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if _, err := Pack(&buf, PackOptions{
		BaseDir:     baseDir,
		Patterns:    []string{externalDir},
		Compression: CompressionZstd,
	}); err != nil {
		t.Fatalf("Pack absolute path failed: %v", err)
	}

	// Remove original file and verify Unpack restores it to its absolute path.
	if err := os.Remove(extFile); err != nil {
		t.Fatal(err)
	}

	if _, err := Unpack(&buf, UnpackOptions{BaseDir: baseDir}); err != nil {
		t.Fatalf("Unpack absolute path failed: %v", err)
	}

	got, err := os.ReadFile(extFile)
	if err != nil || string(got) != "external cache payload" {
		t.Fatalf("expected restored external file, got %q err=%v", got, err)
	}
}

func TestUnpackRejectsPathTraversal(t *testing.T) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	payload := []byte("pwned")
	if err := tw.WriteHeader(&tar.Header{
		Name:     "rel/../../escape.txt",
		Mode:     0o644,
		Size:     int64(len(payload)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}

	_, err := Unpack(&buf, UnpackOptions{BaseDir: t.TempDir()})
	if err == nil {
		t.Fatal("expected Unpack to reject path traversal entry")
	}
}

func TestParseCompression(t *testing.T) {
	if c, err := ParseCompression(""); err != nil || c != CompressionZstd {
		t.Fatalf("expected default zstd, got %q err=%v", c, err)
	}
	if c, err := ParseCompression("gzip"); err != nil || c != CompressionGzip {
		t.Fatalf("expected gzip, got %q err=%v", c, err)
	}
	if _, err := ParseCompression("lz4"); err == nil {
		t.Fatal("expected error for unsupported compression")
	}
}
