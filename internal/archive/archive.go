package archive

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/klauspost/compress/zstd"
)

// Compression identifies the compression algorithm applied to tar archives.
type Compression string

const (
	CompressionZstd Compression = "zstd"
	CompressionGzip Compression = "gzip"
	CompressionNone Compression = "none"
)

// ParseCompression validates and normalizes a compression algorithm string.
func ParseCompression(s string) (Compression, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "zstd":
		return CompressionZstd, nil
	case "gzip", "gz":
		return CompressionGzip, nil
	case "none", "raw":
		return CompressionNone, nil
	default:
		return "", fmt.Errorf("unsupported compression %q (expected zstd, gzip, or none)", s)
	}
}

// PackOptions configures archive creation.
type PackOptions struct {
	BaseDir     string
	Patterns    []string
	Compression Compression
}

// PackStats reports summary metrics for a completed Pack operation.
type PackStats struct {
	FilesArchived int
	BytesWritten  int64
}

// UnpackOptions configures archive extraction.
type UnpackOptions struct {
	BaseDir string
}

// UnpackStats reports summary metrics for a completed Unpack operation.
type UnpackStats struct {
	FilesExtracted int
	BytesExtracted int64
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// ResolvePatterns expands multiline/glob path patterns (including ~ and !exclusions)
// into a deterministic, deduplicated list of absolute filesystem paths to archive.
func ResolvePatterns(baseDir string, patterns []string) ([]string, error) {
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, fmt.Errorf("resolve base dir: %w", err)
	}

	homeDir, _ := os.UserHomeDir()
	included := make(map[string]struct{})
	var excludes []string

	for _, raw := range patterns {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		isExclude := false
		if strings.HasPrefix(line, "!") {
			isExclude = true
			line = strings.TrimSpace(line[1:])
			if line == "" {
				continue
			}
		}

		expanded := expandHome(line, homeDir)
		if !filepath.IsAbs(expanded) {
			expanded = filepath.Join(absBase, expanded)
		}
		expanded = filepath.Clean(expanded)

		if isExclude {
			excludes = append(excludes, filepath.ToSlash(expanded))
			continue
		}

		matches, err := globPaths(expanded)
		if err != nil {
			return nil, fmt.Errorf("expand pattern %q: %w", raw, err)
		}
		for _, m := range matches {
			included[filepath.Clean(m)] = struct{}{}
		}
	}

	// Collect all files/dirs/symlinks recursively from included roots, applying exclusions.
	allEntries := make(map[string]struct{})
	for root := range included {
		info, err := os.Lstat(root)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("stat %q: %w", root, err)
		}

		if !info.IsDir() {
			if !isExcluded(root, excludes) {
				allEntries[root] = struct{}{}
			}
			continue
		}

		err = filepath.WalkDir(root, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if isExcluded(p, excludes) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			allEntries[p] = struct{}{}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk %q: %w", root, err)
		}
	}

	result := make([]string, 0, len(allEntries))
	for p := range allEntries {
		result = append(result, p)
	}
	sort.Strings(result)
	return result, nil
}

func expandHome(p, homeDir string) string {
	if homeDir == "" {
		return p
	}
	if p == "~" {
		return homeDir
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, "~\\") {
		return filepath.Join(homeDir, p[2:])
	}
	return p
}

func globPaths(absPattern string) ([]string, error) {
	if !strings.ContainsAny(absPattern, "*?[") {
		if _, err := os.Lstat(absPattern); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil
			}
			return nil, err
		}
		return []string{absPattern}, nil
	}

	base, pat := doublestar.SplitPattern(filepath.ToSlash(absPattern))
	if base == "" {
		base = "/"
	}
	fsys := os.DirFS(filepath.FromSlash(base))
	matches, err := doublestar.Glob(fsys, pat)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		out = append(out, filepath.Join(filepath.FromSlash(base), filepath.FromSlash(m)))
	}
	return out, nil
}

func isExcluded(absPath string, excludes []string) bool {
	if len(excludes) == 0 {
		return false
	}
	slashed := filepath.ToSlash(absPath)
	for _, ex := range excludes {
		if matched, _ := doublestar.Match(ex, slashed); matched {
			return true
		}
		if strings.HasPrefix(slashed, ex+"/") {
			return true
		}
	}
	return false
}

// PartitionEntries splits resolved paths into up to shardCount size-balanced
// shards using Longest-Processing-Time (largest-file-first) bin packing.
// Explicit directory entries are placed into shard 0 so empty directories and
// directory modes are preserved without duplicating files across shards.
func PartitionEntries(paths []string, shardCount int) ([][]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	if shardCount <= 1 {
		out := make([]string, len(paths))
		copy(out, paths)
		return [][]string{out}, nil
	}

	type sizedEntry struct {
		path string
		size int64
	}

	var dirs []string
	var files []sizedEntry

	for _, p := range paths {
		info, err := os.Lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, fmt.Errorf("lstat %q: %w", p, err)
		}
		if info.IsDir() {
			dirs = append(dirs, p)
			continue
		}
		size := info.Size()
		if size < 0 {
			size = 0
		}
		files = append(files, sizedEntry{path: p, size: size})
	}

	if len(files) <= 1 {
		out := make([]string, 0, len(dirs)+len(files))
		out = append(out, dirs...)
		for _, f := range files {
			out = append(out, f.path)
		}
		if len(out) == 0 {
			return nil, nil
		}
		sort.Strings(out)
		return [][]string{out}, nil
	}

	k := shardCount
	if k > len(files) {
		k = len(files)
	}

	// Sort largest files first (tie-breaking by path for deterministic sharding).
	sort.Slice(files, func(i, j int) bool {
		if files[i].size != files[j].size {
			return files[i].size > files[j].size
		}
		return files[i].path < files[j].path
	})

	buckets := make([][]string, k)
	loads := make([]int64, k)

	for _, f := range files {
		best := 0
		for i := 1; i < k; i++ {
			if loads[i] < loads[best] {
				best = i
			}
		}
		buckets[best] = append(buckets[best], f.path)
		loads[best] += f.size
	}

	// Place explicit directory entries in shard 0 so empty dirs are preserved.
	if len(dirs) > 0 {
		buckets[0] = append(buckets[0], dirs...)
	}

	result := make([][]string, 0, k)
	for _, b := range buckets {
		if len(b) == 0 {
			continue
		}
		sort.Strings(b)
		result = append(result, b)
	}
	return result, nil
}

// Pack writes a tar archive (compressed according to opts.Compression) to w.
func Pack(w io.Writer, opts PackOptions) (PackStats, error) {
	baseDir := opts.BaseDir
	if baseDir == "" {
		var err error
		baseDir, err = os.Getwd()
		if err != nil {
			return PackStats{}, fmt.Errorf("get working directory: %w", err)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return PackStats{}, fmt.Errorf("resolve base dir: %w", err)
	}

	paths, err := ResolvePatterns(absBase, opts.Patterns)
	if err != nil {
		return PackStats{}, err
	}
	if len(paths) == 0 {
		return PackStats{}, errors.New("no files matched cache path patterns")
	}

	return PackPaths(w, absBase, paths, opts.Compression)
}

// PackPaths writes a tar archive containing the explicit resolved filesystem paths.
func PackPaths(w io.Writer, absBase string, paths []string, comp Compression) (PackStats, error) {
	if comp == "" {
		comp = CompressionZstd
	}
	if len(paths) == 0 {
		return PackStats{}, errors.New("no files provided to pack")
	}

	cw := &countingWriter{w: w}
	var compCloser io.Closer
	var tarDest io.Writer = cw

	switch comp {
	case CompressionZstd:
		enc, err := zstd.NewWriter(cw)
		if err != nil {
			return PackStats{}, fmt.Errorf("create zstd writer: %w", err)
		}
		tarDest = enc
		compCloser = enc
	case CompressionGzip:
		gz := gzip.NewWriter(cw)
		tarDest = gz
		compCloser = gz
	case CompressionNone:
		// raw tar
	default:
		return PackStats{}, fmt.Errorf("unsupported compression %q", comp)
	}

	tw := tar.NewWriter(tarDest)
	stats := PackStats{}

	for _, fullPath := range paths {
		info, err := os.Lstat(fullPath)
		if err != nil {
			return PackStats{}, fmt.Errorf("lstat %q: %w", fullPath, err)
		}

		var linkTarget string
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = os.Readlink(fullPath)
			if err != nil {
				return PackStats{}, fmt.Errorf("readlink %q: %w", fullPath, err)
			}
		}

		hdr, err := tar.FileInfoHeader(info, linkTarget)
		if err != nil {
			return PackStats{}, fmt.Errorf("tar header for %q: %w", fullPath, err)
		}

		hdr.Name = archiveEntryName(absBase, fullPath)
		if info.IsDir() && !strings.HasSuffix(hdr.Name, "/") {
			hdr.Name += "/"
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return PackStats{}, fmt.Errorf("write tar header %q: %w", hdr.Name, err)
		}

		if info.Mode().IsRegular() {
			if err := copyFileToTar(tw, fullPath); err != nil {
				return PackStats{}, err
			}
			stats.FilesArchived++
		}
	}

	if err := tw.Close(); err != nil {
		return PackStats{}, fmt.Errorf("close tar writer: %w", err)
	}
	if compCloser != nil {
		if err := compCloser.Close(); err != nil {
			return PackStats{}, fmt.Errorf("close compression writer: %w", err)
		}
	}

	stats.BytesWritten = cw.n
	return stats, nil
}

// EntryName encodes fullPath relative to absBase ("rel/...") or root ("abs/...").
func EntryName(absBase, fullPath string) string {
	return archiveEntryName(absBase, fullPath)
}

// ResolveExtractPath validates and resolves an encoded archive entry name into a destination path.
func ResolveExtractPath(absBase, entryName string) (string, error) {
	return resolveExtractPath(absBase, entryName)
}

// CompressReader wraps r with compression according to comp, returning the compressed bytes.
func CompressBytes(raw []byte, comp Compression) ([]byte, error) {
	switch comp {
	case CompressionNone, "":
		return raw, nil
	case CompressionZstd:
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			return nil, err
		}
		defer func() { _ = enc.Close() }()
		return enc.EncodeAll(raw, make([]byte, 0, len(raw))), nil
	case CompressionGzip:
		var out strings.Builder
		gz := gzip.NewWriter(&out)
		if _, err := gz.Write(raw); err != nil {
			_ = gz.Close()
			return nil, err
		}
		if err := gz.Close(); err != nil {
			return nil, err
		}
		return []byte(out.String()), nil
	default:
		return nil, fmt.Errorf("unsupported compression %q", comp)
	}
}

// DecompressReader wraps r in a zstd or gzip reader according to comp (or magic bytes if empty).
func DecompressReader(r io.Reader, comp Compression) (io.Reader, func() error, error) {
	switch comp {
	case CompressionNone:
		return r, func() error { return nil }, nil
	case CompressionZstd:
		dec, err := zstd.NewReader(r)
		if err != nil {
			return nil, nil, err
		}
		return dec, func() error { dec.Close(); return nil }, nil
	case CompressionGzip:
		gz, err := gzip.NewReader(r)
		if err != nil {
			return nil, nil, err
		}
		return gz, gz.Close, nil
	default:
		return nil, nil, fmt.Errorf("unsupported compression %q", comp)
	}
}

func archiveEntryName(absBase, fullPath string) string {
	rel, err := filepath.Rel(absBase, fullPath)
	if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		if rel == "." {
			return "rel/."
		}
		return "rel/" + filepath.ToSlash(rel)
	}
	slashed := strings.TrimPrefix(filepath.ToSlash(fullPath), "/")
	return "abs/" + slashed
}

func copyFileToTar(tw *tar.Writer, fullPath string) error {
	f, err := os.Open(fullPath)
	if err != nil {
		return fmt.Errorf("open %q: %w", fullPath, err)
	}
	defer func() { _ = f.Close() }()

	if _, err := io.Copy(tw, f); err != nil {
		return fmt.Errorf("copy %q to tar: %w", fullPath, err)
	}
	return nil
}

// Unpack auto-detects compression (zstd, gzip, or raw tar) and extracts the archive
// safely into opts.BaseDir (for rel/ entries) or root (for abs/ entries).
func Unpack(r io.Reader, opts UnpackOptions) (UnpackStats, error) {
	baseDir := opts.BaseDir
	if baseDir == "" {
		var err error
		baseDir, err = os.Getwd()
		if err != nil {
			return UnpackStats{}, fmt.Errorf("get working directory: %w", err)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return UnpackStats{}, fmt.Errorf("resolve base dir: %w", err)
	}

	br := bufio.NewReaderSize(r, 64*1024)
	magic, err := br.Peek(4)
	if err != nil && !errors.Is(err, io.EOF) {
		return UnpackStats{}, fmt.Errorf("peek archive header: %w", err)
	}

	var tarSrc io.Reader = br
	var closeReader func() error

	switch {
	case len(magic) >= 4 && magic[0] == 0x28 && magic[1] == 0xb5 && magic[2] == 0x2f && magic[3] == 0xfd:
		dec, err := zstd.NewReader(br)
		if err != nil {
			return UnpackStats{}, fmt.Errorf("create zstd reader: %w", err)
		}
		tarSrc = dec
		closeReader = func() error { dec.Close(); return nil }
	case len(magic) >= 2 && magic[0] == 0x1f && magic[1] == 0x8b:
		gz, err := gzip.NewReader(br)
		if err != nil {
			return UnpackStats{}, fmt.Errorf("create gzip reader: %w", err)
		}
		tarSrc = gz
		closeReader = gz.Close
	}
	if closeReader != nil {
		defer func() { _ = closeReader() }()
	}

	tr := tar.NewReader(tarSrc)
	stats := UnpackStats{}

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return stats, fmt.Errorf("read tar entry: %w", err)
		}

		destPath, err := resolveExtractPath(absBase, hdr.Name)
		if err != nil {
			return stats, err
		}

		switch hdr.Typeflag {
		case tar.TypeDir:
			mode := fs.FileMode(hdr.Mode).Perm()
			if mode == 0 {
				mode = 0o755
			}
			if err := os.MkdirAll(destPath, mode); err != nil {
				return stats, fmt.Errorf("mkdir %q: %w", destPath, err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
				return stats, fmt.Errorf("mkdir parent %q: %w", destPath, err)
			}
			// Remove existing file/symlink if present so we can replace atomically.
			_ = os.Remove(destPath)
			mode := fs.FileMode(hdr.Mode).Perm()
			if mode == 0 {
				mode = 0o644
			}
			out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return stats, fmt.Errorf("create %q: %w", destPath, err)
			}
			n, copyErr := io.Copy(out, tr)
			closeErr := out.Close()
			if copyErr != nil {
				return stats, fmt.Errorf("extract %q: %w", destPath, copyErr)
			}
			if closeErr != nil {
				return stats, fmt.Errorf("close %q: %w", destPath, closeErr)
			}
			// Preserve exact mtime while setting atime slightly earlier than mtime (and now)
			// so Linux relatime filesystems advance atime on the first read after restore.
			now := time.Now()
			mtime := hdr.ModTime
			if mtime.IsZero() {
				mtime = now.Add(-time.Second)
			}
			atimeRef := mtime
			if now.Before(atimeRef) {
				atimeRef = now
			}
			_ = os.Chtimes(destPath, atimeRef.Add(-2*time.Second), mtime)
			stats.FilesExtracted++
			stats.BytesExtracted += n
		case tar.TypeSymlink:
			if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
				return stats, fmt.Errorf("mkdir parent for symlink %q: %w", destPath, err)
			}
			_ = os.Remove(destPath)
			if err := os.Symlink(hdr.Linkname, destPath); err != nil {
				return stats, fmt.Errorf("symlink %q -> %q: %w", destPath, hdr.Linkname, err)
			}
			stats.FilesExtracted++
		}
	}

	return stats, nil
}

func resolveExtractPath(absBase, entryName string) (string, error) {
	cleaned := strings.TrimSuffix(entryName, "/")
	if cleaned == "" || cleaned == "." {
		return absBase, nil
	}

	// Reject any path segment that attempts directory traversal.
	for _, seg := range strings.Split(filepath.ToSlash(cleaned), "/") {
		if seg == ".." {
			return "", fmt.Errorf("unsafe archive entry path %q", entryName)
		}
	}

	if strings.HasPrefix(cleaned, "rel/") {
		relPart := strings.TrimPrefix(cleaned, "rel/")
		target := filepath.Join(absBase, filepath.FromSlash(relPart))
		relCheck, err := filepath.Rel(absBase, target)
		if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("archive entry %q escapes base directory", entryName)
		}
		return target, nil
	}

	if strings.HasPrefix(cleaned, "abs/") {
		absPart := strings.TrimPrefix(cleaned, "abs/")
		if absPart == "" {
			return "", fmt.Errorf("invalid empty absolute archive entry %q", entryName)
		}
		return filepath.Clean("/" + filepath.FromSlash(absPart)), nil
	}

	// Fallback for plain relative tar entries.
	if strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("unsafe raw absolute archive entry %q", entryName)
	}
	target := filepath.Join(absBase, filepath.FromSlash(cleaned))
	relCheck, err := filepath.Rel(absBase, target)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("archive entry %q escapes base directory", entryName)
	}
	return target, nil
}
