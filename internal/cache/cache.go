package cache

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/ludocrata/actions-cache/internal/archive"
	"github.com/ludocrata/actions-cache/internal/backend"
	"golang.org/x/sync/errgroup"
)

const (
	// DefaultShards is the default number of independent archives a cache is split into.
	DefaultShards = 8
	// DefaultConcurrency is the default number of simultaneous uploads/downloads + decompressions.
	DefaultConcurrency = 8

	// ManifestFormat identifies a sharded actions-cache manifest object.
	ManifestFormat  = "actions-cache-manifest"
	ManifestVersion = 1

	maxManifestBytes = 32 * 1024 * 1024 // 32 MiB safety bound for large individual-file manifests
)

// Layout selects how cached files are stored in the backend.
type Layout string

const (
	LayoutAuto    Layout = "auto"
	LayoutBlob    Layout = "blob"
	LayoutChunked Layout = "chunked"
	LayoutFiles   Layout = "files"
)

// ParseLayout validates and normalizes a storage layout string.
func ParseLayout(raw string) (Layout, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "auto":
		return LayoutAuto, nil
	case "blob":
		return LayoutBlob, nil
	case "chunked":
		return LayoutChunked, nil
	case "files":
		return LayoutFiles, nil
	default:
		return "", fmt.Errorf("unsupported layout %q (expected auto, blob, chunked, or files)", raw)
	}
}

// ResolveLayout resolves LayoutAuto to the optimal layout for storeName.
func ResolveLayout(layout Layout, storeName string) Layout {
	if layout == "" || layout == LayoutAuto {
		return Layout(backend.DefaultLayoutForBackend(storeName))
	}
	return layout
}

// ShardDescriptor records metadata for one independent archive shard.
type ShardDescriptor struct {
	Key    string `json:"key"`
	Files  int    `json:"files"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// Manifest is written atomically to the primary cache key only after all shards or CAS blobs succeed.
type Manifest struct {
	Format      string              `json:"format"`
	Version     int                 `json:"version"`
	Layout      Layout              `json:"layout,omitempty"`
	UploadID    string              `json:"uploadId,omitempty"`
	Compression string              `json:"compression"`
	CreatedAt   time.Time           `json:"createdAt"`
	Shards      []ShardDescriptor   `json:"shards,omitempty"`
	Files       []FileDescriptor    `json:"files,omitempty"`
	Symlinks    []SymlinkDescriptor `json:"symlinks,omitempty"`
	Dirs        []DirDescriptor     `json:"dirs,omitempty"`
}

// SaveOptions configures a cache Save operation.
type SaveOptions struct {
	Key           string
	Patterns      []string
	WorkingDir    string
	Layout        Layout
	Compression   archive.Compression
	Force         bool
	Shards        int
	Concurrency   int
	OnlyAccessed  bool
	AccessedSince time.Time
}

// SaveResult reports the outcome of a Save operation.
type SaveResult struct {
	Backend             string `json:"backend"`
	Layout              string `json:"layout,omitempty"`
	Saved               bool   `json:"saved"`
	SkippedReason       string `json:"skippedReason,omitempty"`
	Key                 string `json:"key"`
	Shards              int    `json:"shards"`
	FilesArchived       int    `json:"filesArchived"`
	FilesDeduplicated   int    `json:"filesDeduplicated,omitempty"`
	FilesPruned         int    `json:"filesPruned,omitempty"`
	AccessFilterWarning string `json:"accessFilterWarning,omitempty"`
	BytesWritten        int64  `json:"bytesWritten"`
	DurationMs          int64  `json:"durationMs"`
}

// RestoreOptions configures a cache Restore operation.
type RestoreOptions struct {
	PrimaryKey  string
	RestoreKeys []string
	WorkingDir  string
	LookupOnly  bool
	Concurrency int
}

// RestoreResult reports the outcome of a Restore operation.
type RestoreResult struct {
	Backend        string `json:"backend"`
	Layout         string `json:"layout,omitempty"`
	CacheHit       bool   `json:"cacheHit"`
	MatchedKey     string `json:"matchedKey"`
	PrimaryKey     string `json:"primaryKey"`
	LookupOnly     bool   `json:"lookupOnly"`
	Shards         int    `json:"shards"`
	FilesExtracted int    `json:"filesExtracted"`
	BytesExtracted int64  `json:"bytesExtracted"`
	RestoredAt     string `json:"restoredAt,omitempty"`
	DurationMs     int64  `json:"durationMs"`
}

// Save archives matched paths across up to opts.Shards balanced shards, uploads them
// concurrently, and atomically commits the manifest at opts.Key.
func Save(ctx context.Context, store backend.Store, opts SaveOptions) (SaveResult, error) {
	if strings.TrimSpace(opts.Key) == "" {
		return SaveResult{}, errors.New("save requires a non-empty key")
	}
	if len(opts.Patterns) == 0 {
		return SaveResult{}, errors.New("save requires at least one path pattern")
	}

	comp := opts.Compression
	if comp == "" {
		comp = archive.CompressionZstd
	}
	shards := opts.Shards
	if shards <= 0 {
		shards = DefaultShards
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}

	start := time.Now()
	if !opts.Force {
		exists, err := store.Exists(ctx, opts.Key)
		if err != nil {
			return SaveResult{}, fmt.Errorf("check existing key %q: %w", opts.Key, err)
		}
		if exists {
			return SaveResult{
				Backend:       store.Name(),
				Saved:         false,
				SkippedReason: "cache entry already exists",
				Key:           opts.Key,
				DurationMs:    time.Since(start).Milliseconds(),
			}, nil
		}
	}

	baseDir := opts.WorkingDir
	if baseDir == "" {
		var err error
		baseDir, err = os.Getwd()
		if err != nil {
			return SaveResult{}, fmt.Errorf("get working directory: %w", err)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return SaveResult{}, fmt.Errorf("resolve working directory: %w", err)
	}

	resolvedPaths, err := archive.ResolvePatterns(absBase, opts.Patterns)
	if err != nil {
		return SaveResult{}, fmt.Errorf("resolve cache paths: %w", err)
	}
	if len(resolvedPaths) == 0 {
		return SaveResult{}, errors.New("no files matched cache path patterns")
	}

	var filesPruned int
	var accessWarning string
	if opts.OnlyAccessed {
		if opts.AccessedSince.IsZero() {
			accessWarning = "only-accessed requested without accessed-since timestamp; saving all matched files"
		} else {
			probeDir := probeDirectoryFor(absBase, resolvedPaths)
			if !archive.SupportsAccessTime(probeDir) {
				accessWarning = fmt.Sprintf("filesystem at %s does not update file atime (likely mounted with noatime); saving all matched files", probeDir)
			} else {
				filtered, pruned, filterErr := archive.FilterAccessedSince(resolvedPaths, opts.AccessedSince)
				if filterErr != nil {
					return SaveResult{}, fmt.Errorf("filter accessed files: %w", filterErr)
				}
				filesPruned = pruned
				resolvedPaths = filtered
				if len(resolvedPaths) == 0 {
					return SaveResult{
						Backend:       store.Name(),
						Saved:         false,
						SkippedReason: "no files were accessed or modified since restore",
						Key:           opts.Key,
						FilesPruned:   filesPruned,
						DurationMs:    time.Since(start).Milliseconds(),
					}, nil
				}
			}
		}
	}

	effectiveLayout := ResolveLayout(opts.Layout, store.Name())

	if effectiveLayout == LayoutFiles {
		return saveFilesLayout(ctx, store, opts, absBase, resolvedPaths, comp, concurrency, filesPruned, accessWarning, start)
	}

	targetShards := shards
	if effectiveLayout == LayoutBlob {
		targetShards = 1
	}

	groups, err := archive.PartitionEntries(resolvedPaths, targetShards)
	if err != nil {
		return SaveResult{}, fmt.Errorf("partition cache paths: %w", err)
	}

	// Single blob directly at opts.Key when layout==blob, shards==1, or <=1 file.
	if len(groups) == 1 {
		stats, _, err := packAndUpload(ctx, store, opts.Key, absBase, groups[0], comp)
		if err != nil {
			return SaveResult{}, err
		}
		return SaveResult{
			Backend:             store.Name(),
			Layout:              string(LayoutBlob),
			Saved:               true,
			Key:                 opts.Key,
			Shards:              1,
			FilesArchived:       stats.FilesArchived,
			FilesPruned:         filesPruned,
			AccessFilterWarning: accessWarning,
			BytesWritten:        stats.BytesWritten,
			DurationMs:          time.Since(start).Milliseconds(),
		}, nil
	}

	uploadID := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	keySum := sha256.Sum256([]byte(opts.Key))
	keyHash := hex.EncodeToString(keySum[:8])

	descriptors := make([]ShardDescriptor, len(groups))
	var totalFiles atomic.Int64
	var totalBytes atomic.Int64

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	for i, group := range groups {
		idx := i
		shardPaths := group
		shardKey := fmt.Sprintf("%s%s/%s/%03d", backend.ShardKeyPrefix, keyHash, uploadID, idx)

		g.Go(func() error {
			stats, digestHex, err := packAndUpload(gCtx, store, shardKey, absBase, shardPaths, comp)
			if err != nil {
				return fmt.Errorf("shard %d (%s): %w", idx, shardKey, err)
			}
			descriptors[idx] = ShardDescriptor{
				Key:    shardKey,
				Files:  stats.FilesArchived,
				Bytes:  stats.BytesWritten,
				SHA256: digestHex,
			}
			totalFiles.Add(int64(stats.FilesArchived))
			totalBytes.Add(stats.BytesWritten)
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return SaveResult{}, err
	}

	manifest := Manifest{
		Format:      ManifestFormat,
		Version:     ManifestVersion,
		Layout:      LayoutChunked,
		UploadID:    uploadID,
		Compression: string(comp),
		CreatedAt:   time.Now().UTC(),
		Shards:      descriptors,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return SaveResult{}, fmt.Errorf("marshal cache manifest: %w", err)
	}

	if err := store.Put(ctx, opts.Key, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return SaveResult{}, fmt.Errorf("commit cache manifest %q: %w", opts.Key, err)
	}

	return SaveResult{
		Backend:             store.Name(),
		Layout:              string(LayoutChunked),
		Saved:               true,
		Key:                 opts.Key,
		Shards:              len(descriptors),
		FilesArchived:       int(totalFiles.Load()),
		FilesPruned:         filesPruned,
		AccessFilterWarning: accessWarning,
		BytesWritten:        totalBytes.Load(),
		DurationMs:          time.Since(start).Milliseconds(),
	}, nil
}

func probeDirectoryFor(absBase string, resolvedPaths []string) string {
	for _, p := range resolvedPaths {
		if info, err := os.Lstat(p); err == nil {
			if info.IsDir() {
				return p
			}
			return filepath.Dir(p)
		}
	}
	return absBase
}

func packAndUpload(
	ctx context.Context,
	store backend.Store,
	objectKey string,
	absBase string,
	paths []string,
	comp archive.Compression,
) (archive.PackStats, string, error) {
	tmp, err := os.CreateTemp("", "actions-cache-shard-*.tar")
	if err != nil {
		return archive.PackStats{}, "", fmt.Errorf("create temp archive: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	hasher := sha256.New()
	stats, err := archive.PackPaths(io.MultiWriter(tmp, hasher), absBase, paths, comp)
	if err != nil {
		_ = tmp.Close()
		return archive.PackStats{}, "", fmt.Errorf("pack archive: %w", err)
	}
	digestHex := hex.EncodeToString(hasher.Sum(nil))

	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		_ = tmp.Close()
		return archive.PackStats{}, "", fmt.Errorf("rewind temp archive: %w", err)
	}

	uploadErr := store.Put(ctx, objectKey, io.NopCloser(tmp), stats.BytesWritten)
	closeErr := tmp.Close()
	if uploadErr != nil {
		return archive.PackStats{}, "", fmt.Errorf("upload %q: %w", objectKey, uploadErr)
	}
	if closeErr != nil {
		return archive.PackStats{}, "", fmt.Errorf("close temp archive: %w", closeErr)
	}
	return stats, digestHex, nil
}

// Restore resolves primaryKey/restoreKeys and extracts either a single archive or a
// sharded cache manifest using parallel downloads, SHA-256 verification, and decompression.
func Restore(ctx context.Context, store backend.Store, opts RestoreOptions) (RestoreResult, error) {
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}

	start := time.Now()
	res, err := backend.Resolve(ctx, store, opts.PrimaryKey, opts.RestoreKeys)
	if errors.Is(err, backend.ErrNotFound) {
		return RestoreResult{
			Backend:    store.Name(),
			CacheHit:   false,
			PrimaryKey: opts.PrimaryKey,
			LookupOnly: opts.LookupOnly,
			RestoredAt: time.Now().UTC().Format(time.RFC3339Nano),
			DurationMs: time.Since(start).Milliseconds(),
		}, backend.ErrNotFound
	}
	if err != nil {
		return RestoreResult{}, err
	}

	out := RestoreResult{
		Backend:    store.Name(),
		CacheHit:   res.ExactMatch,
		MatchedKey: res.MatchedKey,
		PrimaryKey: opts.PrimaryKey,
		LookupOnly: opts.LookupOnly,
	}

	if opts.LookupOnly {
		out.RestoredAt = time.Now().UTC().Format(time.RFC3339Nano)
		out.DurationMs = time.Since(start).Milliseconds()
		return out, nil
	}

	rc, err := store.Get(ctx, res.MatchedKey)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("download cache key %q: %w", res.MatchedKey, err)
	}

	br := bufio.NewReaderSize(rc, 64*1024)
	first, peekErr := br.Peek(1)
	if peekErr != nil && !errors.Is(peekErr, io.EOF) {
		_ = rc.Close()
		return RestoreResult{}, fmt.Errorf("peek cache payload %q: %w", res.MatchedKey, peekErr)
	}

	// Detect sharded JSON manifest vs legacy/single-file archive (zstd, gzip, or raw tar).
	if len(first) == 1 && first[0] == '{' {
		raw, readErr := io.ReadAll(io.LimitReader(br, maxManifestBytes+1))
		closeErr := rc.Close()
		if readErr != nil {
			return RestoreResult{}, fmt.Errorf("read cache manifest %q: %w", res.MatchedKey, readErr)
		}
		if closeErr != nil {
			return RestoreResult{}, fmt.Errorf("close cache manifest stream %q: %w", res.MatchedKey, closeErr)
		}
		if len(raw) <= maxManifestBytes {
			var manifest Manifest
			if err := json.Unmarshal(raw, &manifest); err == nil &&
				manifest.Format == ManifestFormat &&
				manifest.Version == ManifestVersion {
				if manifest.Layout == LayoutFiles {
					files, extractedBytes, err := restoreFilesLayout(ctx, store, manifest, opts.WorkingDir, concurrency)
					if err != nil {
						return RestoreResult{}, err
					}
					out.Layout = string(LayoutFiles)
					out.Shards = len(manifest.Files)
					out.FilesExtracted = files
					out.BytesExtracted = extractedBytes
					out.RestoredAt = time.Now().UTC().Format(time.RFC3339Nano)
					out.DurationMs = time.Since(start).Milliseconds()
					return out, nil
				}
				if len(manifest.Shards) > 0 {
					files, extractedBytes, err := restoreShards(ctx, store, manifest, opts.WorkingDir, concurrency)
					if err != nil {
						return RestoreResult{}, err
					}
					out.Layout = string(LayoutChunked)
					out.Shards = len(manifest.Shards)
					out.FilesExtracted = files
					out.BytesExtracted = extractedBytes
					out.RestoredAt = time.Now().UTC().Format(time.RFC3339Nano)
					out.DurationMs = time.Since(start).Milliseconds()
					return out, nil
				}
			}
		}
		// Not our manifest JSON (unlikely edge case): fall through to single-archive unpack.
		stats, unpackErr := archive.Unpack(bytes.NewReader(raw), archive.UnpackOptions{BaseDir: opts.WorkingDir})
		if unpackErr != nil {
			return RestoreResult{}, fmt.Errorf("extract cache key %q: %w", res.MatchedKey, unpackErr)
		}
		out.Layout = string(LayoutBlob)
		out.Shards = 1
		out.FilesExtracted = stats.FilesExtracted
		out.BytesExtracted = stats.BytesExtracted
		out.RestoredAt = time.Now().UTC().Format(time.RFC3339Nano)
		out.DurationMs = time.Since(start).Milliseconds()
		return out, nil
	}

	stats, unpackErr := archive.Unpack(br, archive.UnpackOptions{BaseDir: opts.WorkingDir})
	closeErr := rc.Close()
	if unpackErr != nil {
		return RestoreResult{}, fmt.Errorf("extract cache key %q: %w", res.MatchedKey, unpackErr)
	}
	if closeErr != nil {
		return RestoreResult{}, fmt.Errorf("close cache stream %q: %w", res.MatchedKey, closeErr)
	}

	out.Layout = string(LayoutBlob)
	out.Shards = 1
	out.FilesExtracted = stats.FilesExtracted
	out.BytesExtracted = stats.BytesExtracted
	out.RestoredAt = time.Now().UTC().Format(time.RFC3339Nano)
	out.DurationMs = time.Since(start).Milliseconds()
	return out, nil
}

func restoreShards(
	ctx context.Context,
	store backend.Store,
	manifest Manifest,
	workingDir string,
	concurrency int,
) (int, int64, error) {
	var totalFiles atomic.Int64
	var totalBytes atomic.Int64

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	for i, s := range manifest.Shards {
		idx := i
		shard := s
		g.Go(func() error {
			rc, err := store.Get(gCtx, shard.Key)
			if err != nil {
				return fmt.Errorf("download shard %d (%s): %w", idx, shard.Key, err)
			}
			defer func() { _ = rc.Close() }()

			hasher := sha256.New()
			tee := io.TeeReader(rc, hasher)

			stats, err := archive.Unpack(tee, archive.UnpackOptions{BaseDir: workingDir})
			if err != nil {
				return fmt.Errorf("extract shard %d (%s): %w", idx, shard.Key, err)
			}

			// Drain any trailing compressed/tar padding bytes so SHA-256 covers the full object.
			if _, err := io.Copy(io.Discard, tee); err != nil {
				return fmt.Errorf("drain shard %d (%s): %w", idx, shard.Key, err)
			}

			if shard.SHA256 != "" {
				actual := hex.EncodeToString(hasher.Sum(nil))
				if actual != strings.ToLower(shard.SHA256) {
					return fmt.Errorf("shard %d (%s) checksum mismatch: expected %s, got %s", idx, shard.Key, shard.SHA256, actual)
				}
			}

			totalFiles.Add(int64(stats.FilesExtracted))
			totalBytes.Add(stats.BytesExtracted)
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return 0, 0, err
	}
	return int(totalFiles.Load()), totalBytes.Load(), nil
}
