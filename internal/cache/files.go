package cache

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/ludocrata/actions-cache/internal/archive"
	"github.com/ludocrata/actions-cache/internal/backend"
	"golang.org/x/sync/errgroup"
)

const inMemoryFileThreshold = 4 * 1024 * 1024 // 4 MiB; larger files stream via temp file

// FileDescriptor describes a single content-addressed file in a LayoutFiles manifest.
type FileDescriptor struct {
	Path       string    `json:"path"`
	Mode       uint32    `json:"mode"`
	ModTime    time.Time `json:"modTime"`
	Size       int64     `json:"size"`
	StoredSize int64     `json:"storedSize"`
	RawSHA256  string    `json:"rawSha256"`
	BlobKey    string    `json:"blobKey,omitempty"`
	BlobSHA256 string    `json:"blobSha256,omitempty"`
}

// SymlinkDescriptor describes a symlink in a LayoutFiles manifest.
type SymlinkDescriptor struct {
	Path   string `json:"path"`
	Target string `json:"target"`
}

// DirDescriptor describes a directory in a LayoutFiles manifest.
type DirDescriptor struct {
	Path string `json:"path"`
	Mode uint32 `json:"mode"`
}

type preparedBlob struct {
	blobKey    string
	blobSHA256 string
	rawSHA256  string
	rawSize    int64
	storedSize int64
	memBytes   []byte // populated when rawSize <= inMemoryFileThreshold
	tempPath   string // populated when rawSize > inMemoryFileThreshold
}

func (p *preparedBlob) cleanup() {
	if p.tempPath != "" {
		_ = os.Remove(p.tempPath)
	}
}

func prepareFileBlob(fullPath string, comp archive.Compression) (*preparedBlob, error) {
	info, err := os.Lstat(fullPath)
	if err != nil {
		return nil, err
	}
	if info.Size() == 0 {
		emptySum := sha256.Sum256(nil)
		return &preparedBlob{
			rawSHA256: hex.EncodeToString(emptySum[:]),
			rawSize:   0,
		}, nil
	}

	if info.Size() <= inMemoryFileThreshold {
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			return nil, fmt.Errorf("read %q: %w", fullPath, err)
		}
		rawSum := sha256.Sum256(raw)
		rawHex := hex.EncodeToString(rawSum[:])

		stored, err := archive.CompressBytes(raw, comp)
		if err != nil {
			return nil, fmt.Errorf("compress %q: %w", fullPath, err)
		}
		blobSum := sha256.Sum256(stored)
		blobHex := hex.EncodeToString(blobSum[:])
		storedSize := int64(len(stored))
		return &preparedBlob{
			blobKey:    backend.CASKey(string(comp), blobHex, storedSize),
			blobSHA256: blobHex,
			rawSHA256:  rawHex,
			rawSize:    int64(len(raw)),
			storedSize: storedSize,
			memBytes:   stored,
		}, nil
	}

	// Streaming path for files > 4 MiB so memory stays bounded under concurrency.
	src, err := os.Open(fullPath)
	if err != nil {
		return nil, fmt.Errorf("open %q: %w", fullPath, err)
	}
	defer func() { _ = src.Close() }()

	tmp, err := os.CreateTemp("", "actions-cache-cas-*.blob")
	if err != nil {
		return nil, fmt.Errorf("create temp blob: %w", err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	rawHash := sha256.New()
	blobHash := sha256.New()
	blobOut := io.MultiWriter(tmp, blobHash)

	compWriter := blobOut
	var compCloser io.Closer
	switch comp {
	case archive.CompressionZstd:
		enc, err := zstd.NewWriter(blobOut)
		if err != nil {
			_ = tmp.Close()
			return nil, err
		}
		compWriter = enc
		compCloser = enc
	case archive.CompressionGzip:
		gz := gzip.NewWriter(blobOut)
		compWriter = gz
		compCloser = gz
	case archive.CompressionNone, "":
		// raw
	default:
		_ = tmp.Close()
		return nil, fmt.Errorf("unsupported compression %q", comp)
	}

	rawSize, copyErr := io.Copy(compWriter, io.TeeReader(src, rawHash))
	if copyErr != nil {
		if compCloser != nil {
			_ = compCloser.Close()
		}
		_ = tmp.Close()
		return nil, fmt.Errorf("compress stream %q: %w", fullPath, copyErr)
	}
	if compCloser != nil {
		if err := compCloser.Close(); err != nil {
			_ = tmp.Close()
			return nil, fmt.Errorf("finish compress stream %q: %w", fullPath, err)
		}
	}
	tmpInfo, statErr := tmp.Stat()
	closeErr := tmp.Close()
	if statErr != nil {
		return nil, statErr
	}
	if closeErr != nil {
		return nil, closeErr
	}

	blobHex := hex.EncodeToString(blobHash.Sum(nil))
	rawHex := hex.EncodeToString(rawHash.Sum(nil))
	storedSize := tmpInfo.Size()
	cleanupTmp = false

	return &preparedBlob{
		blobKey:    backend.CASKey(string(comp), blobHex, storedSize),
		blobSHA256: blobHex,
		rawSHA256:  rawHex,
		rawSize:    rawSize,
		storedSize: storedSize,
		tempPath:   tmpPath,
	}, nil
}

func saveFilesLayout(
	ctx context.Context,
	store backend.Store,
	opts SaveOptions,
	absBase string,
	resolvedPaths []string,
	comp archive.Compression,
	concurrency int,
	filesPruned int,
	accessWarning string,
	start time.Time,
) (SaveResult, error) {
	var dirs []DirDescriptor
	var symlinks []SymlinkDescriptor
	type regItem struct {
		fullPath string
		entry    string
		mode     uint32
		modTime  time.Time
	}
	var regFiles []regItem

	for _, fullPath := range resolvedPaths {
		info, err := os.Lstat(fullPath)
		if err != nil {
			return SaveResult{}, fmt.Errorf("lstat %q: %w", fullPath, err)
		}
		entry := archive.EntryName(absBase, fullPath)
		switch {
		case info.IsDir():
			dirs = append(dirs, DirDescriptor{
				Path: entry,
				Mode: uint32(info.Mode().Perm()),
			})
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(fullPath)
			if err != nil {
				return SaveResult{}, fmt.Errorf("readlink %q: %w", fullPath, err)
			}
			symlinks = append(symlinks, SymlinkDescriptor{
				Path:   entry,
				Target: target,
			})
		case info.Mode().IsRegular():
			regFiles = append(regFiles, regItem{
				fullPath: fullPath,
				entry:    entry,
				mode:     uint32(info.Mode().Perm()),
				modTime:  info.ModTime().UTC(),
			})
		}
	}

	descriptors := make([]FileDescriptor, len(regFiles))
	var blobsMu sync.Mutex
	uniqueBlobs := make(map[string]*preparedBlob)
	defer func() {
		for _, b := range uniqueBlobs {
			b.cleanup()
		}
	}()

	// 1. Hash and compress files concurrently, deduplicating identical blobs.
	prepGroup, _ := errgroup.WithContext(ctx)
	prepGroup.SetLimit(concurrency)
	for i, item := range regFiles {
		idx := i
		rf := item
		prepGroup.Go(func() error {
			pb, err := prepareFileBlob(rf.fullPath, comp)
			if err != nil {
				return err
			}
			descriptors[idx] = FileDescriptor{
				Path:       rf.entry,
				Mode:       rf.mode,
				ModTime:    rf.modTime,
				Size:       pb.rawSize,
				StoredSize: pb.storedSize,
				RawSHA256:  pb.rawSHA256,
				BlobKey:    pb.blobKey,
				BlobSHA256: pb.blobSHA256,
			}
			if pb.blobKey != "" {
				blobsMu.Lock()
				if _, exists := uniqueBlobs[pb.blobKey]; exists {
					pb.cleanup()
				} else {
					uniqueBlobs[pb.blobKey] = pb
				}
				blobsMu.Unlock()
			}
			return nil
		})
	}
	if err := prepGroup.Wait(); err != nil {
		return SaveResult{}, err
	}

	// 2. Check which unique CAS blobs already exist (using BatchExister if supported).
	uniqueKeys := make([]string, 0, len(uniqueBlobs))
	for k := range uniqueBlobs {
		uniqueKeys = append(uniqueKeys, k)
	}

	existsMap := make(map[string]bool, len(uniqueKeys))
	if len(uniqueKeys) > 0 {
		if batcher, ok := store.(backend.BatchExister); ok {
			var err error
			existsMap, err = batcher.ExistsBatch(ctx, uniqueKeys)
			if err != nil {
				return SaveResult{}, fmt.Errorf("check existing CAS blobs: %w", err)
			}
		} else {
			var existMu sync.Mutex
			checkGroup, cCtx := errgroup.WithContext(ctx)
			checkGroup.SetLimit(concurrency)
			for _, k := range uniqueKeys {
				blobKey := k
				checkGroup.Go(func() error {
					ok, err := store.Exists(cCtx, blobKey)
					if err != nil {
						return fmt.Errorf("check CAS blob %q: %w", blobKey, err)
					}
					if ok {
						existMu.Lock()
						existsMap[blobKey] = true
						existMu.Unlock()
					}
					return nil
				})
			}
			if err := checkGroup.Wait(); err != nil {
				return SaveResult{}, err
			}
		}
	}

	// 3. Upload only missing unique blobs in parallel.
	var uploadedBytes atomic.Int64
	var deduplicatedCount atomic.Int64

	upGroup, uCtx := errgroup.WithContext(ctx)
	upGroup.SetLimit(concurrency)
	for k, pb := range uniqueBlobs {
		if existsMap[k] {
			deduplicatedCount.Add(1)
			continue
		}
		blobKey := k
		blob := pb
		upGroup.Go(func() error {
			if blob.tempPath != "" {
				f, err := os.Open(blob.tempPath)
				if err != nil {
					return err
				}
				err = store.Put(uCtx, blobKey, io.NopCloser(f), blob.storedSize)
				closeErr := f.Close()
				if err != nil {
					return fmt.Errorf("upload CAS blob %q: %w", blobKey, err)
				}
				if closeErr != nil {
					return closeErr
				}
			} else {
				if err := store.Put(uCtx, blobKey, bytes.NewReader(blob.memBytes), blob.storedSize); err != nil {
					return fmt.Errorf("upload CAS blob %q: %w", blobKey, err)
				}
			}
			uploadedBytes.Add(blob.storedSize)
			return nil
		})
	}
	if err := upGroup.Wait(); err != nil {
		return SaveResult{}, err
	}

	// Count total files whose content did not need upload (remote hit or intra-cache duplicate).
	dedupFiles := int(deduplicatedCount.Load())
	if len(regFiles) > len(uniqueBlobs) {
		dedupFiles += len(regFiles) - len(uniqueBlobs)
	}

	// 4. Atomically commit file manifest to primary cache key.
	manifest := Manifest{
		Format:      ManifestFormat,
		Version:     ManifestVersion,
		Layout:      LayoutFiles,
		Compression: string(comp),
		CreatedAt:   time.Now().UTC(),
		Files:       descriptors,
		Symlinks:    symlinks,
		Dirs:        dirs,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		return SaveResult{}, fmt.Errorf("marshal files manifest: %w", err)
	}
	if err := store.Put(ctx, opts.Key, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return SaveResult{}, fmt.Errorf("commit files manifest %q: %w", opts.Key, err)
	}

	return SaveResult{
		Backend:             store.Name(),
		Layout:              string(LayoutFiles),
		Saved:               true,
		Key:                 opts.Key,
		Shards:              len(uniqueBlobs),
		FilesArchived:       len(regFiles),
		FilesDeduplicated:   dedupFiles,
		FilesPruned:         filesPruned,
		AccessFilterWarning: accessWarning,
		BytesWritten:        uploadedBytes.Load(),
		DurationMs:          time.Since(start).Milliseconds(),
	}, nil
}

func restoreFilesLayout(
	ctx context.Context,
	store backend.Store,
	manifest Manifest,
	workingDir string,
	concurrency int,
) (int, int64, error) {
	baseDir := workingDir
	if baseDir == "" {
		var err error
		baseDir, err = os.Getwd()
		if err != nil {
			return 0, 0, fmt.Errorf("get working directory: %w", err)
		}
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return 0, 0, fmt.Errorf("resolve working directory: %w", err)
	}

	comp, err := archive.ParseCompression(manifest.Compression)
	if err != nil {
		return 0, 0, err
	}

	// 1. Ensure explicit directories exist.
	for _, d := range manifest.Dirs {
		dest, err := archive.ResolveExtractPath(absBase, d.Path)
		if err != nil {
			return 0, 0, err
		}
		mode := fs.FileMode(d.Mode).Perm()
		if mode == 0 {
			mode = 0o755
		}
		if err := os.MkdirAll(dest, mode); err != nil {
			return 0, 0, fmt.Errorf("mkdir %q: %w", dest, err)
		}
	}

	// 2. Group files by BlobKey so identical SHA-256 blobs are downloaded only once.
	var emptyFiles []FileDescriptor
	byBlob := make(map[string][]FileDescriptor)
	for _, f := range manifest.Files {
		if f.BlobKey == "" {
			emptyFiles = append(emptyFiles, f)
			continue
		}
		byBlob[f.BlobKey] = append(byBlob[f.BlobKey], f)
	}

	var totalFiles atomic.Int64
	var totalBytes atomic.Int64

	for _, ef := range emptyFiles {
		dest, err := archive.ResolveExtractPath(absBase, ef.Path)
		if err != nil {
			return 0, 0, err
		}
		if err := writeRestoredFile(dest, bytes.NewReader(nil), ef.Mode, ef.ModTime); err != nil {
			return 0, 0, err
		}
		totalFiles.Add(1)
	}

	// 3. Download, verify SHA-256, decompress, and write all unique file blobs concurrently.
	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	for bk, targets := range byBlob {
		blobKey := bk
		filesForBlob := targets
		g.Go(func() error {
			rc, err := store.Get(gCtx, blobKey)
			if err != nil {
				return fmt.Errorf("download CAS blob %q: %w", blobKey, err)
			}
			defer func() { _ = rc.Close() }()

			blobHasher := sha256.New()
			teeBlob := io.TeeReader(rc, blobHasher)

			decomp, closeDecomp, err := archive.DecompressReader(teeBlob, comp)
			if err != nil {
				return fmt.Errorf("decompress CAS blob %q: %w", blobKey, err)
			}
			defer func() { _ = closeDecomp() }()

			rawHasher := sha256.New()
			first := filesForBlob[0]
			firstDest, err := archive.ResolveExtractPath(absBase, first.Path)
			if err != nil {
				return err
			}
			if err := writeRestoredFile(firstDest, io.TeeReader(decomp, rawHasher), first.Mode, first.ModTime); err != nil {
				return err
			}
			// Drain any trailing bytes so blobHasher covers the entire downloaded stream.
			if _, err := io.Copy(io.Discard, teeBlob); err != nil {
				return fmt.Errorf("drain CAS blob %q: %w", blobKey, err)
			}

			if first.BlobSHA256 != "" {
				actualBlob := hex.EncodeToString(blobHasher.Sum(nil))
				if actualBlob != strings.ToLower(first.BlobSHA256) {
					return fmt.Errorf("CAS blob %q checksum mismatch: expected %s, got %s", blobKey, first.BlobSHA256, actualBlob)
				}
			}
			if first.RawSHA256 != "" {
				actualRaw := hex.EncodeToString(rawHasher.Sum(nil))
				if actualRaw != strings.ToLower(first.RawSHA256) {
					return fmt.Errorf("file %q content checksum mismatch: expected %s, got %s", first.Path, first.RawSHA256, actualRaw)
				}
			}

			totalFiles.Add(1)
			totalBytes.Add(first.Size)

			// Copy to any additional paths that shared the exact same content SHA-256.
			for _, dup := range filesForBlob[1:] {
				dupDest, err := archive.ResolveExtractPath(absBase, dup.Path)
				if err != nil {
					return err
				}
				srcFile, err := os.Open(firstDest)
				if err != nil {
					return err
				}
				wErr := writeRestoredFile(dupDest, srcFile, dup.Mode, dup.ModTime)
				_ = srcFile.Close()
				if wErr != nil {
					return wErr
				}
				totalFiles.Add(1)
				totalBytes.Add(dup.Size)
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		return 0, 0, err
	}

	// 4. Restore symlinks.
	for _, sl := range manifest.Symlinks {
		dest, err := archive.ResolveExtractPath(absBase, sl.Path)
		if err != nil {
			return 0, 0, err
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return 0, 0, fmt.Errorf("mkdir parent for symlink %q: %w", dest, err)
		}
		_ = os.Remove(dest)
		if err := os.Symlink(sl.Target, dest); err != nil {
			return 0, 0, fmt.Errorf("symlink %q -> %q: %w", dest, sl.Target, err)
		}
		totalFiles.Add(1)
	}

	return int(totalFiles.Load()), totalBytes.Load(), nil
}

func writeRestoredFile(destPath string, src io.Reader, mode uint32, modTime time.Time) error {
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return fmt.Errorf("mkdir parent %q: %w", destPath, err)
	}
	_ = os.Remove(destPath)
	perm := fs.FileMode(mode).Perm()
	if perm == 0 {
		perm = 0o644
	}
	out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return fmt.Errorf("create %q: %w", destPath, err)
	}
	_, copyErr := io.Copy(out, src)
	closeErr := out.Close()
	if copyErr != nil {
		return fmt.Errorf("write %q: %w", destPath, copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close %q: %w", destPath, closeErr)
	}

	// Apply exact mtime + relatime-primed atime (same as archive.Unpack).
	now := time.Now()
	mt := modTime
	if mt.IsZero() {
		mt = now.Add(-time.Second)
	}
	atimeRef := mt
	if now.Before(atimeRef) {
		atimeRef = now
	}
	_ = os.Chtimes(destPath, atimeRef.Add(-2*time.Second), mt)
	return nil
}
