package local

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ludocrata/actions-cache/internal/backend"
)

// Config configures the local / mounted filesystem cache backend (NFS, PVC, host volume).
type Config struct {
	Directory string
	Prefix    string
	MaxAge    time.Duration
}

// Store implements backend.Store over a local or mounted directory.
type Store struct {
	dir    string
	prefix string
	maxAge time.Duration
}

// New creates a new local filesystem cache Store.
func New(cfg Config) (*Store, error) {
	if strings.TrimSpace(cfg.Directory) == "" {
		return nil, errors.New("local backend requires a non-empty directory")
	}
	absDir, err := filepath.Abs(cfg.Directory)
	if err != nil {
		return nil, fmt.Errorf("resolve local cache directory: %w", err)
	}
	prefix := backend.CleanPrefix(cfg.Prefix)
	fullDir := absDir
	if prefix != "" {
		fullDir = filepath.Join(absDir, filepath.FromSlash(prefix))
	}
	if err := os.MkdirAll(fullDir, 0o755); err != nil {
		return nil, fmt.Errorf("create local cache directory %q: %w", fullDir, err)
	}
	return &Store{
		dir:    fullDir,
		prefix: prefix,
		maxAge: cfg.MaxAge,
	}, nil
}

func (s *Store) Name() string { return "local" }

func (s *Store) filePath(key string) string {
	return filepath.Join(s.dir, backend.EncodeKey(key)+backend.CacheFileSuffix)
}

func (s *Store) isExpired(modTime time.Time) bool {
	return s.maxAge > 0 && time.Since(modTime) > s.maxAge
}

func (s *Store) Exists(_ context.Context, key string) (bool, error) {
	info, err := os.Stat(s.filePath(key))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if info.IsDir() || s.isExpired(info.ModTime()) {
		return false, nil
	}
	return true, nil
}

func (s *Store) Get(_ context.Context, key string) (io.ReadCloser, error) {
	p := s.filePath(key)
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, backend.ErrNotFound
		}
		return nil, err
	}
	if s.isExpired(info.ModTime()) {
		return nil, backend.ErrNotFound
	}
	f, err := os.Open(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, backend.ErrNotFound
		}
		return nil, err
	}
	return f, nil
}

func (s *Store) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return fmt.Errorf("ensure local cache dir: %w", err)
	}

	tmp, err := os.CreateTemp(s.dir, ".actions-cache-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := io.Copy(tmp, r); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write cache file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync cache file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close cache file: %w", err)
	}

	dest := s.filePath(key)
	if err := os.Rename(tmpPath, dest); err != nil {
		return fmt.Errorf("atomic rename cache file: %w", err)
	}
	cleanup = false
	return nil
}

func (s *Store) ListPrefix(_ context.Context, prefix string) ([]backend.ObjectInfo, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}

	encodedPrefix := backend.EncodeKey(prefix)
	var results []backend.ObjectInfo
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, backend.CacheFileSuffix) || !strings.HasPrefix(name, encodedPrefix) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if s.isExpired(info.ModTime()) {
			continue
		}
		key, err := backend.DecodeKey(strings.TrimSuffix(name, backend.CacheFileSuffix))
		if err != nil {
			continue
		}
		results = append(results, backend.ObjectInfo{
			Key:       key,
			Size:      info.Size(),
			UpdatedAt: info.ModTime(),
		})
	}
	return results, nil
}

func (s *Store) Close() error { return nil }
