package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"sort"
	"strings"
	"time"
)

// ErrNotFound is returned when a requested cache entry does not exist.
var ErrNotFound = errors.New("cache entry not found")

// ObjectInfo describes a stored cache entry.
type ObjectInfo struct {
	Key       string
	Size      int64
	UpdatedAt time.Time
}

// Store is the pluggable backend interface implemented by all cache storage variants.
type Store interface {
	Name() string
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	Exists(ctx context.Context, key string) (bool, error)
	ListPrefix(ctx context.Context, prefix string) ([]ObjectInfo, error)
	Close() error
}

// ResolveResult represents the outcome of resolving a cache key and fallback restore-keys.
type ResolveResult struct {
	MatchedKey string
	ExactMatch bool
}

// BatchExister is an optional interface backends can implement to check existence
// of many keys in a single round-trip (e.g., Bazel REAPI FindMissingBlobs).
type BatchExister interface {
	ExistsBatch(ctx context.Context, keys []string) (map[string]bool, error)
}

// ShardKeyPrefix marks internal shard objects that should be excluded from
// restore-keys prefix matching and remote prefix indexes.
const ShardKeyPrefix = "__shard__/"

// CASKeyPrefix marks content-addressed individual file blobs (__cas__/<comp>/<sha256>/<size>).
const CASKeyPrefix = "__cas__/"

// IsInternalKey reports whether key is an internal shard or CAS blob object.
func IsInternalKey(key string) bool {
	return strings.HasPrefix(key, ShardKeyPrefix) || strings.HasPrefix(key, CASKeyPrefix)
}

// CASKey constructs the storage key for an individual content-addressed file blob.
func CASKey(compression, sha256Hex string, storedSize int64) string {
	return fmt.Sprintf("%s%s/%s/%d", CASKeyPrefix, compression, sha256Hex, storedSize)
}

// ParseCASKey parses a key produced by CASKey.
func ParseCASKey(key string) (compression, sha256Hex string, storedSize int64, ok bool) {
	if !strings.HasPrefix(key, CASKeyPrefix) {
		return "", "", 0, false
	}
	parts := strings.Split(strings.TrimPrefix(key, CASKeyPrefix), "/")
	if len(parts) != 3 || parts[1] == "" {
		return "", "", 0, false
	}
	var sz int64
	if _, err := fmt.Sscanf(parts[2], "%d", &sz); err != nil || sz < 0 {
		return "", "", 0, false
	}
	return parts[0], parts[1], sz, true
}

// DefaultLayoutForBackend returns the optimal storage layout ("blob", "chunked", or "files")
// for the given backend store name.
func DefaultLayoutForBackend(storeName string) string {
	switch {
	case strings.HasPrefix(storeName, "gcs"), storeName == "s3":
		return "chunked"
	case storeName == "remote:bazel-http", storeName == "remote:bazel-grpc", storeName == "local":
		return "files"
	case storeName == "remote:http", storeName == "remote:webdav":
		return "blob"
	default:
		return "chunked"
	}
}

// Resolve checks for an exact match on primaryKey first, then evaluates restoreKeys in
// priority order (first matching prefix wins, selecting the most recently updated entry).
func Resolve(ctx context.Context, store Store, primaryKey string, restoreKeys []string) (ResolveResult, error) {
	primaryKey = strings.TrimSpace(primaryKey)
	if primaryKey == "" {
		return ResolveResult{}, errors.New("primary key must not be empty")
	}

	ok, err := store.Exists(ctx, primaryKey)
	if err != nil {
		return ResolveResult{}, fmt.Errorf("check primary key %q: %w", primaryKey, err)
	}
	if ok {
		return ResolveResult{MatchedKey: primaryKey, ExactMatch: true}, nil
	}

	for _, rawPrefix := range restoreKeys {
		prefix := strings.TrimSpace(rawPrefix)
		if prefix == "" {
			continue
		}

		entries, err := store.ListPrefix(ctx, prefix)
		if err != nil {
			return ResolveResult{}, fmt.Errorf("list prefix %q: %w", prefix, err)
		}

		var candidates []ObjectInfo
		for _, entry := range entries {
			if IsInternalKey(entry.Key) {
				continue
			}
			if strings.HasPrefix(entry.Key, prefix) {
				candidates = append(candidates, entry)
			}
		}
		if len(candidates) == 0 {
			continue
		}

		sort.Slice(candidates, func(i, j int) bool {
			if !candidates[i].UpdatedAt.Equal(candidates[j].UpdatedAt) {
				return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
			}
			return candidates[i].Key > candidates[j].Key
		})

		return ResolveResult{MatchedKey: candidates[0].Key, ExactMatch: false}, nil
	}

	return ResolveResult{}, ErrNotFound
}

// CacheFileSuffix is appended to encoded cache object names to distinguish cache
// archives from auxiliary metadata/index files.
const CacheFileSuffix = ".cache"

// EncodeKey encodes an arbitrary logical cache key into a portable single-segment
// object name while preserving prefix ordering (so EncodeKey(a) is a prefix of
// EncodeKey(a + b)).
func EncodeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for i := 0; i < len(key); i++ {
		c := key[i]
		if (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// DecodeKey reverses EncodeKey.
func DecodeKey(encoded string) (string, error) {
	return url.PathUnescape(encoded)
}

// ObjectName returns the full storage object path for a logical key under an optional prefix.
func ObjectName(prefix, key string) string {
	cleanPrefix := CleanPrefix(prefix)
	encoded := EncodeKey(key) + CacheFileSuffix
	if cleanPrefix == "" {
		return encoded
	}
	return cleanPrefix + "/" + encoded
}

// KeyFromObjectName extracts the logical key from an object name produced by ObjectName.
func KeyFromObjectName(prefix, objectName string) (string, bool) {
	cleanPrefix := CleanPrefix(prefix)
	rel := strings.TrimPrefix(objectName, "/")
	if cleanPrefix != "" {
		want := cleanPrefix + "/"
		if !strings.HasPrefix(rel, want) {
			return "", false
		}
		rel = strings.TrimPrefix(rel, want)
	}
	if !strings.HasSuffix(rel, CacheFileSuffix) || strings.Contains(rel, "/") {
		return "", false
	}
	encoded := strings.TrimSuffix(rel, CacheFileSuffix)
	key, err := DecodeKey(encoded)
	if err != nil {
		return "", false
	}
	return key, true
}

// CleanPrefix normalizes a bucket/directory prefix without leading or trailing slashes.
func CleanPrefix(prefix string) string {
	return strings.Trim(strings.TrimSpace(prefix), "/")
}
