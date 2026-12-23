package archive

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"
)

// SupportsAccessTime probes whether the filesystem containing dir updates file atime
// upon reading a file whose atime is older than its mtime (compatible with Linux
// relatime, strictatime, macOS APFS, and Windows NTFS, while detecting noatime mounts).
func SupportsAccessTime(dir string) bool {
	if dir == "" {
		dir = "."
	}
	tmp, err := os.CreateTemp(dir, ".actions-cache-atime-probe-*")
	if err != nil {
		return false
	}
	probePath := tmp.Name()
	defer func() { _ = os.Remove(probePath) }()

	if _, err := tmp.WriteString("probe"); err != nil {
		_ = tmp.Close()
		return false
	}
	if err := tmp.Close(); err != nil {
		return false
	}

	pastAtime := time.Now().Add(-2 * time.Hour)
	pastMtime := pastAtime.Add(time.Minute)
	if err := os.Chtimes(probePath, pastAtime, pastMtime); err != nil {
		return false
	}

	f, err := os.Open(probePath)
	if err != nil {
		return false
	}
	var buf [5]byte
	_, _ = f.Read(buf[:])
	_ = f.Close()

	info, err := os.Stat(probePath)
	if err != nil {
		return false
	}
	atime, ok := fileAccessTime(info)
	if !ok {
		return false
	}
	return atime.After(pastAtime.Add(time.Hour))
}

// FilterAccessedSince filters resolved paths to keep only regular files that were
// accessed or modified at/after since, symlinks pointing to kept files (or recently
// updated), and directories containing kept entries (or modified at/after since).
func FilterAccessedSince(paths []string, since time.Time) (kept []string, prunedFiles int, err error) {
	if len(paths) == 0 || since.IsZero() {
		return paths, 0, nil
	}

	keptFiles := make(map[string]struct{})
	var symlinks []string
	var dirs []string

	for _, p := range paths {
		info, statErr := os.Lstat(p)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return nil, 0, fmt.Errorf("lstat %q: %w", p, statErr)
		}

		if info.IsDir() {
			dirs = append(dirs, p)
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			symlinks = append(symlinks, p)
			continue
		}

		mtime := info.ModTime()
		atime, hasAtime := fileAccessTime(info)
		if !mtime.Before(since) || (hasAtime && !atime.Before(since)) {
			keptFiles[p] = struct{}{}
		} else {
			prunedFiles++
		}
	}

	// Keep symlinks that were recently updated or resolve to a kept file.
	for _, sl := range symlinks {
		info, statErr := os.Lstat(sl)
		if statErr != nil {
			continue
		}
		atime, hasAtime := fileAccessTime(info)
		if !info.ModTime().Before(since) || (hasAtime && !atime.Before(since)) {
			keptFiles[sl] = struct{}{}
			continue
		}
		target, linkErr := os.Readlink(sl)
		if linkErr == nil {
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(sl), target)
			}
			if _, ok := keptFiles[filepath.Clean(target)]; ok {
				keptFiles[sl] = struct{}{}
				continue
			}
		}
		prunedFiles++
	}

	// Collect all ancestor directories of kept files/symlinks so directory structure is preserved.
	neededDirs := make(map[string]struct{})
	for f := range keptFiles {
		d := filepath.Dir(f)
		for {
			if _, seen := neededDirs[d]; seen {
				break
			}
			neededDirs[d] = struct{}{}
			parent := filepath.Dir(d)
			if parent == d {
				break
			}
			d = parent
		}
	}

	out := make([]string, 0, len(keptFiles)+len(dirs))
	for f := range keptFiles {
		out = append(out, f)
	}
	for _, d := range dirs {
		if _, needed := neededDirs[d]; needed {
			out = append(out, d)
			continue
		}
		if info, statErr := os.Lstat(d); statErr == nil && !info.ModTime().Before(since) {
			out = append(out, d)
		}
	}

	sort.Strings(out)
	return out, prunedFiles, nil
}
