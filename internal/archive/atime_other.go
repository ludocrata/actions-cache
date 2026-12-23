//go:build !linux && !darwin && !windows

package archive

import (
	"io/fs"
	"time"
)

func fileAccessTime(_ fs.FileInfo) (time.Time, bool) {
	return time.Time{}, false
}
