//go:build linux

package backup

import (
	"io/fs"
	"os"
	"syscall"
)

func downloadPathOwnedByProcess(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == uint32(os.Geteuid())
}
