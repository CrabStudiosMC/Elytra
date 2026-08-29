//go:build linux

package filesystem

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// ReadDirectoryIdentity returns the device/inode pair without following a
// symlink at path.
func ReadDirectoryIdentity(path string) (DirectoryIdentity, error) {
	path = filepath.Clean(path)
	var stat unix.Stat_t
	if err := unix.Lstat(path, &stat); err != nil {
		return DirectoryIdentity{}, err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return DirectoryIdentity{}, fmt.Errorf("restore recovery path is not a real directory: %s", path)
	}
	return DirectoryIdentity{Device: uint64(stat.Dev), Inode: stat.Ino}, nil
}

// FsyncDirectory makes a completed exchange (or rollback exchange) durable
// against a host crash before the job checkpoint is updated.
func FsyncDirectory(path string) error {
	directory, err := os.Open(filepath.Clean(path))
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}
