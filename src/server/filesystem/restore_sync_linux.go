//go:build linux

package filesystem

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// SyncRestoreTree makes every regular file and directory in root durable.
// Entries are opened relative to no-follow directory descriptors and
// directories are synced post-order, after their children and metadata.
func SyncRestoreTree(root string) error {
	root = filepath.Clean(root)
	fd, err := unix.Open(root, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	return syncRestoreDirectory(os.NewFile(uintptr(fd), root))
}

func syncRestoreDirectory(directory *os.File) error {
	entries, readErr := directory.ReadDir(-1)
	if readErr != nil {
		_ = directory.Close()
		return readErr
	}
	for _, entry := range entries {
		name := entry.Name()
		var before unix.Stat_t
		if err := unix.Fstatat(int(directory.Fd()), name, &before, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			_ = directory.Close()
			return err
		}
		switch before.Mode & unix.S_IFMT {
		case unix.S_IFDIR:
			fd, err := unix.Openat(int(directory.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				_ = directory.Close()
				return err
			}
			child := os.NewFile(uintptr(fd), filepath.Join(directory.Name(), name))
			if err := verifyRestoreFD(child, before); err != nil {
				_ = child.Close()
				_ = directory.Close()
				return err
			}
			if err := syncRestoreDirectory(child); err != nil {
				_ = directory.Close()
				return err
			}
		case unix.S_IFREG:
			fd, err := unix.Openat(int(directory.Fd()), name, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				_ = directory.Close()
				return err
			}
			file := os.NewFile(uintptr(fd), filepath.Join(directory.Name(), name))
			if err := verifyRestoreFD(file, before); err != nil {
				_ = file.Close()
				_ = directory.Close()
				return err
			}
			if err := file.Sync(); err != nil {
				_ = file.Close()
				_ = directory.Close()
				return err
			}
			if err := file.Close(); err != nil {
				_ = directory.Close()
				return err
			}
		case unix.S_IFLNK:
			// Symlink contents live in the containing directory, which is synced
			// after all entries. Opening a symlink would violate confinement.
		default:
			_ = directory.Close()
			return fmt.Errorf("unsafe special file in restore tree: %s", filepath.Join(directory.Name(), name))
		}
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}

func verifyRestoreFD(file *os.File, expected unix.Stat_t) error {
	var actual unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &actual); err != nil {
		return err
	}
	if actual.Dev != expected.Dev || actual.Ino != expected.Ino || actual.Mode&unix.S_IFMT != expected.Mode&unix.S_IFMT {
		return fmt.Errorf("restore tree entry changed while syncing: %s", file.Name())
	}
	return nil
}
