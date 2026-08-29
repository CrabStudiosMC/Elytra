package filesystem

import (
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// ValidateRestoreTree rejects entries that cannot be restored safely. WalkDir
// reports symlinks without traversing them, which keeps validation confined to
// the staged tree.
func ValidateRestoreTree(root string) error {
	root = filepath.Clean(root)
	st, err := os.Lstat(root)
	if err != nil {
		return err
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("restore root is not a real directory: %s", root)
	}

	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == root {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		mode := info.Mode()
		if mode.IsDir() || mode.IsRegular() || mode&os.ModeSymlink != 0 {
			return nil
		}
		return fmt.Errorf("unsafe special file in restore tree: %s (%s)", path, mode.Type())
	})
}

// MergeMissingTreeNoFollow overlays entries that exist only in sourceRoot into
// targetRoot. Existing snapshot entries always win. Symlinks are copied as
// symlinks and are never traversed; sockets, devices, and named pipes are
// rejected.
func MergeMissingTreeNoFollow(sourceRoot, targetRoot string) error {
	budget, err := NewRestoreBudget(targetRoot, 0)
	if err != nil {
		return err
	}
	return MergeMissingTreeNoFollowBudget(sourceRoot, targetRoot, budget)
}

// MergeMissingTreeNoFollowBudget is the quota-enforced form used by atomic
// restores. The budget must be the same one used for snapshot extraction.
func MergeMissingTreeNoFollowBudget(sourceRoot, targetRoot string, budget *RestoreBudget) error {
	sourceRoot = filepath.Clean(sourceRoot)
	targetRoot = filepath.Clean(targetRoot)
	if budget == nil {
		return fmt.Errorf("restore budget is required")
	}
	if sourceRoot == targetRoot {
		return fmt.Errorf("source and target restore roots must differ")
	}
	for _, root := range []string{sourceRoot, targetRoot} {
		st, err := os.Lstat(root)
		if err != nil {
			return err
		}
		if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("restore merge root is not a real directory: %s", root)
		}
	}
	merge := &restoreMerge{budget: budget, hardlinks: make(map[restoreFileIdentity]string)}
	return merge.directory(sourceRoot, targetRoot)
}

type restoreFileIdentity struct {
	device uint64
	inode  uint64
}

type restoreMerge struct {
	budget    *RestoreBudget
	hardlinks map[restoreFileIdentity]string
}

func (m *restoreMerge) directory(source, target string) error {
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	dir := os.NewFile(uintptr(fd), source)
	entries, readErr := dir.ReadDir(-1)
	closeErr := dir.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}

	for _, entry := range entries {
		if err := m.entry(filepath.Join(source, entry.Name()), filepath.Join(target, entry.Name())); err != nil {
			return err
		}
	}
	return nil
}

func (m *restoreMerge) entry(source, target string) error {
	sourceInfo, err := os.Lstat(source)
	if err != nil {
		return err
	}

	targetInfo, targetErr := os.Lstat(target)
	if targetErr == nil {
		if sourceInfo.IsDir() && targetInfo.IsDir() && targetInfo.Mode()&os.ModeSymlink == 0 {
			return m.directory(source, target)
		}
		return nil
	}
	if !os.IsNotExist(targetErr) {
		return targetErr
	}

	mode := sourceInfo.Mode()
	switch {
	case mode.IsDir():
		if err := m.budget.AdmitEntry(0); err != nil {
			return err
		}
		release, err := m.budget.ReserveSpace(0)
		if err != nil {
			return err
		}
		if err := os.Mkdir(target, mode.Perm()); err != nil {
			release()
			return err
		}
		release()
		if err := m.directory(source, target); err != nil {
			return err
		}
		if err := os.Chmod(target, mode.Perm()); err != nil {
			return err
		}
		return os.Chtimes(target, time.Now(), sourceInfo.ModTime())
	case mode.IsRegular():
		return m.regular(source, target, sourceInfo)
	case mode&os.ModeSymlink != 0:
		if err := m.budget.AdmitEntry(0); err != nil {
			return err
		}
		release, err := m.budget.ReserveSpace(0)
		if err != nil {
			return err
		}
		defer release()
		link, err := os.Readlink(source)
		if err != nil {
			return err
		}
		return os.Symlink(link, target)
	default:
		return fmt.Errorf("unsafe special file in live tree: %s (%s)", source, mode.Type())
	}
}

func (m *restoreMerge) regular(source, target string, sourceInfo os.FileInfo) error {
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	in := os.NewFile(uintptr(fd), source)
	defer in.Close()

	openedInfo, err := in.Stat()
	if err != nil {
		return err
	}
	if !openedInfo.Mode().IsRegular() {
		return fmt.Errorf("live entry changed while merging: %s", source)
	}
	stat, ok := openedInfo.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("live entry has unsupported file metadata: %s", source)
	}
	identity := restoreFileIdentity{device: uint64(stat.Dev), inode: stat.Ino}
	if stat.Nlink > 1 {
		if previous, exists := m.hardlinks[identity]; exists {
			if err := m.budget.AdmitEntry(0); err != nil {
				return err
			}
			release, err := m.budget.ReserveSpace(0)
			if err != nil {
				return err
			}
			defer release()
			return os.Link(previous, target)
		}
	}

	if err := m.budget.AdmitEntry(openedInfo.Size()); err != nil {
		return err
	}
	release, err := m.budget.ReserveSpace(openedInfo.Size())
	if err != nil {
		return err
	}
	defer release()

	fd, err = unix.Open(target, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(sourceInfo.Mode().Perm()))
	if err != nil {
		return err
	}
	out := os.NewFile(uintptr(fd), target)
	_, copyErr := io.CopyN(out, in, openedInfo.Size())
	chmodErr := out.Chmod(sourceInfo.Mode().Perm())
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	if chmodErr != nil {
		return chmodErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Chtimes(target, time.Now(), sourceInfo.ModTime()); err != nil {
		return err
	}
	if stat.Nlink > 1 {
		m.hardlinks[identity] = target
	}
	return nil
}
