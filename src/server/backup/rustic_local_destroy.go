package backup

import (
	"context"
	stderrors "errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/pyrohost/elytra/src/config"
	"golang.org/x/sys/unix"
)

// destroyLocalRepositoryAtConfiguredRoot removes exactly
// <node-configured-local-root>/<server UUID>. The Panel-provided repository
// path is treated only as an identity assertion; it cannot widen the deletion
// scope. Every configured-root component is opened descriptor-relative with
// O_NOFOLLOW, and repository contents are unlinked relative to those open
// descriptors, so symlinked parents/final targets and path-replacement races
// cannot redirect recursive deletion outside the node-owned root.
func destroyLocalRepositoryAtConfiguredRoot(ctx context.Context, serverUUID, repositoryPath string) (bool, error) {
	root, entry, err := localRepositoryDestroyTarget(serverUUID, repositoryPath)
	if err != nil {
		return false, err
	}

	rootFD, err := openAbsoluteDirectoryNoSymlinks(root)
	if stderrors.Is(err, unix.ENOENT) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("open configured local repository root without symlinks: %w", err)
	}
	defer unix.Close(rootFD)

	var target unix.Stat_t
	if err := unix.Fstatat(rootFD, entry, &target, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if stderrors.Is(err, unix.ENOENT) {
			return false, nil
		}
		return false, fmt.Errorf("inspect local repository target: %w", err)
	}
	switch target.Mode & unix.S_IFMT {
	case unix.S_IFLNK:
		return false, fmt.Errorf("refusing to destroy symlinked local repository target")
	case unix.S_IFDIR:
		// Continue below.
	default:
		return false, fmt.Errorf("local repository target is not a directory")
	}

	targetFD, err := unix.Openat(rootFD, entry, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return false, fmt.Errorf("open local repository target without following links: %w", err)
	}
	if err := removeDirectoryContentsAt(ctx, targetFD); err != nil {
		return false, fmt.Errorf("remove local repository contents: %w", err)
	}
	if err := unix.Unlinkat(rootFD, entry, unix.AT_REMOVEDIR); err != nil {
		return false, fmt.Errorf("remove local repository directory: %w", err)
	}
	if err := unix.Fsync(rootFD); err != nil {
		return false, fmt.Errorf("persist local repository removal: %w", err)
	}
	if err := unix.Fstatat(rootFD, entry, &target, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		return false, fmt.Errorf("local repository still exists after removal")
	} else if !stderrors.Is(err, unix.ENOENT) {
		return false, fmt.Errorf("verify local repository removal: %w", err)
	}
	return true, nil
}

func localRepositoryDestroyTarget(serverUUID, repositoryPath string) (string, string, error) {
	if serverUUID == "" || serverUUID == "." || serverUUID == ".." || strings.ContainsRune(serverUUID, filepath.Separator) || strings.IndexByte(serverUUID, 0) >= 0 {
		return "", "", fmt.Errorf("server UUID is not a safe repository path component")
	}
	configured := config.Get().System.Backups.Rustic.Local.RepositoryPath
	if strings.TrimSpace(configured) == "" {
		return "", "", fmt.Errorf("node local repository root is not configured")
	}
	root := filepath.Clean(configured)
	if !filepath.IsAbs(root) {
		return "", "", fmt.Errorf("node local repository root must be absolute")
	}
	expected := filepath.Join(root, serverUUID)
	if filepath.Clean(repositoryPath) != expected {
		return "", "", fmt.Errorf("local repository path is outside the configured server repository target")
	}
	return root, serverUUID, nil
}

// openAbsoluteDirectoryNoSymlinks walks from an already-open filesystem root,
// opening each component with O_NOFOLLOW. Unlike EvalSymlinks followed by an
// ordinary path operation, the returned descriptor remains anchored if a
// parent path is renamed or replaced after validation.
func openAbsoluteDirectoryNoSymlinks(directory string) (int, error) {
	directory = filepath.Clean(directory)
	if !filepath.IsAbs(directory) {
		return -1, unix.EINVAL
	}
	current, err := unix.Open(string(filepath.Separator), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return -1, err
	}
	if directory == string(filepath.Separator) {
		return current, nil
	}

	for _, component := range strings.Split(strings.TrimPrefix(directory, string(filepath.Separator)), string(filepath.Separator)) {
		if component == "" {
			continue
		}
		next, openErr := unix.Openat(current, component, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		_ = unix.Close(current)
		if openErr != nil {
			return -1, openErr
		}
		current = next
	}
	return current, nil
}

// removeDirectoryContentsAt owns and closes directoryFD. It never constructs
// a descendant path: directories are opened with O_NOFOLLOW and non-directories
// (including symlinks) are unlinked directly from their verified parent.
func removeDirectoryContentsAt(ctx context.Context, directoryFD int) error {
	directory := os.NewFile(uintptr(directoryFD), "local-rustic-repository")
	if directory == nil {
		_ = unix.Close(directoryFD)
		return unix.EBADF
	}
	defer directory.Close()

	entries, err := directory.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		name := entry.Name()
		var stat unix.Stat_t
		if err := unix.Fstatat(directoryFD, name, &stat, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if stderrors.Is(err, unix.ENOENT) {
				continue
			}
			return fmt.Errorf("inspect repository entry %q: %w", name, err)
		}

		if stat.Mode&unix.S_IFMT == unix.S_IFDIR {
			childFD, err := unix.Openat(directoryFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
			if err != nil {
				return fmt.Errorf("open repository directory %q without following links: %w", name, err)
			}
			if err := removeDirectoryContentsAt(ctx, childFD); err != nil {
				return err
			}
			if err := unix.Unlinkat(directoryFD, name, unix.AT_REMOVEDIR); err != nil {
				return fmt.Errorf("remove repository directory %q: %w", name, err)
			}
			continue
		}

		if err := unix.Unlinkat(directoryFD, name, 0); err != nil && !stderrors.Is(err, unix.ENOENT) {
			return fmt.Errorf("remove repository entry %q: %w", name, err)
		}
	}
	return nil
}
