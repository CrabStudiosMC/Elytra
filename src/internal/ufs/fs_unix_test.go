// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: Copyright (c) 2024 Matthew Penner

//go:build unix

package ufs_test

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

func newTestUnixFS(t *testing.T, openat2 bool) *ufs.UnixFS {
	t.Helper()
	root := filepath.Join(t.TempDir(), "root")
	require.NoError(t, os.Mkdir(root, 0o755))
	fs, err := ufs.NewUnixFS(root, openat2)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fs.Close()) })
	return fs
}

func TestUnixFS(t *testing.T) {
	t.Parallel()
	fs := newTestUnixFS(t, true)
	root := fs.BasePath()

	require.NoError(t, fs.Mkdir("parent", 0o755))
	require.NoError(t, fs.Mkdir("parent/child", 0o755))
	require.NoError(t, fs.MkdirAll("parent/child/nested/dir", 0o755))
	require.NoError(t, fs.MkdirAll("/a/bunch/of/directories", 0o755))
	require.DirExists(t, filepath.Join(root, "a/bunch/of/directories"))

	f, err := fs.Create("parent/file")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.Chmod(filepath.Join(root, "parent/file"), 0o600))
	require.NoError(t, fs.Chmod("parent/file", 0o640))
	st, err := os.Stat(filepath.Join(root, "parent/file"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), st.Mode().Perm())

	entries, err := fs.ReadDir("parent")
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.NoError(t, fs.Rename("parent/file", "file"))
	require.FileExists(t, filepath.Join(root, "file"))
	require.NoError(t, fs.Rename("parent", "directory"))
	require.DirExists(t, filepath.Join(root, "directory/child/nested/dir"))

	_, err = fs.Stat("file")
	require.NoError(t, err)
	require.NoError(t, fs.Remove("file"))
	require.NoError(t, fs.RemoveAll("directory"))
	require.NoFileExists(t, filepath.Join(root, "file"))
	require.NoDirExists(t, filepath.Join(root, "directory"))
}

func TestUnixFSProtectsRoot(t *testing.T) {
	t.Parallel()
	fs := newTestUnixFS(t, true)
	require.NoError(t, fs.Mkdir("dir", 0o755))
	require.ErrorIs(t, fs.Remove(""), ufs.ErrBadPathResolution)
	require.ErrorIs(t, fs.RemoveAll(""), ufs.ErrBadPathResolution)
	require.ErrorIs(t, fs.RemoveAll("../root"), ufs.ErrBadPathResolution)
	require.ErrorIs(t, fs.Rename("", "other"), ufs.ErrBadPathResolution)
	require.ErrorIs(t, fs.Rename("dir", ""), ufs.ErrBadPathResolution)
}

func TestUnixFS_Touch(t *testing.T) {
	t.Parallel()
	fs := newTestUnixFS(t, true)
	require.NoError(t, fs.Mkdir("existing", 0o755))
	for _, path := range []string{"file", "existing/file", "missing/file", "nested/missing/file"} {
		f, err := fs.Touch(path, ufs.O_RDWR, 0o644)
		require.NoError(t, err, path)
		require.NoError(t, f.Close())
		require.FileExists(t, filepath.Join(fs.BasePath(), path))
	}
}

// Run each operation in its own sandbox with links to a sibling file and directory.
func withLinkedRoot(t *testing.T, test func(*testing.T, *ufs.UnixFS, string)) {
	t.Helper()
	for _, mode := range []struct {
		name    string
		openat2 bool
	}{{"openat2", true}, {"openat", false}} {
		t.Run(mode.name, func(t *testing.T) {
			fs := newTestUnixFS(t, mode.openat2)
			root := fs.BasePath()
			outside := t.TempDir()
			target := filepath.Join(outside, "file")
			require.NoError(t, os.Mkdir(filepath.Join(outside, "sub"), 0o755))
			require.NoError(t, os.WriteFile(target, nil, 0o600))
			require.NoError(t, os.Symlink(outside, filepath.Join(root, "link")))
			require.NoError(t, os.Symlink(target, filepath.Join(root, "filelink")))
			test(t, fs, outside)
		})
	}
}

func TestUnixFS_StatSymlinks(t *testing.T) {
	withLinkedRoot(t, func(t *testing.T, fs *ufs.UnixFS, _ string) {
		root := fs.BasePath()
		content := []byte(rand.Text())
		for _, name := range []string{"link", "filelink"} {
			_, err := fs.Stat(name)
			require.ErrorIs(t, err, ufs.ErrBadPathResolution, name)
		}

		require.NoError(t, os.MkdirAll(filepath.Join(root, "shared/plugins"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, "shared/data"), content, 0o644))
		require.NoError(t, os.Mkdir(filepath.Join(root, "server"), 0o755))
		require.NoError(t, os.Symlink("../shared/plugins", filepath.Join(root, "server/plugins")))
		require.NoError(t, os.Symlink("shared/data", filepath.Join(root, "rel-link")))
		dir, err := fs.Stat("server/plugins")
		require.NoError(t, err)
		require.True(t, dir.IsDir())
		file, err := fs.Stat("rel-link")
		require.NoError(t, err)
		require.Equal(t, int64(len(content)), file.Size())
	})
}

func TestUnixFS_CreateThroughOutsideLink(t *testing.T) {
	withLinkedRoot(t, func(t *testing.T, fs *ufs.UnixFS, outside string) {
		for _, dir := range []string{"link", "link/sub"} {
			_, err := fs.Create(dir + "/new")
			require.Error(t, err)
			require.Error(t, fs.Mkdir(dir+"/newdir", 0o755))
			require.Error(t, fs.MkdirAll(dir+"/newdir/child", 0o755))
		}
		_, err := fs.ReadDir("link/sub")
		require.Error(t, err)
		for _, dir := range []string{outside, filepath.Join(outside, "sub")} {
			require.NoFileExists(t, filepath.Join(dir, "new"))
			require.NoDirExists(t, filepath.Join(dir, "newdir"))
		}
	})
}

func TestUnixFS_OpenThroughOutsideLink(t *testing.T) {
	withLinkedRoot(t, func(t *testing.T, fs *ufs.UnixFS, outside string) {
		existing := filepath.Join(outside, "sub/existing")
		content := []byte(rand.Text())
		require.NoError(t, os.WriteFile(existing, content, 0o600))
		_, err := fs.Touch("link/sub/new", ufs.O_RDWR|ufs.O_TRUNC, 0o644)
		require.Error(t, err)
		require.NoFileExists(t, filepath.Join(outside, "sub/new"))
		_, err = fs.Open("link/sub/existing")
		require.Error(t, err)
		_, err = fs.Touch("link/sub/existing", ufs.O_RDWR|ufs.O_TRUNC, 0o644)
		require.Error(t, err)
		got, err := os.ReadFile(existing)
		require.NoError(t, err)
		require.Equal(t, content, got)
	})
}

// GHSA-rhq6-9rgh-v45c. A rejected chmod or a no-op must leave the host file's permissions intact.
func TestUnixFS_ChmodDoesNotFollowSymlinkOutsideRoot(t *testing.T) {
	withLinkedRoot(t, func(t *testing.T, fs *ufs.UnixFS, outside string) {
		target := filepath.Join(outside, "file")
		for _, modes := range []struct{ before, requested os.FileMode }{{0o600, 0o777}, {0o644, 0o600}} {
			require.NoError(t, os.Chmod(target, modes.before))
			_ = fs.Chmod("filelink", modes.requested)
			st, err := os.Stat(target)
			require.NoError(t, err)
			require.Equal(t, modes.before, st.Mode().Perm())
		}
	})
}

func TestUnixFS_RemoveThroughOutsideLink(t *testing.T) {
	withLinkedRoot(t, func(t *testing.T, fs *ufs.UnixFS, outside string) {
		existing := filepath.Join(outside, "sub/existing")
		require.NoError(t, os.WriteFile(existing, nil, 0o600))
		require.NoError(t, fs.Mkdir("parent", 0o755))
		require.NoError(t, fs.Symlink(outside, filepath.Join(fs.BasePath(), "parent/link")))
		require.Error(t, fs.Mkdir("parent/link/newdir", 0o755))
		require.Error(t, fs.RemoveAll("parent/link/file"))
		require.NoError(t, fs.RemoveAll("parent/link"))
		require.NoError(t, fs.Remove("parent"))
		require.NoError(t, fs.Remove("filelink"))
		_ = fs.RemoveAll("link/sub")
		require.DirExists(t, filepath.Join(outside, "sub"))
		require.NoError(t, fs.RemoveAll("link"))
		require.FileExists(t, filepath.Join(outside, "file"))
		require.FileExists(t, existing)
	})
}

func TestRejectedParentReleasesDescriptor(t *testing.T) {
	fs := newTestUnixFS(t, false)
	outside := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(outside, "sub"), 0o755))
	require.NoError(t, os.Symlink(outside, filepath.Join(fs.BasePath(), "link")))

	before, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	for range 100 {
		_, err := fs.Lstat("link/sub/file")
		require.ErrorIs(t, err, ufs.ErrBadPathResolution)
	}
	after, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	require.LessOrEqual(t, len(after)-len(before), 5)
}

func TestUnixFS_WalkDirat(t *testing.T) {
	t.Parallel()
	fs := newTestUnixFS(t, true)
	for _, base := range []string{"base0", "base1"} {
		require.NoError(t, fs.Mkdir(base, 0o755))
		require.NoError(t, fs.Mkdir(base+"/dir", 0o755))
		for _, file := range []string{"/file", "/dir/file"} {
			f, err := fs.Create(base + file)
			require.NoError(t, err)
			require.NoError(t, f.Close())
		}
	}

	type entry struct{ name, relative string }
	walk := func(path string) []entry {
		t.Helper()
		fd, name, closeFd, err := fs.SafePath(path)
		require.NoError(t, err)
		defer closeFd()
		var got []entry
		err = fs.WalkDirat(fd, name, func(_ int, name, relative string, _ ufs.DirEntry, err error) error {
			got = append(got, entry{name, relative})
			return err
		})
		require.NoError(t, err)
		return got
	}

	require.ElementsMatch(t, []entry{
		{".", "."},
		{"base0", "base0"}, {"dir", "base0/dir"}, {"file", "base0/dir/file"}, {"file", "base0/file"},
		{"base1", "base1"}, {"dir", "base1/dir"}, {"file", "base1/dir/file"}, {"file", "base1/file"},
	}, walk(""))
	require.ElementsMatch(t, []entry{
		{"base0", "."}, {"dir", "dir"}, {"file", "dir/file"}, {"file", "file"},
	}, walk("base0"))
}

func TestWalkDiratReportsDirectoriesRemovedDuringWalk(t *testing.T) {
	t.Parallel()
	fs := newTestUnixFS(t, true)
	for _, dir := range []string{"a", "b", "c"} {
		require.NoError(t, os.MkdirAll(filepath.Join(fs.BasePath(), dir, "child"), 0o755))
	}
	fd, name, closeFd, err := fs.SafePath("/")
	require.NoError(t, err)
	defer closeFd()

	var reported, visited []string
	err = fs.WalkDirat(fd, name, func(_ int, _, relative string, _ ufs.DirEntry, err error) error {
		if errors.Is(err, ufs.ErrNotExist) {
			reported = append(reported, relative)
			return nil
		}
		if err != nil {
			return err
		}
		visited = append(visited, relative)
		if relative == "b" {
			return os.RemoveAll(filepath.Join(fs.BasePath(), "b"))
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"b"}, reported)
	require.Contains(t, visited, "a/child")
	require.Contains(t, visited, "c/child")
}
