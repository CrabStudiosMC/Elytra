package filesystem

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDenylistDirectoryRenamesCheckBothTrees(t *testing.T) {
	for _, test := range []struct {
		name    string
		pattern string
		denied  bool
	}{
		{name: "check source", pattern: "/source/marker.txt", denied: true},
		{name: "check destination", pattern: "/target/marker.txt", denied: true},
		{name: "check directory rules", pattern: "/target/", denied: true},
		{name: "move allowed directory", pattern: "/elsewhere", denied: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			fsys, root := searchFixture(t, test.pattern)
			searchWrite(t, root, "source/marker.txt", "fixture")

			err := fsys.Rename("source", "target")
			if test.denied {
				require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
				require.FileExists(t, filepath.Join(root, "source", "marker.txt"))
				require.NoDirExists(t, filepath.Join(root, "target"))
			} else {
				require.NoError(t, err)
				require.FileExists(t, filepath.Join(root, "target", "marker.txt"))
				require.NoDirExists(t, filepath.Join(root, "source"))
			}
		})
	}
}

func TestDenylistDeletePreservesEntriesAndUpdatesQuota(t *testing.T) {
	fsys, root := searchFixture(t, "/folder/keep.txt")
	searchWrite(t, root, "folder/keep.txt", "keep")
	searchWrite(t, root, "folder/drop.txt", "drop")
	fsys.unixFS.SetUsage(8)

	err := fsys.Delete("folder")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	require.FileExists(t, filepath.Join(root, "folder", "keep.txt"))
	require.NoFileExists(t, filepath.Join(root, "folder", "drop.txt"))
	require.EqualValues(t, 4, fsys.CachedUsage())
}

func TestDenylistEntriesAreHiddenBeforePagination(t *testing.T) {
	fsys, root := searchFixture(t, "/b.txt", "/private/")
	searchWrite(t, root, "a.txt", "first")
	searchWrite(t, root, "b.txt", "hidden")
	searchWrite(t, root, "c.txt", "second")
	searchWrite(t, root, "private/d.txt", "hidden")

	page, count, err := fsys.ListDirectoryPaged(context.Background(), "/", 1, 1)
	require.NoError(t, err)
	require.Equal(t, 2, count)
	require.Len(t, page, 1)
	require.Equal(t, "c.txt", page[0].Name())

	_, _, err = fsys.File("b.txt")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	_, err = fsys.TouchAllowed("b.txt", os.O_RDWR|os.O_TRUNC)
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	err = fsys.Chmod("b.txt", 0o644)
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	err = fsys.CreateDirectory("private", "/")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
}

func TestDenylistDirectoryCreationStaysWithinOpenParents(t *testing.T) {
	fsys, root := searchFixture(t, "/private/")
	fsys.isTest = true

	require.NoError(t, fsys.CreateDirectory("projects/world", "/"))
	require.DirExists(t, filepath.Join(root, "projects", "world"))

	require.NoError(t, os.Symlink("projects", filepath.Join(root, "linked")))
	require.Error(t, fsys.CreateDirectory("extra", "linked"))
	require.NoDirExists(t, filepath.Join(root, "projects", "extra"))

	err := fsys.CreateDirectory("world", "private")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	require.NoDirExists(t, filepath.Join(root, "private"))
}
