package filesystem

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"emperror.dev/errors"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

func TestFilesystemPathErrors(t *testing.T) {
	type stackTracer interface{ StackTrace() errors.StackTrace }
	for _, cause := range []error{nil, io.EOF} {
		err := newFilesystemError(ErrCodeUnknownError, cause)
		require.Implements(t, (*stackTracer)(nil), err)
		require.IsType(t, &Error{}, errors.Unwrap(err))
		require.Equal(t, cause, errors.Unwrap(errors.Unwrap(err)))
	}
	err := NewBadPathResolution("foo", "bar")
	require.True(t, IsErrorCode(err, ErrCodePathResolution))
	require.False(t, IsErrorCode(err, ErrCodeIsDirectory))
	require.ErrorContains(t, err, "server path [foo] resolves to a location outside the server root: bar")
	require.ErrorContains(t, NewBadPathResolution("foo", ""), "<empty>")
}

func TestFilesystemRejectsTraversal(t *testing.T) {
	fs := testFilesystem(t)
	writeText(t, fs.Path(), "source.txt", "text content")
	writeText(t, fs.Path(), "../nested/ext.txt", "external content")
	for _, bad := range []string{"/", "../nested/ext.txt"} {
		require.ErrorIs(t, fs.Rename("source.txt", bad), ufs.ErrBadPathResolution)
		require.ErrorIs(t, fs.Rename(bad, "target.txt"), ufs.ErrBadPathResolution)
		require.ErrorIs(t, fs.Delete(bad), ufs.ErrBadPathResolution)
	}
	require.ErrorIs(t, fs.Write("/some/../foo/../../test.txt", strings.NewReader("testing"), 7, 0o644), ufs.ErrBadPathResolution)
	require.ErrorIs(t, fs.CreateDirectory("test", "e/../../something"), ufs.ErrBadPathResolution)
	for _, bad := range []string{"../nested/ext.txt", "nested/in/../../../nested/ext.txt"} {
		require.ErrorIs(t, fs.Copy(bad), ufs.ErrBadPathResolution)
	}
}

func TestFilesystemDoesNotFollowSymlinks(t *testing.T) {
	fs := testFilesystem(t)
	root, outside := fs.Path(), t.TempDir()
	writeText(t, outside, "source.txt", "external content")
	writeText(t, root, "source.txt", "internal content")
	for name, target := range map[string]string{
		"file":     filepath.Join(outside, "source.txt"),
		"dangling": filepath.Join(outside, "missing"),
		"chain":    filepath.Join(root, "dangling"),
		"external": outside,
		"internal": filepath.Join(root, "source.txt"),
	} {
		require.NoError(t, os.Symlink(target, filepath.Join(root, name)))
	}
	for _, name := range []string{"file", "dangling", "chain"} {
		require.ErrorIs(t, fs.Writefile(name, strings.NewReader("testing")), ufs.ErrBadPathResolution, name)
	}
	require.ErrorIs(t, fs.Writefile("external/foo.txt", strings.NewReader("testing")), ufs.ErrNotDirectory)
	require.ErrorIs(t, fs.CreateDirectory("my_dir", "external"), ufs.ErrNotDirectory)
	require.ErrorIs(t, fs.CreateDirectory("my/nested/dir", "external/foo/bar"), ufs.ErrNotDirectory)
	require.ErrorIs(t, fs.Rename("source.txt", "external/target.txt"), ufs.ErrNotDirectory)
	require.NoFileExists(t, filepath.Join(outside, "target.txt"))
	require.ErrorIs(t, fs.Copy("file"), ufs.ErrBadPathResolution)
	for _, name := range []string{"external/source.txt", "external/missing.txt"} {
		require.ErrorIs(t, fs.Delete(name), ufs.ErrBadPathResolution)
	}

	// Renames and deletions operate on the link itself.
	for _, name := range []string{"file", "external", "internal"} {
		require.NoError(t, fs.Rename(name, "moved"))
		_, err := os.Readlink(filepath.Join(root, "moved"))
		require.NoError(t, err)
		require.NoError(t, fs.Delete("moved"))
		_, err = os.Lstat(filepath.Join(root, "moved"))
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	require.Equal(t, "external content", readText(t, filepath.Join(outside, "source.txt")))
	require.Equal(t, "internal content", readText(t, filepath.Join(root, "source.txt")))
	require.NoFileExists(t, filepath.Join(outside, "missing"))
}

func TestIsIgnoredMatchesTheResolvedPath(t *testing.T) {
	fs := testFilesystem(t, "/server.jar", "config/")
	for _, p := range []string{
		"server.jar", "./server.jar", "/./server.jar", "//server.jar",
		"/sub/../server.jar", "../server.jar", "config/a.yml", "/x/../config/a.yml",
		"config/", "/x/../config/",
	} {
		require.True(t, IsErrorCode(fs.IsIgnored(p), ErrCodeDenylistFile), p)
	}
	for _, p := range []string{"sub/server.jar", "/server.jar.bak", "/configs/a.yml"} {
		require.NoError(t, fs.IsIgnored(p), p)
	}
}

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
			fsys := testFilesystem(t, test.pattern)
			root := fsys.Path()
			writeText(t, root, "source/marker.txt", "fixture")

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
	fsys := testFilesystem(t, "/folder/keep.txt")
	root := fsys.Path()
	writeText(t, root, "folder/keep.txt", "keep")
	writeText(t, root, "folder/drop.txt", "drop")
	fsys.unixFS.SetUsage(8)

	err := fsys.Delete("folder")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	require.FileExists(t, filepath.Join(root, "folder", "keep.txt"))
	require.NoFileExists(t, filepath.Join(root, "folder", "drop.txt"))
	require.EqualValues(t, 4, fsys.CachedUsage())
}

func TestDenylistEntriesAreHiddenBeforePagination(t *testing.T) {
	fsys := testFilesystem(t, "/b.txt", "/private/")
	root := fsys.Path()
	writeText(t, root, "a.txt", "first")
	writeText(t, root, "b.txt", "hidden")
	writeText(t, root, "c.txt", "second")
	writeText(t, root, "private/d.txt", "hidden")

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
	fsys := testFilesystem(t, "/private/")
	root := fsys.Path()

	require.NoError(t, fsys.CreateDirectory("projects/world", "/"))
	require.DirExists(t, filepath.Join(root, "projects", "world"))

	require.NoError(t, os.Symlink("projects", filepath.Join(root, "linked")))
	require.Error(t, fsys.CreateDirectory("extra", "linked"))
	require.NoDirExists(t, filepath.Join(root, "projects", "extra"))

	err := fsys.CreateDirectory("world", "private")
	require.True(t, IsErrorCode(err, ErrCodeDenylistFile), "%v", err)
	require.NoDirExists(t, filepath.Join(root, "private"))
}

func TestIgnorePatternLimits(t *testing.T) {
	require.NoError(t, ValidateIgnore("# comment\n\nlogs/\n*.log\n**/cache/**\n!important.log\nworld (copy)/\r\n"))
	require.NoError(t, ValidateIgnore(strings.Repeat("a", MaxIgnoreLength)))
	require.Error(t, ValidateIgnore(strings.Repeat("a", MaxIgnoreLength+1)))
	lines := strings.Repeat("file\n\n# comment\n", MaxIgnorePatterns)
	require.NoError(t, ValidateIgnore(lines))
	require.Error(t, ValidateIgnore(lines+"file"))
	require.NoError(t, ValidateIgnore(strings.Repeat("*a", MaxIgnorePatternWildcards)))
	require.NoError(t, ValidateIgnore(strings.Repeat("\\*a", MaxIgnorePatternWildcards+1)))
	_, err := compileIgnore(strings.Repeat("*a", MaxIgnorePatternWildcards+1))
	require.Error(t, err)
}

func TestIgnorePatternEscapes(t *testing.T) {
	escaped, wildcards := escapeIgnorePattern("\\#not-a-comment\\*[^a-z]*.log")
	require.Equal(t, "\\#not-a-comment\\*[^a-z]*.log", escaped)
	require.Equal(t, 1, wildcards)
	i, err := compileIgnore("world (copy)/\nc++/\n*.log\n!keep.log\n(a{100}){10}\n")
	require.NoError(t, err)
	for _, name := range []string{"world (copy)/level.dat", "c++/main.cpp", "logs/latest.log", "(a{100}){10}"} {
		require.True(t, i.MatchesPath(name), name)
	}
	for _, name := range []string{"world copy/level.dat", "logs/keep.log", strings.Repeat("a", 1000)} {
		require.False(t, i.MatchesPath(name), name)
	}
}

func TestIgnoreMatchBudget(t *testing.T) {
	b := &ignoreMatchBudget{base: 10 * time.Millisecond, perFile: time.Millisecond}
	require.NoError(t, b.track(9*time.Millisecond))
	require.ErrorContains(t, b.track(2*time.Millisecond), "11ms spent over 2 files")
	b = &ignoreMatchBudget{base: 10 * time.Millisecond, perFile: time.Millisecond}
	for range 100 {
		require.NoError(t, b.track(900*time.Microsecond))
	}
	require.Error(t, b.track(20*time.Millisecond))
}

func TestIgnorePatternCosts(t *testing.T) {
	cost := func(lines []string, path string) time.Duration {
		i, err := compileIgnore(strings.Join(lines, "\n"))
		require.NoError(t, err)
		start := time.Now()
		for range 20 {
			i.MatchesPath(path)
		}
		return time.Since(start) / 20
	}
	worst, ordinary := make([]string, MaxIgnorePatterns), make([]string, MaxIgnorePatterns)
	for n := range worst {
		id := strconv.Itoa(n)
		worst[n] = "*" + strings.Repeat("a*", MaxIgnorePatternWildcards-1) + id
		ordinary[n] = []string{"dir" + id + "/", "*.ext" + id, "plugins/*/cache" + id + "/"}[n%3]
	}
	const path = "aaaaaaaaaaaaaaaaaaaa/aaaaaaaaaaaaaaaaaaaa"
	budget := newIgnoreMatchBudget(len(worst)).perFile
	worstCost := cost(worst, path)
	require.Greater(t, worstCost, budget)
	// The race detector raises absolute costs even for ordinary patterns.
	if !raceEnabled {
		require.LessOrEqual(t, cost(ordinary, "plugins/Essentials/userdata/0123456789abcdef.yml"), budget)
	}
	typical := []string{"*.log", "logs/", "cache/", "*.tmp", "world/region/*.mca", "plugins/*/data/", "!plugins/keep/data/"}
	require.LessOrEqual(t, cost(typical, path)*50, worstCost)
}
