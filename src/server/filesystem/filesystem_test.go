package filesystem

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

func testFilesystem(t testing.TB, denylist ...string) *Filesystem {
	t.Helper()
	config.Set(&config.Configuration{
		AuthenticationToken: "file-search-test",
		System:              config.SystemConfiguration{DiskCheckInterval: 150},
	})
	root := filepath.Join(t.TempDir(), "server")
	fs, err := New(root, 0, denylist)
	require.NoError(t, err)
	fs.isTest = true
	t.Cleanup(func() { require.NoError(t, fs.UnixFS().Close()) })
	return fs
}

func writeText(t testing.TB, root, name, content string) {
	t.Helper()
	full := filepath.Join(root, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
}

func readText(t testing.TB, filename string) string {
	t.Helper()
	data, err := os.ReadFile(filename)
	require.NoError(t, err)
	return string(data)
}

func TestFilesystemWriteAndRead(t *testing.T) {
	fs := testFilesystem(t)
	_, _, err := fs.File("foo/bar.txt")
	require.Error(t, err)
	for _, name := range []string{"/some/nested/test.txt", "some/../foo/bar/test.txt"} {
		require.NoError(t, fs.Write(name, strings.NewReader("original data"), 13, 0o644))
		require.NoError(t, fs.Write(name, strings.NewReader("new data"), 8, 0o644))
		f, st, err := fs.File(filepath.Clean(name))
		require.NoError(t, err)
		require.Equal(t, "test.txt", st.Name())
		body, err := io.ReadAll(f)
		require.NoError(t, f.Close())
		require.NoError(t, err)
		require.Equal(t, "new data", string(body))
	}
	require.EqualValues(t, 16, fs.CachedUsage())
	require.NoError(t, fs.TruncateRootDirectory())
	require.Zero(t, fs.CachedUsage())
}

func TestFilesystemWriteModes(t *testing.T) {
	fs := testFilesystem(t)
	write := func(name, body, mode string) error {
		return fs.WriteWithMode(name, strings.NewReader(body), int64(len(body)), 0o644, mode)
	}
	const name = "nested/config.txt"
	target := filepath.Join(fs.Path(), name)
	require.NoError(t, write(name, "original", "create"))

	// Existence errors take precedence even when the quota would prevent a write.
	for _, limit := range []int64{-1, 1, 0} {
		fs.SetDiskLimit(limit)
		for _, alias := range []string{name, "/" + name, "nested/../nested/config.txt"} {
			require.ErrorIs(t, write(alias, "replacement", "create"), os.ErrExist, alias)
		}
		for _, missing := range []string{"missing.txt", "absent/child.txt"} {
			require.ErrorIs(t, write(missing, "new", "update"), os.ErrNotExist, missing)
			require.NoFileExists(t, filepath.Join(fs.Path(), missing))
		}
		require.NoDirExists(t, filepath.Join(fs.Path(), "absent"))
		require.Equal(t, "original", readText(t, target))
	}

	require.NoError(t, write(name, "updated", "update"))
	require.NoError(t, os.Symlink(name, filepath.Join(fs.Path(), "alias.txt")))
	for _, mode := range []string{"create", "update"} {
		require.Error(t, write("alias.txt", "overwrite", mode))
	}
	require.Equal(t, "updated", readText(t, target))
	require.Error(t, write("invalid.txt", "bad", "invalid"))
	require.NoFileExists(t, filepath.Join(fs.Path(), "invalid.txt"))
}

func TestFilesystemConcurrentCreateHasOneWinner(t *testing.T) {
	fs := testFilesystem(t)
	const writers = 16
	start := make(chan struct{})
	results := make(chan error, writers)
	var group sync.WaitGroup
	for i := range writers {
		group.Go(func() {
			<-start
			content := fmt.Sprintf("writer-%02d", i)
			results <- fs.WriteWithMode("winner.txt", strings.NewReader(content), int64(len(content)), 0o644, "create")
		})
	}
	close(start)
	group.Wait()
	close(results)
	winners := 0
	for err := range results {
		if err == nil {
			winners++
		} else {
			require.ErrorIs(t, err, os.ErrExist)
		}
	}
	require.Equal(t, 1, winners)
	require.Len(t, readText(t, filepath.Join(fs.Path(), "winner.txt")), len("writer-00"))
}

func TestOpenForWriteReturnsSizeBeforeTruncation(t *testing.T) {
	fs := testFilesystem(t)
	writeText(t, fs.Path(), "a.bin", "original")
	for _, tc := range []struct {
		name          string
		flags         int
		before, after int64
	}{
		{"a.bin", ufs.O_RDWR, 8, 8},
		{"a.bin", ufs.O_RDWR | ufs.O_TRUNC, 8, 0},
		{"new.bin", ufs.O_RDWR, 0, 0},
	} {
		f, oldSize, err := fs.openForWrite(tc.name, tc.flags, 0o644)
		require.NoError(t, err)
		require.Equal(t, tc.before, oldSize)
		info, err := f.Stat()
		require.NoError(t, f.Close())
		require.NoError(t, err)
		require.Equal(t, tc.after, info.Size())
	}
}

func TestFilesystemRename(t *testing.T) {
	fs := testFilesystem(t)
	writeText(t, fs.Path(), "source.txt", "text content")
	writeText(t, fs.Path(), "target.txt", "target content")
	require.ErrorIs(t, fs.Rename("source.txt", "target.txt"), ufs.ErrExist)
	require.ErrorIs(t, fs.Rename("missing.txt", "missing"), ufs.ErrNotExist)
	require.NoError(t, fs.Rename("source.txt", "nested/folder/target.txt"))
	require.NoFileExists(t, filepath.Join(fs.Path(), "source.txt"))
	require.NoError(t, fs.Rename("nested", "renamed"))
	require.NoDirExists(t, filepath.Join(fs.Path(), "nested"))
	require.Equal(t, "text content", readText(t, filepath.Join(fs.Path(), "renamed/folder/target.txt")))
}

func TestFilesystemCopyAndDelete(t *testing.T) {
	fs := testFilesystem(t)
	require.NoError(t, fs.CreateDirectory("test", "/foo/bar/"))
	require.DirExists(t, filepath.Join(fs.Path(), "foo/bar/test"))
	require.Zero(t, fs.CachedUsage())
	require.ErrorIs(t, fs.Copy("foo"), ufs.ErrNotExist)
	require.ErrorIs(t, fs.Copy("missing.txt"), ufs.ErrNotExist)

	const source = "foo/bar/source.txt"
	require.NoError(t, fs.Write(source, strings.NewReader("text content"), 12, 0o644))
	fs.SetDiskLimit(12)
	require.True(t, IsErrorCode(fs.Copy(source), ErrCodeDiskSpace))
	fs.SetDiskLimit(0)
	require.NoError(t, fs.Copy(source))
	require.NoError(t, fs.Copy(source))
	require.NoError(t, fs.Delete("missing.txt"))
	for _, name := range []string{source, "foo/bar/source copy.txt", "foo/bar/source copy 1.txt"} {
		require.Equal(t, "text content", readText(t, filepath.Join(fs.Path(), name)))
	}
	require.EqualValues(t, 36, fs.CachedUsage())
	require.NoError(t, fs.Delete(source))
	require.NoFileExists(t, filepath.Join(fs.Path(), source))
	require.EqualValues(t, 24, fs.CachedUsage())
	require.NoError(t, fs.Delete("foo"))
	require.NoDirExists(t, filepath.Join(fs.Path(), "foo"))
	require.Zero(t, fs.CachedUsage())
}
