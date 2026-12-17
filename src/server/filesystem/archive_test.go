package filesystem

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func archiveEntries(t *testing.T, a *Archive) map[string]*tar.Header {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, a.Stream(context.Background(), &buf))
	return readArchiveEntries(t, &buf)
}

func readArchiveEntries(t *testing.T, r io.Reader) map[string]*tar.Header {
	t.Helper()
	gz, err := gzip.NewReader(r)
	require.NoError(t, err)
	defer gz.Close()
	tr := tar.NewReader(gz)
	entries := make(map[string]*tar.Header)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return entries
		}
		require.NoError(t, err)
		entries[hdr.Name] = hdr
	}
}

func TestArchiveSelectedPaths(t *testing.T) {
	fs := testFilesystem(t)
	for _, name := range []string{"test/file.txt", "test2/file.txt", "test_file.txt", "test_file.txt.old"} {
		writeText(t, fs.Path(), name, "hello, world!\n")
	}
	a := &Archive{Filesystem: fs, Files: []string{"test", "test_file.txt"}}
	target := filepath.Join(t.TempDir(), "archive.tar.gz")
	require.NoError(t, a.Create(context.Background(), target))
	f, err := os.Open(target)
	require.NoError(t, err)
	defer f.Close()
	entries := readArchiveEntries(t, f)
	require.Len(t, entries, 2)
	require.Contains(t, entries, "test/file.txt")
	require.Contains(t, entries, "test_file.txt")
}

func TestArchiveAppliesDenylistBeforeRenaming(t *testing.T) {
	const directory = "world/region"
	fs := testFilesystem(t, "/world/region/managed.txt", "/world/region/region/managed.txt", "/world/region/protected/")
	for _, name := range []string{"managed.txt", "region/managed.txt", "protected/notes.txt", "readme.txt"} {
		writeText(t, fs.Path(), filepath.Join(directory, name), "test fixture")
	}
	a := &Archive{Filesystem: fs, BaseDirectory: directory, skipDenylisted: true}
	entries := archiveEntries(t, a)
	require.Len(t, entries, 1)
	require.Contains(t, entries, "readme.txt")

	archive, err := fs.CompressFiles("/"+directory, []string{"managed.txt", "readme.txt"})
	require.NoError(t, err)
	file, err := os.Open(filepath.Join(fs.Path(), directory, archive.Name()))
	require.NoError(t, err)
	defer file.Close()
	entries = readArchiveEntries(t, file)
	require.Len(t, entries, 1)
	require.Contains(t, entries, "readme.txt")
	require.Contains(t, archiveEntries(t, &Archive{Filesystem: fs}), directory+"/managed.txt")
}

func TestArchiveReadsSymlinksRelativeToServer(t *testing.T) {
	fs := testFilesystem(t)
	cwd := t.TempDir()
	t.Chdir(cwd)
	for _, dir := range []string{".", "sub"} {
		writeText(t, fs.Path(), filepath.Join(dir, "target.txt"), "data")
		require.NoError(t, os.MkdirAll(filepath.Join(cwd, dir), 0o755))
		require.NoError(t, os.Symlink("other.txt", filepath.Join(cwd, dir, "link")))
		require.NoError(t, os.Symlink("target.txt", filepath.Join(fs.Path(), dir, "link")))
	}
	entries := archiveEntries(t, &Archive{Filesystem: fs})
	for _, name := range []string{"link", "sub/link"} {
		entry := entries[name]
		require.NotNil(t, entry, name)
		require.Equal(t, byte(tar.TypeSymlink), entry.Typeflag)
		require.Equal(t, "target.txt", entry.Linkname)
	}
}

type failingArchiveWriter struct{ err error }

func (w failingArchiveWriter) Write([]byte) (int, error) { return 0, w.err }

// An empty archive first writes its buffered output while the writers close.
// Losing that error would report success after a quota failure.
func TestArchiveStreamReturnsFlushError(t *testing.T) {
	fs := testFilesystem(t)
	want := errors.New("archive writer failed")
	a := &Archive{Filesystem: fs}
	require.ErrorIs(t, a.Stream(context.Background(), failingArchiveWriter{err: want}), want)
}

func TestCompressFilesRemovesArchiveAfterFlushExceedsQuota(t *testing.T) {
	fs := testFilesystem(t)
	_, err := fs.DiskUsage(false)
	require.NoError(t, err)
	fs.SetDiskLimit(1)
	_, err = fs.CompressFiles("/", nil)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace), "unexpected error: %v", err)
	entries, err := os.ReadDir(fs.Path())
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Zero(t, fs.CachedUsage())
}

// Fail after the gzip header so the compressor has already started processing.
// Repeated quota failures must not retain asynchronous compression workers.
func TestArchiveFailedWritesReleaseCompressionWorkers(t *testing.T) {
	fs := testFilesystem(t)
	workers := func() int {
		stack := make([]byte, 1<<20)
		n := runtime.Stack(stack, true)
		return bytes.Count(stack[:n], []byte("github.com/klauspost/pgzip.(*Writer).Write.func1"))
	}
	before := workers()
	for range 8 {
		a := &Archive{Filesystem: fs}
		require.ErrorIs(t, a.Stream(context.Background(), &failAfterHeaderWriter{}), io.ErrClosedPipe)
	}
	require.Eventually(t, func() bool { return workers() <= before }, time.Second, 10*time.Millisecond)
}

type failAfterHeaderWriter struct{ wroteHeader bool }

func (w *failAfterHeaderWriter) Write(p []byte) (int, error) {
	if w.wroteHeader {
		return 0, io.ErrClosedPipe
	}
	w.wroteHeader = true
	return len(p), nil
}
