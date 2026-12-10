package filesystem

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type failingArchiveWriter struct{ err error }

func (w failingArchiveWriter) Write([]byte) (int, error) { return 0, w.err }

// An empty archive first writes its buffered output while the writers close.
// Losing that error would report success after a quota failure.
func TestArchiveStreamReturnsFlushError(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = os.RemoveAll(rfs.root) })
	want := errors.New("archive writer failed")
	a := &Archive{Filesystem: fs}
	require.ErrorIs(t, a.Stream(context.Background(), failingArchiveWriter{err: want}), want)
}

func TestCompressFilesRemovesArchiveAfterFlushExceedsQuota(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = os.RemoveAll(rfs.root) })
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

func TestSingleFileDecompressionRetainsArchiveCap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		body    string
		wantErr bool
	}{
		{name: "exact limit", body: "hello"},
		{name: "over limit", body: "hello!", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, rfs := NewFs()
			t.Cleanup(func() { _ = os.RemoveAll(rfs.root) })
			fs.SetDiskLimit(0)
			reader := &quotaLimitedReader{fs: fs, r: strings.NewReader(tc.body), remaining: 5}
			var output bytes.Buffer
			_, err := io.Copy(&output, reader)
			if tc.wantErr {
				require.ErrorContains(t, err, "maximum allowed uncompressed size")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, "hello", output.String())
		})
	}
}

func TestArchiveSizeCapAppliesBeforeOpeningEntry(t *testing.T) {
	for _, size := range []uint64{maxExtractTotalBytes + 1, math.MaxUint64} {
		fs, rfs := NewFs()
		t.Cleanup(func() { _ = os.RemoveAll(rfs.root) })
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		_, err := zw.CreateRaw(&zip.FileHeader{
			Name: "too-large.bin", Method: zip.Store, UncompressedSize64: size,
		})
		require.NoError(t, err)
		require.NoError(t, zw.Close())
		require.NoError(t, rfs.CreateServerFile("large.zip", buf.Bytes()))

		fs.SetDiskLimit(math.MaxInt64)
		require.Error(t, fs.SpaceAvailableForDecompression(context.Background(), "/", "large.zip"))
		fs.SetDiskLimit(0)
		require.Error(t, fs.DecompressFile(context.Background(), "/", "large.zip"))
		_, err = rfs.StatServerFile("too-large.bin")
		require.ErrorIs(t, err, os.ErrNotExist)
	}
}

// Fail after the gzip header so the compressor has already started processing.
// Repeated quota failures must not retain asynchronous compression workers.
func TestArchiveFailedWritesReleaseCompressionWorkers(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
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
