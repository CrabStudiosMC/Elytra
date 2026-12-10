package filesystem

import (
	"bytes"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/pyrohost/elytra/src/internal/ufs"
	"github.com/stretchr/testify/require"
)

func TestQuotaFileRejectsSparseWriteBeyondLimit(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	fs.SetDiskLimit(64)
	f, err := fs.Touch("sparse", ufs.O_RDWR)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("x"), 64)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	_, err = f.WriteAt([]byte("x"), math.MaxInt64)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	_, err = f.WriteAt([]byte("x"), 63)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Equal(t, int64(64), fs.CachedUsage())
}

func TestQuotaRewritePreservesFileWhenQuotaRefusesGrowth(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	require.NoError(t, fs.Write("config", bytes.NewBufferString("original"), 8, 0o644))
	fs.SetDiskLimit(10)
	f, err := fs.Touch("config", ufs.O_RDWR)
	require.NoError(t, err)
	qf := f.(*quotaFile)
	err = qf.Rewrite([]byte("replacement too large"))
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	contents, err := os.ReadFile(filepath.Join(rfs.root, "server", "config"))
	require.NoError(t, err)
	require.Equal(t, "original", string(contents))
	require.Equal(t, int64(8), fs.CachedUsage())
	require.NoError(t, qf.Rewrite([]byte("new")))
	require.NoError(t, f.Close())
	contents, err = os.ReadFile(filepath.Join(rfs.root, "server", "config"))
	require.NoError(t, err)
	require.Equal(t, "new", string(contents))
	require.Equal(t, int64(3), fs.CachedUsage())
}

func TestWriteFromEnforcesQuotaAndRemovesPartialFile(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	fs.SetDiskLimit(64)
	_, err := fs.WriteFrom("nested/large", io.LimitReader(zeroReader{}, 65))
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	_, err = fs.UnixFS().Stat("nested/large")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Zero(t, fs.CachedUsage())
	n, err := fs.WriteFrom("nested/fits", bytes.NewReader(make([]byte, 64)))
	require.NoError(t, err)
	require.Equal(t, int64(64), n)
	require.Equal(t, int64(64), fs.CachedUsage())
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestQuotaHandlesDoNotCreditTheSameInodeTwice(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	require.NoError(t, fs.Write("shared", bytes.NewBufferString("original"), 8, 0o644))
	require.NoError(t, fs.Write("unrelated", bytes.NewBufferString("retained"), 8, 0o644))
	require.NoError(t, os.Link(filepath.Join(rfs.root, "server", "shared"), filepath.Join(rfs.root, "server", "alias")))
	first, err := fs.Touch("shared", ufs.O_RDWR)
	require.NoError(t, err)
	second, err := fs.Touch("alias", ufs.O_RDWR)
	require.NoError(t, err)
	require.NoError(t, first.(*quotaFile).Rewrite(nil))
	require.NoError(t, second.(*quotaFile).Rewrite(nil))
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.Equal(t, int64(8), fs.CachedUsage())
	fs.SetDiskLimit(8)
	err = fs.Write("extra", bytes.NewBufferString("x"), 1, 0o644)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
}

func TestQuotaHandlesCountSharedGrowthOnce(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	first, err := fs.Touch("shared", ufs.O_RDWR)
	require.NoError(t, err)
	second, err := fs.Touch("shared", ufs.O_RDWR)
	require.NoError(t, err)
	fs.SetDiskLimit(8)
	_, err = first.WriteAt([]byte("original"), 0)
	require.NoError(t, err)
	_, err = second.WriteAt([]byte("replaced"), 0)
	require.NoError(t, err)
	require.NoError(t, first.Close())
	require.NoError(t, second.Close())
	require.Equal(t, int64(8), fs.CachedUsage())
}

func TestQuotaRefusesMutationsThroughUnlinkedHandles(t *testing.T) {
	for _, mutate := range []struct {
		name string
		run  func(*quotaFile) error
	}{
		{"rewrite", func(f *quotaFile) error { return f.Rewrite(nil) }},
		{"truncate", func(f *quotaFile) error { return f.Truncate(0) }},
		{"write", func(f *quotaFile) error { _, err := f.WriteAt([]byte("x"), 0); return err }},
	} {
		t.Run(mutate.name, func(t *testing.T) {
			fs, rfs := NewFs()
			t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
			require.NoError(t, fs.Write("removed", bytes.NewBufferString("original"), 8, 0o644))
			require.NoError(t, fs.Write("retained", bytes.NewBufferString("retained"), 8, 0o644))
			f, err := fs.Touch("removed", ufs.O_RDWR)
			require.NoError(t, err)
			require.NoError(t, fs.Delete("removed"))
			require.ErrorIs(t, mutate.run(f.(*quotaFile)), os.ErrNotExist)
			require.NoError(t, f.Close())
			require.Equal(t, int64(8), fs.CachedUsage())
		})
	}
}

func TestFailedStreamDoesNotRemoveReplacement(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	_, err := fs.WriteFrom("target", readFunc(func([]byte) (int, error) {
		require.NoError(t, fs.Rename("target", "moved"))
		require.NoError(t, fs.Write("target", bytes.NewBufferString("retained"), 8, 0o644))
		return 0, io.ErrUnexpectedEOF
	}))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	contents, err := os.ReadFile(filepath.Join(rfs.root, "server", "target"))
	require.NoError(t, err)
	require.Equal(t, "retained", string(contents))
	require.Equal(t, int64(8), fs.CachedUsage())
}

func TestQuotaRefusalPreservesExistingFileAndDoesNotCreateNewFile(t *testing.T) {
	fs, rfs := NewFs()
	t.Cleanup(func() { _ = fs.UnixFS().Close(); _ = os.RemoveAll(rfs.root) })
	require.NoError(t, fs.Write("target", bytes.NewBufferString("retained"), 8, 0o644))
	fs.SetDiskLimit(8)
	for _, operation := range []string{"update", "upsert"} {
		err := fs.WriteWithMode("target", bytes.NewReader(make([]byte, 9)), 9, 0o644, operation)
		require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
		contents, err := os.ReadFile(filepath.Join(rfs.root, "server", "target"))
		require.NoError(t, err)
		require.Equal(t, "retained", string(contents))
	}
	for _, operation := range []string{"create", "upsert"} {
		err := fs.WriteWithMode("missing", bytes.NewReader([]byte("x")), 1, 0o644, operation)
		require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
		_, err = fs.UnixFS().Lstat("missing")
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	require.Equal(t, int64(8), fs.CachedUsage())
}

type readFunc func([]byte) (int, error)

func (r readFunc) Read(p []byte) (int, error) { return r(p) }
