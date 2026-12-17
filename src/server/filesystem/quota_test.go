package filesystem

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

func diskUsage(t *testing.T, fs *Filesystem) int64 {
	t.Helper()
	var size int64
	err := filepath.Walk(fs.Path(), func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			size += info.Size()
		}
		return err
	})
	require.NoError(t, err)
	return size
}

func limitWithRoomFor(t *testing.T, fs *Filesystem, n int64) int64 {
	t.Helper()
	usage, err := fs.DiskUsage(false)
	require.NoError(t, err)
	fs.SetDiskLimit(usage + n)
	return usage + n
}

func TestParallelOperationsRespectDiskLimit(t *testing.T) {
	const count = 8
	data := make([]byte, 1<<20)
	_, err := rand.Read(data)
	require.NoError(t, err)
	for _, op := range []string{"archive", "copy", "write"} {
		t.Run(op, func(t *testing.T) {
			fs := testFilesystem(t)
			if op == "archive" {
				for i := range count {
					dir := filepath.Join(fs.Path(), fmt.Sprintf("dir%d", i))
					require.NoError(t, os.Mkdir(dir, 0o755))
					require.NoError(t, os.WriteFile(filepath.Join(dir, "data.bin"), data, 0o644))
				}
			} else {
				require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "data.bin"), data, 0o644))
			}
			// Leave space for one more copy of the incompressible data.
			limit := limitWithRoomFor(t, fs, 1<<20+512<<10)
			var wg sync.WaitGroup
			var copied atomic.Int64
			for i := range count {
				wg.Go(func() {
					switch op {
					case "archive":
						_, _ = fs.CompressFiles(fmt.Sprintf("/dir%d", i), []string{"data.bin"})
					case "copy":
						if fs.Copy("data.bin") == nil {
							copied.Add(1)
						}
					case "write":
						_ = fs.Write(fmt.Sprintf("file%d.bin", i), bytes.NewReader(data), int64(len(data)), 0o644)
					}
				})
			}
			wg.Wait()
			used := diskUsage(t, fs)
			require.LessOrEqual(t, used, limit)
			require.Equal(t, used, fs.CachedUsage())
			if op == "copy" {
				entries, err := os.ReadDir(fs.Path())
				require.NoError(t, err)
				require.Len(t, entries, 1+int(copied.Load()), "concurrent copies must use unique names")
			}
		})
	}
}

func TestDiskUsageRecalculationKeepsReservations(t *testing.T) {
	fs := testFilesystem(t)
	limit := limitWithRoomFor(t, fs, 1<<20+512<<10)
	data := make([]byte, 1<<20)
	r, w := io.Pipe()
	defer w.Close()
	done := make(chan error, 1)
	go func() {
		done <- fs.Write("slow.bin", r, int64(len(data)), 0o644)
	}()
	// Recalculate after only half the reserved space has been written.
	_, err := w.Write(data[:len(data)/2])
	require.NoError(t, err)
	_, err = fs.updateCachedDiskUsage()
	require.NoError(t, err)
	err = fs.Write("second.bin", bytes.NewReader(data), int64(len(data)), 0o644)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	_, err = w.Write(data[len(data)/2:])
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, <-done)
	require.LessOrEqual(t, diskUsage(t, fs), limit)
}

func TestWritesFinishedDuringDiskUsageWalkAreCountedOnce(t *testing.T) {
	fs := testFilesystem(t)
	root := fs.Path()
	// Fill the first directory in walk order and write into the second.
	// Directory iteration order depends on the backing filesystem.
	for _, name := range []string{"a", "b"} {
		require.NoError(t, os.Mkdir(filepath.Join(root, name), 0o755))
	}
	d, err := os.Open(root)
	require.NoError(t, err)
	names, err := d.Readdirnames(-1)
	require.NoError(t, d.Close())
	require.NoError(t, err)
	require.Len(t, names, 2)
	for i := range 4096 {
		require.NoError(t, os.WriteFile(filepath.Join(root, names[0], fmt.Sprintf("f%d", i)), nil, 0o644))
	}
	target := filepath.Join(names[1], "z0.bin")
	require.NoError(t, os.WriteFile(filepath.Join(root, target), nil, 0o644))
	fs.SetDiskLimit(1 << 30)
	_, err = fs.updateCachedDiskUsage()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		_, err := fs.updateCachedDiskUsage()
		done <- err
	}()
	for !fs.lookupInProgress.Load() {
		select {
		case err := <-done:
			require.NoError(t, err)
			t.Skip("the walk finished before the write started")
		default:
			runtime.Gosched()
		}
	}
	// Write through Touch as SFTP does, reserving space for each chunk.
	f, err := fs.Touch(target, ufs.O_RDWR|ufs.O_TRUNC)
	require.NoError(t, err)
	chunk := bytes.Repeat([]byte{1}, 32<<10)
	for n := 0; n < 512<<10; n += len(chunk) {
		_, err := f.Write(chunk)
		require.NoError(t, err)
	}
	require.NoError(t, f.Close())
	overlapped := fs.lookupInProgress.Load()
	require.NoError(t, <-done)
	if !overlapped {
		t.Skip("the walk finished before the write did")
	}
	require.Equal(t, diskUsage(t, fs), fs.CachedUsage())
}

func TestWriteReleasesReservedSpaceWhenItPanics(t *testing.T) {
	fs := testFilesystem(t)
	limitWithRoomFor(t, fs, 1<<20)
	reader := readFunc(func([]byte) (int, error) { panic("read failed") })
	require.Panics(t, func() { _ = fs.Write("panic.bin", reader, 1<<20, 0o644) })
	require.NoError(t, fs.Write("after.bin", bytes.NewReader(make([]byte, 1<<20)), 1<<20, 0o644))
}

func TestDeletingLinkedNamesPreservesQuotaUntilLastLink(t *testing.T) {
	fs := testFilesystem(t)
	const size = 8 << 10
	base := filepath.Join(fs.Path(), "a")
	require.NoError(t, os.WriteFile(base, make([]byte, size), 0o644))
	require.NoError(t, os.Mkdir(filepath.Join(fs.Path(), "dir"), 0o755))
	for _, name := range []string{"b", "c", "dir/d", "dir/e"} {
		require.NoError(t, os.Link(base, filepath.Join(fs.Path(), name)))
	}
	limitWithRoomFor(t, fs, size)
	require.EqualValues(t, size, fs.CachedUsage())
	for _, name := range []string{"b", "c", "dir"} {
		require.NoError(t, fs.Delete(name))
		require.EqualValues(t, size, fs.CachedUsage())
	}
	require.Equal(t, diskUsage(t, fs), fs.CachedUsage())
	err := fs.Write("new", bytes.NewReader(make([]byte, 2*size)), 2*size, 0o644)
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	require.NoError(t, fs.Delete("a"))
	require.Zero(t, fs.CachedUsage())
}

func TestQuotaFileRejectsSparseWriteBeyondLimit(t *testing.T) {
	fs := testFilesystem(t)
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
	fs := testFilesystem(t)
	require.NoError(t, fs.Write("config", bytes.NewBufferString("original"), 8, 0o644))
	fs.SetDiskLimit(10)
	f, err := fs.Touch("config", ufs.O_RDWR)
	require.NoError(t, err)
	qf := f.(*quotaFile)
	err = qf.Rewrite([]byte("replacement too large"))
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	require.Equal(t, "original", readText(t, filepath.Join(fs.Path(), "config")))
	require.Equal(t, int64(8), fs.CachedUsage())
	require.NoError(t, qf.Rewrite([]byte("new")))
	require.NoError(t, f.Close())
	require.Equal(t, "new", readText(t, filepath.Join(fs.Path(), "config")))
	require.Equal(t, int64(3), fs.CachedUsage())
}

func TestWriteFromEnforcesQuotaAndRemovesPartialFile(t *testing.T) {
	fs := testFilesystem(t)
	fs.SetDiskLimit(64)
	_, err := fs.WriteFrom("nested/large", bytes.NewReader(make([]byte, 65)))
	require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
	_, err = fs.UnixFS().Stat("nested/large")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Zero(t, fs.CachedUsage())
	n, err := fs.WriteFrom("nested/fits", bytes.NewReader(make([]byte, 64)))
	require.NoError(t, err)
	require.Equal(t, int64(64), n)
	require.Equal(t, int64(64), fs.CachedUsage())
}

func TestQuotaHandlesDoNotCreditTheSameInodeTwice(t *testing.T) {
	fs := testFilesystem(t)
	require.NoError(t, fs.Write("shared", bytes.NewBufferString("original"), 8, 0o644))
	require.NoError(t, fs.Write("unrelated", bytes.NewBufferString("retained"), 8, 0o644))
	require.NoError(t, os.Link(filepath.Join(fs.Path(), "shared"), filepath.Join(fs.Path(), "alias")))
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
	fs := testFilesystem(t)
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
			fs := testFilesystem(t)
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
	fs := testFilesystem(t)
	_, err := fs.WriteFrom("target", readFunc(func([]byte) (int, error) {
		require.NoError(t, fs.Rename("target", "moved"))
		require.NoError(t, fs.Write("target", bytes.NewBufferString("retained"), 8, 0o644))
		return 0, io.ErrUnexpectedEOF
	}))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, "retained", readText(t, filepath.Join(fs.Path(), "target")))
	require.Equal(t, int64(8), fs.CachedUsage())
}

func TestQuotaRefusalPreservesExistingFileAndDoesNotCreateNewFile(t *testing.T) {
	fs := testFilesystem(t)
	require.NoError(t, fs.Write("target", bytes.NewBufferString("retained"), 8, 0o644))
	fs.SetDiskLimit(8)
	for _, operation := range []string{"update", "upsert"} {
		err := fs.WriteWithMode("target", bytes.NewReader(make([]byte, 9)), 9, 0o644, operation)
		require.True(t, IsErrorCode(err, ErrCodeDiskSpace))
		require.Equal(t, "retained", readText(t, filepath.Join(fs.Path(), "target")))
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

// A walk that fails part of the way through has only counted some of the files,
// so it must not lower the cached usage.
func TestFailedDiskUsageWalkDoesNotLowerUsage(t *testing.T) {
	fs := testFilesystem(t)

	fs.unixFS.SetUsage(12345)
	require.NoError(t, os.Remove(fs.Path()))

	_, err := fs.DiskUsage(false)
	require.Error(t, err)
	require.Equal(t, int64(12345), fs.CachedUsage())
}

// A caller that found the cache stale and waited for another walk to finish
// uses that walk's result instead of walking the disk again.
func TestQueuedDiskUsageLookupUsesRefreshedCache(t *testing.T) {
	fs := testFilesystem(t)

	require.NoError(t, os.WriteFile(filepath.Join(fs.Path(), "a"), make([]byte, 4096), 0o644))

	// Hold the lookup lock so that the caller sees a stale cache and waits.
	fs.lookupMu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := fs.DiskUsage(false)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)

	// While the caller waits, another walk finishes and refreshes the cache.
	fs.lastLookupTime.Set(time.Now())
	fs.unixFS.SetUsage(12345)
	fs.lookupMu.Unlock()

	require.NoError(t, <-done)
	usage, err := fs.DiskUsage(false)
	require.NoError(t, err)
	require.EqualValues(t, 12345, usage)
}
