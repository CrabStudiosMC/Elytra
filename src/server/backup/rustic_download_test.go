package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/pgzip"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

type backupArchiveWriterFunc func([]byte) (int, error)

func (f backupArchiveWriterFunc) Write(p []byte) (int, error) { return f(p) }

// Count only pgzip's result consumers: unrelated background goroutines must not
// make the disconnect regression flaky.
func backupArchiveCompressorCount() int {
	stack := make([]byte, 64*1024)
	for {
		n := runtime.Stack(stack, true)
		if n < len(stack) {
			return bytes.Count(stack[:n], []byte("github.com/klauspost/pgzip.(*Writer).Write.func1"))
		}
		stack = make([]byte, 2*len(stack))
	}
}

func writeDownloadFixture(t *testing.T, target string) {
	t.Helper()
	require.NoError(t, os.Mkdir(filepath.Join(target, "empty"), 0o700))
	require.NoError(t, os.Mkdir(filepath.Join(target, "nested"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(target, "proof.txt"), []byte("restored before download"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(target, "nested", "data.bin"), []byte{0, 0xfe, 0xff}, 0o600))
	require.NoError(t, os.Symlink("proof.txt", filepath.Join(target, "proof-link")))
}

func TestDownloadTarGzRestoresToDiskBeforeWritingArchive(t *testing.T) {
	temp := setDownloadTempDirectory(t)
	repo := &restoreRepositoryStub{}
	b := newRestoreBackupForTest(repo)
	var restored atomic.Bool
	repo.restore = func(_ context.Context, id, target, source string) error {
		require.Equal(t, b.snapshot.ID, id)
		require.Equal(t, b.snapshot.Paths[0], source)
		require.Equal(t, downloadStagePayload, filepath.Base(target))
		stage := filepath.Dir(target)
		require.True(t, validDownloadStageName(filepath.Base(stage)))
		root, _ := downloadTestRoot(t, temp)
		require.Equal(t, root, filepath.Dir(stage))
		writeDownloadFixture(t, target)
		restored.Store(true)
		return nil
	}
	var archive bytes.Buffer
	err := b.DownloadTarGz(t.Context(), backupArchiveWriterFunc(func(p []byte) (int, error) {
		if !restored.Load() {
			return 0, errors.New("archive started before the restore completed")
		}
		return archive.Write(p)
	}))
	require.NoError(t, err)
	require.True(t, repo.restoreCalled)
	require.False(t, repo.streamCalled)
	assertDiskBackedTarGzContents(t, archive.Bytes())
	assertNoOwnedDownloadStages(t, temp)
}

func assertDiskBackedTarGzContents(t *testing.T, archive []byte) {
	t.Helper()
	gzipReader, err := gzip.NewReader(bytes.NewReader(archive))
	require.NoError(t, err)
	tarReader := tar.NewReader(gzipReader)
	entries := make(map[string]*tar.Header)
	contents := make(map[string][]byte)
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		name := strings.TrimSuffix(header.Name, "/")
		entries[name] = header
		if header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA {
			contents[name], err = io.ReadAll(tarReader)
			require.NoError(t, err)
		}
	}
	require.NoError(t, gzipReader.Close())
	require.Equal(t, []byte("restored before download"), contents["proof.txt"])
	require.Equal(t, []byte{0x00, 0xfe, 0xff}, contents["nested/data.bin"])
	require.Contains(t, entries, "empty")
	require.Contains(t, entries, "proof-link")
	require.Equal(t, byte(tar.TypeDir), entries["empty"].Typeflag)
	require.Equal(t, byte(tar.TypeSymlink), entries["proof-link"].Typeflag)
	require.Equal(t, "proof.txt", entries["proof-link"].Linkname)
}

func TestPreparedDownloadSurvivesRepositoryCloseUntilDeliveryCompletes(t *testing.T) {
	temp := setDownloadTempDirectory(t)
	repo := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
		writeDownloadFixture(t, target)
		return nil
	}}
	b := newRestoreBackupForTest(repo)
	prepared, err := b.PrepareDownload(t.Context(), nil)
	require.NoError(t, err)
	defer prepared.Close()
	require.False(t, repo.closed)
	require.NoError(t, b.Close())
	require.True(t, repo.closed)
	require.Nil(t, b.repository)
	var archive bytes.Buffer
	require.NoError(t, prepared.WriteDownload(t.Context(), &archive))
	assertDiskBackedTarGzContents(t, archive.Bytes())
	require.DirExists(t, prepared.stageDir)
	require.NoError(t, prepared.Close())
	require.NoError(t, prepared.Close(), "cleanup must be idempotent")
	require.NoDirExists(t, prepared.stageDir)
	require.ErrorContains(t, prepared.WriteDownload(t.Context(), io.Discard), "closed")
	assertNoOwnedDownloadStages(t, temp)
}

func TestDownloadTarGzValidatesSnapshotTargetBeforeRestoring(t *testing.T) {
	setDownloadTempDirectory(t)
	tests := []struct {
		name  string
		id    string
		paths []string
	}{
		{name: "invalid snapshot id", id: "not-a-snapshot", paths: []string{"/srv/server-1"}},
		{name: "relative source", id: strings.Repeat("a", 64), paths: []string{"srv/server-1"}},
		{name: "parent traversal", id: strings.Repeat("a", 64), paths: []string{"/srv/../server-1"}},
		{name: "multiple sources", id: strings.Repeat("a", 64), paths: []string{"/srv/server-1", "/srv/server-2"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repository := &restoreRepositoryStub{}
			backup := newRestoreBackupForTest(repository)
			backup.snapshot.ID = tt.id
			backup.snapshot.Paths = tt.paths

			err := backup.DownloadTarGz(context.Background(), io.Discard)
			require.Error(t, err)
			require.False(t, repository.streamCalled)
			require.False(t, repository.restoreCalled)
		})
	}
}

func TestDownloadTarGzRestoreFailureWritesNothingAndCleansUp(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	restoreErr := errors.New("repository pack is unreadable")
	repository := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
		require.NoError(t, os.WriteFile(filepath.Join(target, "partial"), []byte("partial"), 0o600))
		return restoreErr
	}}
	backup := newRestoreBackupForTest(repository)
	var writer bytes.Buffer

	err := backup.DownloadTarGz(t.Context(), &writer)
	require.ErrorIs(t, err, restoreErr)
	require.Empty(t, writer.Bytes(), "restore failures must happen before the HTTP archive starts")
	assertNoOwnedDownloadStages(t, downloadTemp)
}

func TestDownloadTarGzUsesCallerContextBeforeRepositoryAccess(t *testing.T) {
	setDownloadTempDirectory(t)
	repository := &restoreRepositoryStub{}
	backup := newRestoreBackupForTest(repository)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := backup.DownloadTarGz(ctx, io.Discard)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, repository.restoreCalled)
}

func TestBackupCompressionOutputGateNormalizesShortWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gate := &backupCompressionOutputGate{
		ctx:    ctx,
		cancel: cancel,
		target: backupArchiveWriterFunc(func(p []byte) (int, error) { return len(p) - 1, nil }),
	}
	written, err := gate.Write([]byte("gzip trailer"))
	require.Equal(t, len("gzip trailer"), written, "pgzip must be allowed to drain")
	require.NoError(t, err, "pgzip must not observe downstream failures")
	require.ErrorIs(t, gate.Error(), io.ErrShortWrite)
	require.True(t, gate.discard)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	written, err = gate.Write([]byte("suppressed footer"))
	require.Equal(t, len("suppressed footer"), written)
	require.NoError(t, err)
}

func TestBackupCompressionOutputGateDiscardWaitsForInflightWriteAndSuppressesLaterWrites(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var writes atomic.Int32
	target := backupArchiveWriterFunc(func(p []byte) (int, error) {
		if writes.Add(1) == 1 {
			close(started)
		}
		<-release
		return len(p), nil
	})
	gate := &backupCompressionOutputGate{target: target}
	writeDone := make(chan error, 1)
	go func() {
		_, err := gate.Write([]byte("in-flight"))
		writeDone <- err
	}()
	<-started

	discardDone := make(chan struct{})
	go func() {
		gate.Discard()
		close(discardDone)
	}()
	select {
	case <-discardDone:
		t.Fatal("Discard returned while a target write was still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-writeDone)
	select {
	case <-discardDone:
	case <-time.After(time.Second):
		t.Fatal("Discard did not finish after the in-flight write")
	}

	written, err := gate.Write([]byte("suppressed"))
	require.NoError(t, err)
	require.Equal(t, len("suppressed"), written)
	require.Equal(t, int32(1), writes.Load(), "discarded output reached the target")
}

func TestDownloadTarGzInterruptedDeliveryReleasesStagingAndCompressors(t *testing.T) {
	// Several blocks of incompressible data ensure that late failures reach
	// active workers after at least 64 KiB has already been sent.
	payload := make([]byte, 16<<20)
	_, err := rand.New(rand.NewSource(4)).Read(payload)
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		failAfter int
		want      error
	}{
		{"immediate disconnect", 0, io.ErrClosedPipe},
		{"late disconnect", 64 << 10, io.ErrClosedPipe},
		{"cancellation", 64 << 10, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			temp := setDownloadTempDirectory(t)
			repo := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
				return os.WriteFile(filepath.Join(target, "large.bin"), payload, 0o600)
			}}
			before := backupArchiveCompressorCount()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sent := 0
			writer := backupArchiveWriterFunc(func(p []byte) (int, error) {
				if sent >= tc.failAfter {
					if tc.want == context.Canceled {
						cancel()
					}
					return 0, tc.want
				}
				sent += len(p)
				return len(p), nil
			})
			done := make(chan error, 1)
			go func() { done <- newRestoreBackupForTest(repo).DownloadTarGz(ctx, writer) }()
			select {
			case err := <-done:
				require.ErrorIs(t, err, tc.want)
			case <-time.After(5 * time.Second):
				t.Fatal("interrupted download did not drain the compressor")
			}
			require.True(t, repo.restoreCalled)
			require.GreaterOrEqual(t, sent, tc.failAfter)
			assertNoOwnedDownloadStages(t, temp)
			require.Eventually(t, func() bool { return backupArchiveCompressorCount() <= before }, 3*time.Second, 10*time.Millisecond)
		})
	}
}

func TestCreateTarGzArchivePreservesCompressionLevels(t *testing.T) {
	levels := map[string]int{
		"none":             pgzip.NoCompression,
		"best_speed":       pgzip.BestSpeed,
		"best_compression": pgzip.BestCompression,
		"":                 pgzip.BestSpeed,
		"unknown":          pgzip.BestSpeed,
	}
	for level, expected := range levels {
		t.Run(level, func(t *testing.T) {
			setDownloadTempDirectory(t)
			require.Equal(t, expected, backupDownloadCompressionLevel(level))
			configuration := elytraconfig.Get()
			configuration.System.Backups.CompressionLevel = level
			elytraconfig.Set(configuration)
			source := t.TempDir()
			content := bytes.Repeat([]byte("backup content\x00\xfe\xff"), 1<<17)
			require.NoError(t, os.WriteFile(filepath.Join(source, "data.bin"), content, 0o600))
			var archive bytes.Buffer
			require.NoError(t, createTarGzArchive(context.Background(), source, &archive))
			reader, err := gzip.NewReader(&archive)
			require.NoError(t, err)
			defer reader.Close()
			tarReader := tar.NewReader(reader)
			header, err := tarReader.Next()
			require.NoError(t, err)
			require.Equal(t, "data.bin", header.Name)
			got, err := io.ReadAll(tarReader)
			require.NoError(t, err)
			require.Equal(t, content, got)
			_, err = tarReader.Next()
			require.ErrorIs(t, err, io.EOF)
			_, err = io.Copy(io.Discard, reader)
			require.NoError(t, err, "gzip checksum must remain valid")
		})
	}
}

func TestBackupDownloadCompressionConcurrencyIsBounded(t *testing.T) {
	tests := map[int]int{-1: 1, 0: 1, 1: 1, 4: 4, 8: 8, 32: 8}
	for maxProcs, expected := range tests {
		require.Equal(t, expected, backupDownloadCompressionConcurrency(maxProcs))
	}
}
