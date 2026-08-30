package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

type observingWriter struct {
	mu    sync.Mutex
	once  sync.Once
	first chan struct{}
	data  bytes.Buffer
}

func newObservingWriter() *observingWriter {
	return &observingWriter{first: make(chan struct{})}
}

func (w *observingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.data.Write(p)
	if n > 0 {
		w.once.Do(func() { close(w.first) })
	}
	return n, err
}

func (w *observingWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.data.String()
}

func (w *observingWriter) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return bytes.Clone(w.data.Bytes())
}

type errorWriter struct {
	err error
}

func (w errorWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func downloadCommand(ctx context.Context, script string, env ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", script)
	cmd.Env = append(os.Environ(), env...)
	return cmd
}

func setDownloadTempDirectory(t *testing.T) string {
	t.Helper()
	downloadTemp := t.TempDir()
	elytraconfig.Set(&elytraconfig.Configuration{
		AuthenticationToken: "disk-backed-download-test-token",
		System: elytraconfig.SystemConfiguration{
			TmpDirectory: downloadTemp,
		},
	})
	return downloadTemp
}

func TestDownloadTarGzRestoresToDiskBeforeWritingArchive(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	restoreStarted := make(chan struct{})
	releaseRestore := make(chan struct{})
	repository := &restoreRepositoryStub{restore: func(ctx context.Context, snapshotID, target, source string) error {
		if snapshotID != strings.Repeat("a", 64) {
			return fmt.Errorf("snapshot ID = %q", snapshotID)
		}
		if source != "/srv/server-1" {
			return fmt.Errorf("snapshot source = %q", source)
		}
		if parent := filepath.Dir(target); parent != downloadTemp {
			return fmt.Errorf("temporary restore parent = %q, want %q", parent, downloadTemp)
		}
		close(restoreStarted)
		select {
		case <-releaseRestore:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := os.Mkdir(filepath.Join(target, "empty"), 0o700); err != nil {
			return err
		}
		if err := os.Mkdir(filepath.Join(target, "nested"), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(target, "proof.txt"), []byte("restored before download"), 0o600); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(target, "nested", "data.bin"), []byte{0x00, 0xfe, 0xff}, 0o600); err != nil {
			return err
		}
		if err := os.Symlink("proof.txt", filepath.Join(target, "proof-link")); err != nil {
			return err
		}
		return nil
	}}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()
	result := make(chan error, 1)
	go func() {
		result <- backup.DownloadTarGz(context.Background(), writer)
	}()

	select {
	case <-restoreStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("download did not start its temporary restore")
	}
	select {
	case <-writer.first:
		t.Fatal("download wrote response bytes before the temporary restore completed")
	case err := <-result:
		t.Fatalf("download completed before the restore was released: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(releaseRestore)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("download did not finish after the restore was released")
	}

	assertDiskBackedTarGzContents(t, writer.Bytes())
	require.True(t, repository.restoreCalled)
	require.False(t, repository.streamCalled, "downloads must not use Rustic's dump stream")
	entries, err := os.ReadDir(downloadTemp)
	require.NoError(t, err)
	require.Empty(t, entries, "temporary restore must be removed after download")
}

func TestStreamRusticCommandCancellationKillsRustic(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "rustic.pid")
	writer := newObservingWriter()
	ctx, cancel := context.WithCancel(context.Background())
	cmd := downloadCommand(ctx, `
		printf 'started'
		echo $$ > "$PID_FILE"
		exec sleep 30
	`, "PID_FILE="+pidFile)
	result := make(chan error, 1)
	go func() {
		result <- streamRusticCommand(ctx, cmd, writer)
	}()

	select {
	case <-writer.first:
	case <-time.After(3 * time.Second):
		t.Fatal("rustic helper did not start")
	}
	var pid int
	require.Eventually(t, func() bool {
		pidBytes, err := os.ReadFile(pidFile)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(pidBytes)))
		return err == nil && pid > 0
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("download process survived request cancellation")
	}
	require.Eventually(t, func() bool {
		return syscall.Kill(pid, 0) == syscall.ESRCH
	}, 2*time.Second, 10*time.Millisecond, "rustic process was not killed and reaped")
}

func TestDownloadTarGzPropagatesWriterFailure(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	writeErr := stderrors.New("client disconnected")
	repository := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
		return os.WriteFile(filepath.Join(target, "data.bin"), bytes.Repeat([]byte("x"), 256*1024), 0o600)
	}}
	backup := newRestoreBackupForTest(repository)

	err := backup.DownloadTarGz(context.Background(), errorWriter{err: writeErr})
	require.ErrorIs(t, err, writeErr)
	require.True(t, repository.restoreCalled)
	entries, readErr := os.ReadDir(downloadTemp)
	require.NoError(t, readErr)
	require.Empty(t, entries, "temporary restore must be removed after writer failure")
}

func TestStreamRusticCommandPropagatesRedactedCommandFailure(t *testing.T) {
	const secret = "s3-secret-that-must-not-escape"
	cmd := downloadCommand(context.Background(), `
		printf '%s\n' "$DOWNLOAD_SECRET" >&2
		i=0
		while [ "$i" -lt 4000 ]; do
			printf 'very-long-rustic-diagnostic-line\n' >&2
			i=$((i + 1))
		done
		exit 42
	`, "DOWNLOAD_SECRET="+secret)
	err := streamRusticCommand(context.Background(), cmd, io.Discard)
	require.Error(t, err)
	require.Contains(t, err.Error(), "rustic archive stream failed")
	require.NotContains(t, err.Error(), secret)
	require.Less(t, len(err.Error()), 512, "bounded stderr must not be returned in the error")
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
	restoreErr := stderrors.New("repository pack is unreadable")
	repository := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
		require.NoError(t, os.WriteFile(filepath.Join(target, "partial"), []byte("partial"), 0o600))
		return restoreErr
	}}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()

	err := backup.DownloadTarGz(context.Background(), writer)
	require.ErrorIs(t, err, restoreErr)
	require.Empty(t, writer.Bytes(), "restore failures must happen before the HTTP archive starts")
	entries, readErr := os.ReadDir(downloadTemp)
	require.NoError(t, readErr)
	require.Empty(t, entries, "partial restore must be removed after failure")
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

func TestDownloadTarGzRejectsUnknownRestoreSizeBeforeRepositoryAccess(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	repository := &restoreRepositoryStub{}
	backup := newRestoreBackupForTest(repository)
	backup.snapshot.RestoreMetadataKnown = false
	writer := newObservingWriter()

	err := backup.DownloadTarGz(context.Background(), writer)
	require.ErrorContains(t, err, "restore-size metadata")
	require.False(t, repository.restoreCalled)
	require.Empty(t, writer.Bytes())
	entries, readErr := os.ReadDir(downloadTemp)
	require.NoError(t, readErr)
	require.Empty(t, entries)
}

func TestDownloadTarGzRejectsInsufficientStagingSpaceBeforeRestore(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	repository := &restoreRepositoryStub{}
	backup := newRestoreBackupForTest(repository)
	backup.snapshot.RestoreBytes = math.MaxInt64 - 2*downloadEntrySpaceAllowance
	backup.snapshot.RestoreEntries = 1
	writer := newObservingWriter()

	err := backup.DownloadTarGz(context.Background(), writer)
	require.ErrorContains(t, err, "insufficient host space")
	require.False(t, repository.restoreCalled)
	require.Empty(t, writer.Bytes())
	entries, readErr := os.ReadDir(downloadTemp)
	require.NoError(t, readErr)
	require.Empty(t, entries)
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
		copyHeader := *header
		entries[name] = &copyHeader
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

func TestRusticDumpArgsUseNativeTarGzArchive(t *testing.T) {
	target := fmt.Sprintf("%s:/srv/server-1", strings.Repeat("a", 64))
	require.Equal(t, []string{"--no-progress", "dump", "--archive", "targz", target}, rusticDumpArgs(target))
}

func TestBoundedStderrCapsCapturedDiagnostics(t *testing.T) {
	var stderr boundedStderr
	payload := bytes.Repeat([]byte("x"), rusticDumpStderrLimit*4)
	n, err := stderr.Write(payload)
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	require.Len(t, stderr.data, rusticDumpStderrLimit)
	require.True(t, stderr.truncated)
}
