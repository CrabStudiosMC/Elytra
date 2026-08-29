package backup

import (
	"bytes"
	"context"
	stderrors "errors"
	"fmt"
	"io"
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

func TestDownloadTarGzStreamsBeforeRusticCompletesWithoutTempRestore(t *testing.T) {
	releaseFile := filepath.Join(t.TempDir(), "release")
	downloadTemp := filepath.Join(t.TempDir(), "download-tmp")
	require.NoError(t, os.Mkdir(downloadTemp, 0o700))
	t.Setenv("TMPDIR", downloadTemp)

	repository := &restoreRepositoryStub{
		stream: func(ctx context.Context, target string, writer io.Writer) error {
			require.Equal(t, strings.Repeat("a", 64)+":/srv/server-1", target)
			cmd := downloadCommand(ctx, `
				printf 'archive-prefix'
				while [ ! -f "$RELEASE_FILE" ]; do sleep 0.01; done
				printf 'archive-suffix'
			`, "RELEASE_FILE="+releaseFile)
			return streamRusticCommand(ctx, cmd, writer)
		},
	}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()
	result := make(chan error, 1)
	go func() {
		result <- backup.DownloadTarGz(context.Background(), writer)
	}()

	select {
	case <-writer.first:
	case err := <-result:
		t.Fatalf("download completed before producing its first bytes: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("download did not stream its first bytes")
	}
	select {
	case err := <-result:
		t.Fatalf("download completed before rustic was released: %v", err)
	default:
	}

	require.NoError(t, os.WriteFile(releaseFile, []byte("release"), 0o600))
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("download did not finish after rustic was released")
	}

	require.Equal(t, "archive-prefixarchive-suffix", writer.String())
	require.True(t, repository.streamCalled)
	require.False(t, repository.restoreCalled, "downloads must not restore a temporary filesystem tree")
	entries, err := os.ReadDir(downloadTemp)
	require.NoError(t, err)
	require.Empty(t, entries, "downloads must not materialize data under TMPDIR")
}

func TestDownloadTarGzCancellationKillsRustic(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "rustic.pid")
	repository := &restoreRepositoryStub{
		stream: func(ctx context.Context, _ string, writer io.Writer) error {
			cmd := downloadCommand(ctx, `
				printf 'started'
				echo $$ > "$PID_FILE"
				exec sleep 30
			`, "PID_FILE="+pidFile)
			return streamRusticCommand(ctx, cmd, writer)
		},
	}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- backup.DownloadTarGz(ctx, writer)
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
	writeErr := stderrors.New("client disconnected")
	repository := &restoreRepositoryStub{
		stream: func(ctx context.Context, _ string, writer io.Writer) error {
			cmd := downloadCommand(ctx, `printf 'archive-data'; exec sleep 30`)
			return streamRusticCommand(ctx, cmd, writer)
		},
	}
	backup := newRestoreBackupForTest(repository)

	started := time.Now()
	err := backup.DownloadTarGz(context.Background(), errorWriter{err: writeErr})
	require.ErrorIs(t, err, writeErr)
	require.Less(t, time.Since(started), 3*time.Second, "writer failure should terminate rustic immediately")
}

func TestDownloadTarGzPropagatesRedactedCommandFailure(t *testing.T) {
	const secret = "s3-secret-that-must-not-escape"
	repository := &restoreRepositoryStub{
		stream: func(ctx context.Context, _ string, writer io.Writer) error {
			cmd := downloadCommand(ctx, `
				printf '%s\n' "$DOWNLOAD_SECRET" >&2
				i=0
				while [ "$i" -lt 4000 ]; do
					printf 'very-long-rustic-diagnostic-line\n' >&2
					i=$((i + 1))
				done
				exit 42
			`, "DOWNLOAD_SECRET="+secret)
			return streamRusticCommand(ctx, cmd, writer)
		},
	}
	backup := newRestoreBackupForTest(repository)

	err := backup.DownloadTarGz(context.Background(), io.Discard)
	require.Error(t, err)
	require.Contains(t, err.Error(), "rustic archive stream failed")
	require.NotContains(t, err.Error(), secret)
	require.Less(t, len(err.Error()), 512, "bounded stderr must not be returned in the error")
}

func TestDownloadTarGzValidatesSnapshotTargetBeforeStartingRustic(t *testing.T) {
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
		})
	}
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
