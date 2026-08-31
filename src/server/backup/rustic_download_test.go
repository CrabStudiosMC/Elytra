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
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/pgzip"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

const experimentalEquivalentPreflightBytes = 64 << 10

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

type thresholdObservingWriter struct {
	mu        sync.Mutex
	buffer    bytes.Buffer
	threshold int
	reached   chan struct{}
	once      sync.Once
}

func newThresholdObservingWriter(threshold int) *thresholdObservingWriter {
	return &thresholdObservingWriter{threshold: threshold, reached: make(chan struct{})}
}

func (w *thresholdObservingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	written, err := w.buffer.Write(p)
	if w.buffer.Len() > w.threshold {
		w.once.Do(func() { close(w.reached) })
	}
	return written, err
}

func (w *thresholdObservingWriter) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return bytes.Clone(w.buffer.Bytes())
}

type blockingRusticGateWriter struct {
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	writes  int
}

func (w *blockingRusticGateWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.writes++
	w.mu.Unlock()
	select {
	case <-w.started:
	default:
		close(w.started)
	}
	<-w.release
	return len(p), nil
}

func (w *blockingRusticGateWriter) WriteCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writes
}

type shortRusticGateWriter struct{}

func (shortRusticGateWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

type failOnWriteCallWriter struct {
	mu       sync.Mutex
	failOn   int
	calls    int
	written  int
	writeErr error
}

func (w *failOnWriteCallWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	if w.calls >= w.failOn {
		return 0, w.writeErr
	}
	w.written += len(p)
	return len(p), nil
}

func (w *failOnWriteCallWriter) Written() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}

type closeObservingRestoreRepository struct {
	*restoreRepositoryStub
	closeCalled bool
}

func (r *closeObservingRestoreRepository) Close() error {
	r.closeCalled = true
	return nil
}

type metadataRestoreRepositoryStub struct {
	*restoreRepositoryStub
	metadataCalled bool
	metadata       func(context.Context, string, string) (int64, int64, error)
}

func (r *metadataRestoreRepositoryStub) snapshotRestoreMetadata(ctx context.Context, snapshotID, sourcePath string) (int64, int64, error) {
	r.metadataCalled = true
	if r.metadata != nil {
		return r.metadata(ctx, snapshotID, sourcePath)
	}
	return 0, 0, nil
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

func assertNoOwnedDownloadStages(t *testing.T, downloadTemp string) {
	t.Helper()
	base, err := resolveDownloadTempBase(downloadTemp, false)
	require.NoError(t, err)
	owner := downloadStagingOwner(elytraconfig.Get(), base)
	root := filepath.Join(base, downloadStagingRootPrefix+owner)
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return
	}
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the durable staging ownership marker should remain")
	require.Equal(t, downloadOwnerMarker, entries[0].Name())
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
		if filepath.Base(target) != downloadStagePayload {
			return fmt.Errorf("temporary restore target = %q, want a payload directory", target)
		}
		stage := filepath.Dir(target)
		if !validDownloadStageName(filepath.Base(stage)) {
			return fmt.Errorf("temporary restore stage = %q, want an Elytra stage", stage)
		}
		root := filepath.Dir(stage)
		if parent := filepath.Dir(root); parent != downloadTemp || !strings.HasPrefix(filepath.Base(root), downloadStagingRootPrefix) {
			return fmt.Errorf("temporary restore root = %q, want an identity-scoped root beneath %q", root, downloadTemp)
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
	require.False(t, repository.tarStreamCalled, "stable downloads must not use the experimental raw tar stream")
	assertNoOwnedDownloadStages(t, downloadTemp)
}

func TestPreparedDownloadSurvivesRepositoryCloseUntilDeliveryCompletes(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	repository := &closeObservingRestoreRepository{restoreRepositoryStub: &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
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
		return os.Symlink("proof.txt", filepath.Join(target, "proof-link"))
	}}}
	backup := newRestoreBackupForTest(repository)

	prepared, err := backup.PrepareDownload(context.Background())
	require.NoError(t, err)
	stageDir := prepared.stageDir
	require.DirExists(t, stageDir)
	require.False(t, repository.closeCalled)

	require.NoError(t, backup.Close())
	require.True(t, repository.closeCalled)
	require.Nil(t, backup.repository)

	var archive bytes.Buffer
	require.NoError(t, prepared.WriteTarGz(context.Background(), &archive), "delivery must not access the closed repository")
	assertDiskBackedTarGzContents(t, archive.Bytes())
	require.DirExists(t, stageDir, "staging must remain reserved through client delivery")

	require.NoError(t, prepared.Close())
	require.NoError(t, prepared.Close(), "prepared download cleanup must be idempotent")
	require.NoDirExists(t, stageDir)
	require.ErrorContains(t, prepared.WriteTarGz(context.Background(), io.Discard), "closed")
	assertNoOwnedDownloadStages(t, downloadTemp)
}

func TestStreamDownloadTarGzUsesRawRusticTarWithoutStaging(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	repository := &restoreRepositoryStub{tarStream: func(_ context.Context, target string, writer io.Writer) error {
		require.Equal(t, strings.Repeat("a", 64)+":/srv/server-1", target)
		tarWriter := tar.NewWriter(writer)
		contents := []byte("direct stream proof")
		require.NoError(t, tarWriter.WriteHeader(&tar.Header{Name: "proof.txt", Mode: 0o600, Size: int64(len(contents))}))
		_, err := tarWriter.Write(contents)
		require.NoError(t, err)
		return tarWriter.Close()
	}}
	backup := newRestoreBackupForTest(repository)

	var archive bytes.Buffer
	require.NoError(t, backup.StreamDownloadTarGz(context.Background(), &archive))
	require.True(t, repository.tarStreamCalled)
	require.False(t, repository.streamCalled, "experimental downloads must request raw tar, not Rustic's single-threaded targz")
	require.False(t, repository.restoreCalled, "experimental downloads must not restore a staging tree")

	gzipReader, err := gzip.NewReader(bytes.NewReader(archive.Bytes()))
	require.NoError(t, err)
	tarReader := tar.NewReader(gzipReader)
	header, err := tarReader.Next()
	require.NoError(t, err)
	require.Equal(t, "proof.txt", header.Name)
	contents, err := io.ReadAll(tarReader)
	require.NoError(t, err)
	require.Equal(t, []byte("direct stream proof"), contents)
	require.NoError(t, gzipReader.Close())
	entries, err := os.ReadDir(downloadTemp)
	require.NoError(t, err)
	require.Empty(t, entries, "direct streaming must not materialize a restore or archive")
}

func TestStreamDownloadTarGzProducesBytesBeforeRusticCompletes(t *testing.T) {
	setDownloadTempDirectory(t)
	release := make(chan struct{})
	repository := &restoreRepositoryStub{tarStream: func(ctx context.Context, _ string, writer io.Writer) error {
		payload := bytes.Repeat([]byte("streaming-data-0123456789"), 128*1024)
		if _, err := writer.Write(payload); err != nil {
			return err
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()
	done := make(chan error, 1)
	go func() { done <- backup.StreamDownloadTarGz(context.Background(), writer) }()

	select {
	case <-writer.first:
	case err := <-done:
		t.Fatalf("experimental stream completed before Rustic was released: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("experimental stream did not produce bytes while Rustic was running")
	}
	close(release)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("experimental stream did not finish")
	}
}

func TestStreamDownloadTarGzCancellationKillsRustic(t *testing.T) {
	setDownloadTempDirectory(t)
	pidFile := filepath.Join(t.TempDir(), "rustic-stream.pid")
	repository := &restoreRepositoryStub{tarStream: func(ctx context.Context, _ string, writer io.Writer) error {
		cmd := downloadCommand(ctx, `
			dd if=/dev/zero bs=1048576 count=10 2>/dev/null
			echo $$ > "$PID_FILE"
			exec sleep 30
		`, "PID_FILE="+pidFile)
		return streamRusticCommand(ctx, cmd, writer)
	}}
	backup := newRestoreBackupForTest(repository)
	writer := newObservingWriter()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- backup.StreamDownloadTarGz(ctx, writer) }()

	select {
	case <-writer.first:
	case <-time.After(3 * time.Second):
		t.Fatal("experimental stream did not start")
	}
	var pid int
	require.Eventually(t, func() bool {
		value, err := os.ReadFile(pidFile)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(value)))
		return err == nil && pid > 0
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("experimental Rustic process survived cancellation")
	}
	require.Eventually(t, func() bool { return syscall.Kill(pid, 0) == syscall.ESRCH }, 2*time.Second, 10*time.Millisecond)
}

func TestStreamDownloadTarGzPropagatesRusticAndCompressionFailures(t *testing.T) {
	setDownloadTempDirectory(t)
	streamErr := stderrors.New("sanitized rustic stream failure")
	writeErr := stderrors.New("client disconnected")
	repository := &restoreRepositoryStub{tarStream: func(_ context.Context, _ string, writer io.Writer) error {
		_, _ = writer.Write(bytes.Repeat([]byte("x"), 2<<20))
		return streamErr
	}}
	backup := newRestoreBackupForTest(repository)

	err := backup.StreamDownloadTarGz(context.Background(), errorWriter{err: writeErr})
	require.ErrorIs(t, err, streamErr)
	require.ErrorIs(t, err, writeErr)
}

func TestStreamDownloadTarGzDoesNotFlushBufferedFooterAfterRusticFailure(t *testing.T) {
	setDownloadTempDirectory(t)
	streamErr := stderrors.New("rustic raw tar failed")
	payload := make([]byte, 512*1024)
	_, err := rand.New(rand.NewSource(1)).Read(payload)
	require.NoError(t, err)
	repository := &restoreRepositoryStub{tarStream: func(_ context.Context, _ string, writer io.Writer) error {
		_, err := writer.Write(payload)
		require.NoError(t, err)
		return streamErr
	}}
	backup := newRestoreBackupForTest(repository)
	var compressed bytes.Buffer

	err = backup.StreamDownloadTarGz(context.Background(), &compressed)
	require.ErrorIs(t, err, streamErr)
	require.Less(t, compressed.Len(), experimentalEquivalentPreflightBytes,
		"known failure flushed enough buffered output to cross the HTTP preflight")
}

func TestStreamDownloadTarGzCommittedFailureHasNoCleanGzipFooter(t *testing.T) {
	setDownloadTempDirectory(t)
	streamErr := stderrors.New("rustic failed after output")
	payload := make([]byte, 4*1024*1024)
	_, err := rand.New(rand.NewSource(2)).Read(payload)
	require.NoError(t, err)
	target := newThresholdObservingWriter(experimentalEquivalentPreflightBytes)
	repository := &restoreRepositoryStub{tarStream: func(_ context.Context, _ string, writer io.Writer) error {
		_, err := writer.Write(payload)
		if err != nil {
			return err
		}
		select {
		case <-target.reached:
		case <-time.After(3 * time.Second):
			return stderrors.New("compressed output did not cross preflight boundary")
		}
		return streamErr
	}}
	backup := newRestoreBackupForTest(repository)

	err = backup.StreamDownloadTarGz(context.Background(), target)
	require.ErrorIs(t, err, streamErr)
	compressed := target.Bytes()
	require.Greater(t, len(compressed), experimentalEquivalentPreflightBytes,
		"fixture did not cross the HTTP preflight boundary")
	gzipReader, gzipErr := gzip.NewReader(bytes.NewReader(compressed))
	require.NoError(t, gzipErr)
	_, readErr := io.ReadAll(gzipReader)
	require.Error(t, readErr, "known-truncated stream must not have a clean gzip footer")
}

func TestStreamDownloadTarGzCancellationBeforeCloseDoesNotPublishFooter(t *testing.T) {
	setDownloadTempDirectory(t)
	payload := make([]byte, 4*1024*1024)
	_, err := rand.New(rand.NewSource(3)).Read(payload)
	require.NoError(t, err)
	target := newThresholdObservingWriter(experimentalEquivalentPreflightBytes)
	ctx, cancel := context.WithCancel(context.Background())
	repository := &restoreRepositoryStub{tarStream: func(_ context.Context, _ string, writer io.Writer) error {
		if _, err := writer.Write(payload); err != nil {
			return err
		}
		select {
		case <-target.reached:
		case <-time.After(3 * time.Second):
			return stderrors.New("compressed output did not cross preflight boundary")
		}
		cancel()
		return nil
	}}
	backup := newRestoreBackupForTest(repository)

	err = backup.StreamDownloadTarGz(ctx, target)
	require.ErrorIs(t, err, context.Canceled)
	compressed := target.Bytes()
	require.Greater(t, len(compressed), experimentalEquivalentPreflightBytes)
	gzipReader, gzipErr := gzip.NewReader(bytes.NewReader(compressed))
	require.NoError(t, gzipErr)
	_, readErr := io.ReadAll(gzipReader)
	require.Error(t, readErr, "canceled stream must not receive a clean gzip footer")
}

func TestBackupCompressionOutputGateNormalizesShortWrites(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	gate := &backupCompressionOutputGate{ctx: ctx, cancel: cancel, target: shortRusticGateWriter{}}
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
	target := &blockingRusticGateWriter{started: make(chan struct{}), release: make(chan struct{})}
	gate := &backupCompressionOutputGate{target: target}
	writeDone := make(chan error, 1)
	go func() {
		_, err := gate.Write([]byte("in-flight"))
		writeDone <- err
	}()
	<-target.started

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
	close(target.release)
	require.NoError(t, <-writeDone)
	select {
	case <-discardDone:
	case <-time.After(time.Second):
		t.Fatal("Discard did not finish after the in-flight write")
	}

	written, err := gate.Write([]byte("suppressed"))
	require.NoError(t, err)
	require.Equal(t, len("suppressed"), written)
	require.Equal(t, 1, target.WriteCount(), "discarded output reached the target")
}

func TestStreamDownloadTarGzWriterFailureCancelsAndReapsRusticWithoutBlockingPgzipClose(t *testing.T) {
	setDownloadTempDirectory(t)
	pidFile := filepath.Join(t.TempDir(), "rustic-writer-failure.pid")
	writeErr := stderrors.New("client disconnected after stream commit")
	target := &failOnWriteCallWriter{failOn: 3, writeErr: writeErr}
	repository := &restoreRepositoryStub{tarStream: func(ctx context.Context, _ string, writer io.Writer) error {
		cmd := downloadCommand(ctx, `
			echo $$ > "$PID_FILE"
			dd if=/dev/urandom bs=1048576 count=32 2>/dev/null
			exec sleep 30
		`, "PID_FILE="+pidFile)
		return streamRusticCommand(ctx, cmd, writer)
	}}
	backup := newRestoreBackupForTest(repository)
	done := make(chan error, 1)
	go func() { done <- backup.StreamDownloadTarGz(context.Background(), target) }()

	var pid int
	require.Eventually(t, func() bool {
		value, err := os.ReadFile(pidFile)
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(value)))
		return err == nil && pid > 0
	}, 2*time.Second, 10*time.Millisecond)
	select {
	case err := <-done:
		require.ErrorIs(t, err, writeErr)
	case <-time.After(5 * time.Second):
		t.Fatal("downstream failure did not cancel Rustic and drain pgzip workers")
	}
	require.Greater(t, target.Written(), experimentalEquivalentPreflightBytes,
		"fixture failed before the HTTP stream would be committed")
	require.Eventually(t, func() bool { return syscall.Kill(pid, 0) == syscall.ESRCH }, 2*time.Second, 10*time.Millisecond,
		"Rustic process was not killed and reaped after client disconnect")
}

func TestStreamDownloadTarGzValidatesBeforeRepositoryAccess(t *testing.T) {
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
			require.Error(t, backup.StreamDownloadTarGz(context.Background(), io.Discard))
			require.False(t, repository.tarStreamCalled)
			require.False(t, repository.restoreCalled)
		})
	}

	repository := &restoreRepositoryStub{}
	backup := newRestoreBackupForTest(repository)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, backup.StreamDownloadTarGz(ctx, io.Discard), context.Canceled)
	require.False(t, repository.tarStreamCalled)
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
	assertNoOwnedDownloadStages(t, downloadTemp)
}

func TestDownloadTarGzLargeWriterFailureDrainsCompressionAndCleansStaging(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	payload := make([]byte, 16*1024*1024)
	_, err := rand.New(rand.NewSource(4)).Read(payload)
	require.NoError(t, err)
	repository := &restoreRepositoryStub{restore: func(_ context.Context, _, target, _ string) error {
		return os.WriteFile(filepath.Join(target, "large.bin"), payload, 0o600)
	}}
	backup := newRestoreBackupForTest(repository)
	writeErr := stderrors.New("staged client disconnected")
	target := &failOnWriteCallWriter{failOn: 3, writeErr: writeErr}
	done := make(chan error, 1)
	go func() { done <- backup.DownloadTarGz(context.Background(), target) }()

	select {
	case err := <-done:
		require.ErrorIs(t, err, writeErr)
	case <-time.After(5 * time.Second):
		t.Fatal("stable download did not drain pgzip after downstream failure")
	}
	require.Greater(t, target.Written(), experimentalEquivalentPreflightBytes)
	assertNoOwnedDownloadStages(t, downloadTemp)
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
	require.Contains(t, err.Error(), "rustic archive stream exit error")
	require.NotContains(t, err.Error(), secret)
	require.Less(t, len(err.Error()), 512, "bounded stderr must not be returned in the error")
}

func TestStreamRusticCommandReturnsActionableSanitizedFailure(t *testing.T) {
	const secret = "credential-that-must-stay-private"
	tests := []struct {
		name       string
		diagnostic string
		want       string
	}{
		{name: "authorization", diagnostic: "AccessDenied " + secret, want: "repository authentication or authorization failed"},
		{name: "transport", diagnostic: "connection reset by peer " + secret, want: "repository transport failed or timed out"},
		{name: "missing pack", diagnostic: "pack abcdef01 not found " + secret, want: "missing pack file referenced by index"},
		{name: "integrity", diagnostic: "pack abcdef01 verification failed " + secret, want: "repository data pack failed integrity verification"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cmd := downloadCommand(context.Background(), `printf '%s' "$DIAGNOSTIC" >&2; exit 1`, "DIAGNOSTIC="+tc.diagnostic)
			err := streamRusticCommand(context.Background(), cmd, io.Discard)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), secret)
		})
	}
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

func TestDownloadTarGzCalculatesHistoricalRestoreSizeBeforeRepositoryAccess(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	type contextKey struct{}
	ctx := context.WithValue(context.Background(), contextKey{}, "metadata-context")
	repository := &metadataRestoreRepositoryStub{
		restoreRepositoryStub: &restoreRepositoryStub{},
		metadata: func(gotCtx context.Context, snapshotID, sourcePath string) (int64, int64, error) {
			require.Equal(t, "metadata-context", gotCtx.Value(contextKey{}))
			require.Equal(t, strings.Repeat("a", 64), snapshotID)
			require.Equal(t, "/srv/server-1", sourcePath)
			return 512 * 1024, 10, nil
		},
	}
	backup := newRestoreBackupForTest(repository)
	backup.snapshot.RestoreMetadataKnown = false

	require.NoError(t, backup.DownloadTarGz(ctx, io.Discard))
	require.True(t, repository.metadataCalled)
	require.True(t, repository.restoreCalled)
	assertNoOwnedDownloadStages(t, downloadTemp)
}

func TestDownloadTarGzFailsClosedWhenHistoricalMetadataScanFails(t *testing.T) {
	downloadTemp := setDownloadTempDirectory(t)
	repository := &metadataRestoreRepositoryStub{
		restoreRepositoryStub: &restoreRepositoryStub{},
		metadata: func(context.Context, string, string) (int64, int64, error) {
			return 0, 0, stderrors.New("repository tree is unreadable")
		},
	}
	backup := newRestoreBackupForTest(repository)
	backup.snapshot.RestoreMetadataKnown = false

	err := backup.DownloadTarGz(context.Background(), io.Discard)
	require.ErrorContains(t, err, "run an integrity check and retry")
	require.True(t, repository.metadataCalled)
	require.False(t, repository.restoreCalled)
	entries, readErr := os.ReadDir(downloadTemp)
	require.NoError(t, readErr)
	require.Empty(t, entries)
}

func TestDownloadTarGzDoesNotScanWhenSummaryTotalsAreComplete(t *testing.T) {
	setDownloadTempDirectory(t)
	repository := &metadataRestoreRepositoryStub{restoreRepositoryStub: &restoreRepositoryStub{}}
	backup := newRestoreBackupForTest(repository)

	require.NoError(t, backup.DownloadTarGz(context.Background(), io.Discard))
	require.False(t, repository.metadataCalled)
	require.True(t, repository.restoreCalled)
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
	assertNoOwnedDownloadStages(t, downloadTemp)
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

func TestRusticDumpTarArgsUseNativeRawTarArchive(t *testing.T) {
	target := fmt.Sprintf("%s:/srv/server-1", strings.Repeat("a", 64))
	require.Equal(t, []string{"--no-progress", "dump", "--archive", "tar", target}, rusticDumpTarArgs(target))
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

func TestBackupDownloadCompressionLevelHonorsConfiguration(t *testing.T) {
	tests := map[string]int{
		"none":             pgzip.NoCompression,
		"best_compression": pgzip.BestCompression,
		"best_speed":       pgzip.BestSpeed,
		"unknown":          pgzip.BestSpeed,
		"":                 pgzip.BestSpeed,
	}
	for configured, expected := range tests {
		t.Run(configured, func(t *testing.T) {
			require.Equal(t, expected, backupDownloadCompressionLevel(configured))
		})
	}
}

func TestBackupDownloadCompressionConcurrencyIsBounded(t *testing.T) {
	tests := map[int]int{-1: 1, 0: 1, 1: 1, 4: 4, 8: 8, 32: 8}
	for maxProcs, expected := range tests {
		require.Equal(t, expected, backupDownloadCompressionConcurrency(maxProcs))
	}
}
