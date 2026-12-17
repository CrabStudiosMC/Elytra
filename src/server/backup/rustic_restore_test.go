package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

// Embedded methods deliberately fail on unexpected repository operations.
type restoreRepositoryStub struct {
	Repository
	restore                             func(context.Context, string, string, string) error
	stream                              func(context.Context, string, io.Writer) error
	restoreCalled, streamCalled, closed bool
}

func (r *restoreRepositoryStub) Close() error {
	r.closed = true
	return nil
}

func (r *restoreRepositoryStub) RestoreSnapshot(ctx context.Context, snapshotID, targetPath, sourcePath string) error {
	r.restoreCalled = true
	if r.restore != nil {
		return r.restore(ctx, snapshotID, targetPath, sourcePath)
	}
	return nil
}

func (r *restoreRepositoryStub) streamSnapshotTarGz(ctx context.Context, target string, writer io.Writer) error {
	r.streamCalled = true
	if r.stream != nil {
		return r.stream(ctx, target, writer)
	}
	return nil
}

func newRestoreBackupForTest(repository Repository) *RusticBackup {
	return &RusticBackup{
		repository: repository,
		snapshot: &Snapshot{
			ID:                   strings.Repeat("a", 64),
			BackupUUID:           "backup-1",
			RestoreBytes:         512 * 1024,
			RestoreEntries:       10,
			RestoreMetadataKnown: true,
			Tags: map[string]string{
				"server_uuid": "server-1",
			},
			Paths: []string{"/srv/server-1"},
		},
	}
}

func restoreBudgetForTest(t *testing.T, target string, quota int64) *serverfs.RestoreBudget {
	t.Helper()
	budget, err := serverfs.NewRestoreBudget(target, quota)
	require.NoError(t, err)
	return budget
}

func TestRestoreToDirectoryUsesCallerContextBeforeRepositoryAccess(t *testing.T) {
	repository := &restoreRepositoryStub{}
	b := newRestoreBackupForTest(repository)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	target := t.TempDir()
	err := b.RestoreToDirectory(ctx, target, restoreBudgetForTest(t, target, 0))
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, repository.streamCalled)
}

func TestRestoreToDirectoryRequiresCleanTarget(t *testing.T) {
	repository := &restoreRepositoryStub{}
	b := newRestoreBackupForTest(repository)
	target := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(target, "existing"), []byte("live"), 0o600))

	require.ErrorContains(t, b.RestoreToDirectory(t.Context(), target, restoreBudgetForTest(t, target, 0)), "must be empty")
	require.False(t, repository.streamCalled)
}

func TestRestoreToDirectoryWaitsForRejectedProducer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header tar.Header
		quota  int64
		want   string
	}{
		{"unsafe path", tar.Header{Name: "../escape", Typeflag: tar.TypeReg, Size: 1}, 0, "unsafe restore archive path"},
		{"special file", tar.Header{Name: "pipe", Typeflag: tar.TypeFifo}, 0, "unsafe special entry"},
		{"over budget", tar.Header{Name: "too-large", Typeflag: tar.TypeReg, Size: 2}, 1, "maximum allowed logical size"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producerDone := make(chan struct{})
			repo := &restoreRepositoryStub{stream: func(ctx context.Context, _ string, w io.Writer) error {
				defer close(producerDone)
				gz := gzip.NewWriter(w)
				if err := tar.NewWriter(gz).WriteHeader(&tc.header); err != nil {
					return err
				}
				if err := gz.Flush(); err != nil {
					return err
				}
				// Simulate a producer waiting for additional packs, blocked outside the pipe.
				<-ctx.Done()
				return ctx.Err()
			}}
			target := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			err := newRestoreBackupForTest(repo).RestoreToDirectory(ctx, target, restoreBudgetForTest(t, target, tc.quota))
			require.ErrorContains(t, err, tc.want)
			require.NoError(t, ctx.Err(), "the extractor must cancel its own producer")
			select {
			case <-producerDone:
			default:
				t.Fatal("restore returned before the rejected producer stopped")
			}
			require.NoFileExists(t, filepath.Join(target, tc.header.Name))
		})
	}
}

func TestValidateSnapshotForRestoreChecksIdentity(t *testing.T) {
	b := newRestoreBackupForTest(&restoreRepositoryStub{})
	id := b.snapshot.ID
	require.NoError(t, b.ValidateSnapshotForRestore("server-1", "backup-1", id))
	require.ErrorContains(t, b.ValidateSnapshotForRestore("server-2", "backup-1", id), "different server")
	require.ErrorContains(t, b.ValidateSnapshotForRestore("server-1", "backup-2", id), "different backup")
	require.ErrorContains(t, b.ValidateSnapshotForRestore("server-1", "backup-1", strings.Repeat("b", 64)), "different snapshot")

	legacy := uuid.NewString()
	b.snapshot.BackupUUID, b.snapshot.Tags["backup_uuid"] = legacy, legacy
	require.NoError(t, b.ValidateSnapshotForRestore("server-1", legacy, legacy))
}

func TestSnapshotInfoRestoreMetadataPresence(t *testing.T) {
	for _, tc := range []struct {
		name, metadata         string
		known                  bool
		size, entries, display int64
	}{
		{"complete", `{"summary":{"data_added":123,"total_bytes_processed":456,"total_files_processed":7,"total_dirs_processed":8}}`, true, 456, 15, 123},
		{"partial", `{"summary":{"data_added":99,"total_bytes_processed":0,"total_files_processed":0}}`, false, 0, 0, 99},
		{"missing", `{}`, false, 0, 0, 1024},
		{"zero bytes", `{"summary":{"data_added":0,"total_bytes_processed":0,"total_files_processed":2,"total_dirs_processed":1}}`, true, 0, 3, 1024},
		{"empty", `{"summary":{"total_bytes_processed":0,"total_files_processed":0,"total_dirs_processed":0}}`, true, 0, 0, 1024},
		{"negative", `{"summary":{"total_bytes_processed":-1,"total_files_processed":0,"total_dirs_processed":0}}`, false, 0, 0, 1024},
		{"overflow", `{"summary":{"total_bytes_processed":0,"total_files_processed":9223372036854775807,"total_dirs_processed":1}}`, false, 0, 0, 1024},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var info SnapshotInfo
			require.NoError(t, json.Unmarshal([]byte(tc.metadata), &info))
			snapshot := snapshotFromInfo(info)
			require.Equal(t, tc.known, snapshot.RestoreMetadataKnown)
			require.Equal(t, tc.size, snapshot.RestoreBytes)
			require.Equal(t, tc.entries, snapshot.RestoreEntries)
			require.Equal(t, tc.display, snapshot.Size)
		})
	}
}

type restoreCommandStub struct {
	Repository
	cmd  *exec.Cmd
	args []string
}

func (r *restoreCommandStub) buildCommand(_ context.Context, args ...string) (*exec.Cmd, error) {
	r.args = args
	return r.cmd, nil
}

func TestRunRusticSnapshotSummaryStreamsListingAndUsesFinalLine(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `printf '%s\n' 'total: 999 dirs, 999 files, 999 bytes' 'nested' 'nested/file' 'total: 1 dirs, 2 files, 3 bytes'`)
	repo := &restoreCommandStub{cmd: cmd}
	id := strings.Repeat("a", 64)
	bytes, entries, err := readSnapshotRestoreMetadata(t.Context(), repo, id, "/srv/server")
	require.Equal(t, []string{"--no-progress", "ls", "--summary", "--recursive", id + ":/srv/server"}, repo.args)
	require.NoError(t, err)
	require.Equal(t, int64(3), bytes)
	require.Equal(t, int64(3), entries)
}

func TestRunRusticSnapshotSummaryRejectsMissingSummary(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `printf '%s\n' 'one/file' 'another/file'`)
	_, _, err := runRusticSnapshotSummary(context.Background(), cmd)
	require.ErrorContains(t, err, "valid final summary")
}

func TestRunRusticSnapshotSummaryBoundsIndividualListingLines(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `awk 'BEGIN { for (i = 0; i < 1048577; i++) printf "x"; print ""; print "total: 0 dirs, 0 files, 0 bytes" }'`)
	_, _, err := runRusticSnapshotSummary(context.Background(), cmd)
	require.ErrorContains(t, err, "safe line limit")
}

func TestRunRusticSnapshotSummaryHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `exec sleep 30`)
	_, _, err := runRusticSnapshotSummary(ctx, cmd)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestStreamRusticCommandCancellationReapsProcess(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `printf started; exec sleep 30`)
	repo := &restoreCommandStub{cmd: cmd}
	target := strings.Repeat("a", 64) + ":/srv/server-1"
	done := make(chan error, 1)
	go func() {
		done <- streamRepositoryArchive(ctx, repo, target, backupArchiveWriterFunc(func(p []byte) (int, error) {
			cancel()
			return len(p), nil
		}))
	}()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []string{"--no-progress", "dump", "--archive", "targz", target}, repo.args)
		require.NotNil(t, cmd.ProcessState, "Rustic must be reaped before returning")
		require.False(t, cmd.ProcessState.Success())
	case <-time.After(3 * time.Second):
		t.Fatal("Rustic survived request cancellation")
	}
}

func TestStreamRusticCommandRedactsDiagnostics(t *testing.T) {
	secret := uuid.NewString()
	for _, tc := range []struct{ name, diagnostic, want string }{
		{"long output", strings.Repeat("x", rusticDumpStderrLimit*2), "rustic archive stream exit error"},
		{"authorisation", "AccessDenied", "repository authentication or authorization failed"},
		{"transport", "connection reset by peer", "repository transport failed or timed out"},
		{"missing pack", "pack abcdef01 not found", "missing pack file referenced by index"},
		{"integrity", "pack abcdef01 verification failed", "repository data pack failed integrity verification"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), "/bin/sh", "-c", `printf '%s' "$1" >&2; exit 1`, "sh", secret+" "+tc.diagnostic)
			err := streamRusticCommand(t.Context(), cmd, io.Discard)
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), secret)
			require.Less(t, len(err.Error()), 512)
		})
	}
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
