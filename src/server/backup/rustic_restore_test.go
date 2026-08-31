package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

type restoreRepositoryStub struct {
	restoreCalled   bool
	restore         func(context.Context, string, string, string) error
	streamCalled    bool
	streamTarget    string
	stream          func(context.Context, string, io.Writer) error
	tarStreamCalled bool
	tarStreamTarget string
	tarStream       func(context.Context, string, io.Writer) error
}

func (r *restoreRepositoryStub) Initialize(context.Context) error { return nil }
func (r *restoreRepositoryStub) Exists(context.Context) (bool, error) {
	return true, nil
}
func (r *restoreRepositoryStub) Info(context.Context) (*RepositoryInfo, error) {
	return &RepositoryInfo{}, nil
}
func (r *restoreRepositoryStub) CreateSnapshot(context.Context, string, map[string]string, string) (*Snapshot, error) {
	return nil, nil
}
func (r *restoreRepositoryStub) GetSnapshot(context.Context, string) (*Snapshot, error) {
	return nil, nil
}
func (r *restoreRepositoryStub) ListSnapshots(context.Context, map[string]string) ([]*Snapshot, error) {
	return nil, nil
}
func (r *restoreRepositoryStub) DeleteSnapshot(context.Context, string) error { return nil }
func (r *restoreRepositoryStub) DeleteSnapshots(context.Context, []string) error {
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
	r.streamTarget = target
	if r.stream != nil {
		return r.stream(ctx, target, writer)
	}
	return nil
}
func (r *restoreRepositoryStub) streamSnapshotTar(ctx context.Context, target string, writer io.Writer) error {
	r.tarStreamCalled = true
	r.tarStreamTarget = target
	if r.tarStream != nil {
		return r.tarStream(ctx, target, writer)
	}
	return nil
}
func (r *restoreRepositoryStub) GetRepositorySize(context.Context) (int64, error) {
	return 0, nil
}
func (r *restoreRepositoryStub) GetSnapshotSizes(context.Context) (map[string]int64, error) {
	return nil, nil
}
func (r *restoreRepositoryStub) Destroy(context.Context) error { return nil }
func (r *restoreRepositoryStub) Check(context.Context, CheckOptions) (*CheckResult, error) {
	return &CheckResult{OK: true}, nil
}
func (r *restoreRepositoryStub) Prune(context.Context) error { return nil }
func (r *restoreRepositoryStub) Close() error                { return nil }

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

func streamTestTarGz(writer io.Writer, headers ...*tar.Header) error {
	gz := gzip.NewWriter(writer)
	tw := tar.NewWriter(gz)
	for _, h := range headers {
		if err := tw.WriteHeader(h); err != nil {
			return err
		}
		if h.Typeflag == tar.TypeReg && h.Size > 0 {
			if _, err := io.CopyN(tw, strings.NewReader(strings.Repeat("x", int(h.Size))), h.Size); err != nil {
				return err
			}
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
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

	require.Error(t, b.RestoreToDirectory(context.Background(), target, restoreBudgetForTest(t, target, 0)))
	require.False(t, repository.streamCalled)
}

func TestRestoreToDirectoryRejectsSpecialFileFromSnapshot(t *testing.T) {
	repository := &restoreRepositoryStub{stream: func(_ context.Context, _ string, writer io.Writer) error {
		return streamTestTarGz(writer, &tar.Header{Name: "pipe", Typeflag: tar.TypeFifo, Mode: 0o600})
	}}
	b := newRestoreBackupForTest(repository)
	target := t.TempDir()

	require.Error(t, b.RestoreToDirectory(context.Background(), target, restoreBudgetForTest(t, target, 0)))
	require.True(t, repository.streamCalled)
}

func TestRestoreToDirectoryCancelsAndWaitsForRejectedProducer(t *testing.T) {
	producerDone := make(chan struct{})
	repository := &restoreRepositoryStub{stream: func(ctx context.Context, _ string, writer io.Writer) error {
		defer close(producerDone)
		gz := gzip.NewWriter(writer)
		tw := tar.NewWriter(gz)
		if err := tw.WriteHeader(&tar.Header{Name: "../escape", Typeflag: tar.TypeReg, Size: 1, Mode: 0o600}); err != nil {
			return err
		}
		if err := gz.Flush(); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	b := newRestoreBackupForTest(repository)
	target := t.TempDir()

	err := b.RestoreToDirectory(context.Background(), target, restoreBudgetForTest(t, target, 0))
	require.ErrorContains(t, err, "unsafe restore archive path")
	select {
	case <-producerDone:
	default:
		t.Fatal("restore returned before the rejected archive producer was canceled and reaped")
	}
	require.NoFileExists(t, filepath.Join(filepath.Dir(target), "escape"))
}

func TestRestoreToDirectoryBudgetFailureCancelsAndWaitsForProducer(t *testing.T) {
	producerDone := make(chan struct{})
	repository := &restoreRepositoryStub{stream: func(ctx context.Context, _ string, writer io.Writer) error {
		defer close(producerDone)
		gz := gzip.NewWriter(writer)
		tw := tar.NewWriter(gz)
		if err := tw.WriteHeader(&tar.Header{Name: "too-large", Typeflag: tar.TypeReg, Size: 2, Mode: 0o600}); err != nil {
			return err
		}
		if err := gz.Flush(); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}}
	b := newRestoreBackupForTest(repository)
	target := t.TempDir()

	err := b.RestoreToDirectory(context.Background(), target, restoreBudgetForTest(t, target, 1))
	require.ErrorContains(t, err, "maximum allowed logical size")
	select {
	case <-producerDone:
	default:
		t.Fatal("restore returned before the over-budget archive producer was canceled and reaped")
	}
	require.NoFileExists(t, filepath.Join(target, "too-large"))
}

func TestValidateSnapshotForRestoreChecksIdentity(t *testing.T) {
	b := newRestoreBackupForTest(&restoreRepositoryStub{})
	require.NoError(t, b.ValidateSnapshotForRestore("server-1", "backup-1", strings.Repeat("a", 64)))
	legacyUUID := "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
	b.snapshot.BackupUUID = legacyUUID
	b.snapshot.Tags["backup_uuid"] = legacyUUID
	require.NoError(t, b.ValidateSnapshotForRestore("server-1", legacyUUID, legacyUUID))
	require.Error(t, b.ValidateSnapshotForRestore("server-2", "backup-1", strings.Repeat("a", 64)))
	require.Error(t, b.ValidateSnapshotForRestore("server-1", "backup-2", strings.Repeat("a", 64)))
	require.Error(t, b.ValidateSnapshotForRestore("server-1", "backup-1", strings.Repeat("b", 64)))
}

func TestLegacySnapshotIdentifierRequiresCanonicalUUIDShape(t *testing.T) {
	require.True(t, isValidSnapshotID("cccccccc-cccc-4ccc-8ccc-cccccccccccc"))
	require.False(t, isValidSnapshotID("CCCCCCCC-CCCC-4CCC-8CCC-CCCCCCCCCCCC"))
	require.False(t, isValidSnapshotID("notvalid-notv-notv-notv-notvaliduuid"))
	require.True(t, isValidSnapshotID(strings.Repeat("a", 8)))
	require.True(t, isValidSnapshotID(strings.Repeat("a", 64)))
}
