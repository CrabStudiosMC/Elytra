package backup

import (
	"context"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"emperror.dev/errors"
	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/server/filesystem"
)

const (
	downloadEntrySpaceAllowance int64 = 4096
	minimumDownloadRestoreSpace int64 = 1024 * 1024
)

// PreparedRusticDownload owns a fully restored, private staging tree that can
// be archived without any further access to the Rustic repository. Callers
// must close it after WriteDownload returns so the staging tree, host-space
// reservation, and staging ownership lease are released.
//
// Keeping this ownership separate from RusticBackup lets the HTTP layer close
// the repository and release its per-server repository lease before a slow
// client starts consuming the tar.gz stream.
type PreparedRusticDownload struct {
	mu                  sync.Mutex
	sourceDir           string
	fileName            string
	stagingRoot         string
	stageDir            string
	releaseReservation  func()
	releaseStagingLease func()
	logger              *log.Entry
	closed              bool
	cleanupErr          error
}

// CanDownload returns true if this backup can be downloaded as a tar.gz
func (r *RusticBackup) CanDownload() bool {
	return r.snapshot != nil && r.snapshot.ID != ""
}

// PrepareDownload stages snapshot-relative paths in a private directory.
// An empty selection stages the full snapshot. The resulting download no
// longer needs the Rustic repository.
// This intentionally uses Rustic's restore command instead of its dump stream:
// restore has proven to be the more reliable compatibility path for
// repositories created by older Rustic builds.
//
// After preparation, the caller may close the repository and release its
// lease. Keep the returned download open until WriteDownload finishes.
func (r *RusticBackup) PrepareDownload(ctx context.Context, selection []string) (*PreparedRusticDownload, error) {
	if !r.CanDownload() {
		return nil, errors.New("backup cannot be downloaded")
	}
	if ctx == nil {
		return nil, errors.New("download context is required")
	}
	if r.repository == nil {
		return nil, errors.New("backup repository is closed")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(r.snapshot.Paths) != 1 {
		return nil, errors.New("snapshot does not contain exactly one source path")
	}

	// Apply the same strict metadata validation used by the streaming restore
	// path before creating anything or invoking Rustic.
	if _, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0]); err != nil {
		return nil, err
	}

	sources, err := r.downloadSources(ctx, selection)
	if err != nil {
		return nil, err
	}
	restoreBytes, restoreEntries, err := r.resolveDownloadRestoreReservation(ctx, sources)
	if err != nil {
		return nil, err
	}
	prepared, err := r.newDownloadStage(restoreBytes, restoreEntries)
	if err != nil {
		return nil, err
	}
	for _, item := range sources {
		if err := r.stageDownload(ctx, prepared.sourceDir, item); err != nil {
			_ = prepared.Close()
			return nil, errors.Wrap(err, "failed to restore snapshot for download")
		}
	}
	if len(selection) == 1 && sources[0].entry.Type == "file" {
		prepared.fileName = sources[0].relative
	}
	return prepared, nil
}

// A successful allocation transfers both leases to PreparedRusticDownload.Close.
func (r *RusticBackup) newDownloadStage(restoreBytes int64, restoreEntries uint64) (*PreparedRusticDownload, error) {
	releaseStagingLease := acquireDownloadStagingLease()
	stagingRoot, stagingOwner, err := prepareDownloadStagingRoot()
	if err != nil {
		releaseStagingLease()
		return nil, errors.Wrap(err, "failed to prepare backup download staging directory")
	}
	releaseReservation, err := filesystem.ReserveRestoreSpace(stagingRoot, restoreBytes, restoreEntries)
	if err != nil {
		releaseStagingLease()
		return nil, errors.Wrap(err, "cannot stage backup download")
	}
	stageDir, tempDir, err := createDownloadStage(stagingRoot, stagingOwner)
	if err != nil {
		releaseReservation()
		releaseStagingLease()
		return nil, errors.Wrap(err, "failed to create temporary backup restore directory")
	}
	prepared := &PreparedRusticDownload{
		sourceDir:           tempDir,
		stagingRoot:         stagingRoot,
		stageDir:            stageDir,
		releaseReservation:  releaseReservation,
		releaseStagingLease: releaseStagingLease,
		logger:              r.log(),
	}
	runtime.SetFinalizer(prepared, (*PreparedRusticDownload).finalize)
	return prepared, nil
}

// IsFile distinguishes a single file from a folder or full snapshot archive.
func (d *PreparedRusticDownload) IsFile() bool { return d.fileName != "" }

// WriteDownload sends the staged file or archives the staging tree. It performs no
// repository access and may therefore run after the RusticBackup is closed.
// A concurrent Close waits for the active archive write to return before it
// removes the staging tree.
func (d *PreparedRusticDownload) WriteDownload(ctx context.Context, writer io.Writer) error {
	if d == nil {
		return errors.New("prepared download is required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.sourceDir == "" {
		return errors.New("prepared download is closed")
	}
	if d.IsFile() {
		f, err := os.Open(filepath.Join(d.sourceDir, d.fileName))
		if err != nil {
			return err
		}
		defer f.Close()
		return copyArchiveFile(ctx, writer, f, make([]byte, archiveCopyBufferSize))
	}
	return createTarGzArchive(ctx, d.sourceDir, writer)
}

// Close removes the restored staging tree and releases all of its host-space
// accounting. It is safe to call more than once.
func (d *PreparedRusticDownload) Close() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return d.cleanupErr
	}
	d.closed = true
	runtime.SetFinalizer(d, nil)

	if d.stageDir != "" {
		d.cleanupErr = removeDownloadStage(d.stagingRoot, d.stageDir)
		if d.cleanupErr != nil && d.logger != nil {
			d.logger.WithError(d.cleanupErr).Warn("failed to remove temporary backup download restore")
		}
	}
	if d.releaseReservation != nil {
		d.releaseReservation()
		d.releaseReservation = nil
	}
	if d.releaseStagingLease != nil {
		d.releaseStagingLease()
		d.releaseStagingLease = nil
	}
	d.sourceDir = ""
	return d.cleanupErr
}

func (d *PreparedRusticDownload) finalize() {
	if d.logger != nil {
		d.logger.Warn("finalizer cleaning up prepared backup download - Close() was not called")
	}
	_ = d.Close()
}

// DownloadTarGz is the compatibility helper for non-HTTP callers. HTTP
// downloads use PrepareDownload directly so repository resources can be
// released before the client delivery begins.
func (r *RusticBackup) DownloadTarGz(ctx context.Context, writer io.Writer) error {
	if writer == nil {
		return errors.New("download writer is required")
	}
	prepared, err := r.PrepareDownload(ctx, nil)
	if err != nil {
		return err
	}
	defer prepared.Close()
	return prepared.WriteDownload(ctx, writer)
}

// Reserve the entire selection before the first restore, including parent
// directories needed to keep identically named files in separate folders.
func (r *RusticBackup) resolveDownloadRestoreReservation(ctx context.Context, sources []downloadSource) (int64, uint64, error) {
	if len(sources) == 1 && sources[0].relative == "" && r.snapshot.RestoreMetadataKnown {
		return downloadRestoreReservation(r.snapshot)
	}
	totals := Snapshot{RestoreMetadataKnown: true}
	for _, item := range sources {
		size, count := item.entry.Size, int64(1)
		if item.entry.Type != "file" {
			reader, ok := r.repository.(rusticRestoreMetadataReader)
			if !ok {
				return 0, 0, errors.New("snapshot does not include complete restore-size metadata and the repository cannot calculate it safely")
			}
			var err error
			size, count, err = reader.snapshotRestoreMetadata(ctx, r.snapshot.ID, item.source)
			if err != nil {
				return 0, 0, errors.Wrap(err, "Rustic could not safely calculate restore-size metadata; run an integrity check and retry")
			}
		}
		extra := int64(strings.Count(item.relative, "/"))
		if item.entry.Type == "dir" {
			extra++
		}
		if size < 0 || count < 0 || size > math.MaxInt64-totals.RestoreBytes || count > math.MaxInt64-totals.RestoreEntries-extra {
			return 0, 0, errors.New("invalid or overflowing restore-size metadata")
		}
		totals.RestoreBytes += size
		totals.RestoreEntries += count + extra
	}
	return downloadRestoreReservation(&totals)
}

func downloadRestoreReservation(snapshot *Snapshot) (int64, uint64, error) {
	if snapshot == nil || !snapshot.RestoreMetadataKnown {
		return 0, 0, errors.New("snapshot does not include restore-size metadata required for a safe download")
	}
	if snapshot.RestoreBytes < 0 || snapshot.RestoreEntries < 0 {
		return 0, 0, errors.New("snapshot contains invalid restore-size metadata")
	}
	if snapshot.RestoreEntries == math.MaxInt64 {
		return 0, 0, errors.New("snapshot restore entry count is too large")
	}
	entries := snapshot.RestoreEntries + 1 // Include the staging root itself.
	if entries > math.MaxInt64/downloadEntrySpaceAllowance {
		return 0, 0, errors.New("snapshot restore metadata overflows host-space accounting")
	}
	metadataBytes := entries * downloadEntrySpaceAllowance
	if snapshot.RestoreBytes > math.MaxInt64-metadataBytes {
		return 0, 0, errors.New("snapshot restore size overflows host-space accounting")
	}
	requiredBytes := snapshot.RestoreBytes + metadataBytes
	if requiredBytes < minimumDownloadRestoreSpace {
		requiredBytes = minimumDownloadRestoreSpace
	}
	return requiredBytes, uint64(entries), nil
}
