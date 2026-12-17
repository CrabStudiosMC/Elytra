package backup

import (
	"context"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"emperror.dev/errors"

	"github.com/pyrohost/elytra/src/server/filesystem"
)

// rusticArchiveStreamer is implemented by rustic repositories that can dump a
// snapshot directly to a tar.gz stream. It deliberately remains separate from
// Repository: maintenance-only repository users do not need to implement a
// stream operation. Directory restores check for this capability at runtime.
type rusticArchiveStreamer interface {
	streamSnapshotTarGz(context.Context, string, io.Writer) error
}

// ValidateSnapshotForRestore verifies that the repository lookup resolved the
// requested snapshot and, when present, that its identity tags belong to this
// server and Panel backup record.
func (b *RusticBackup) ValidateSnapshotForRestore(serverUUID, backupUUID, requestedSnapshotID string) error {
	if b.snapshot == nil {
		return errors.New("no snapshot to restore")
	}
	if !snapshotMatchesIdentifier(b.snapshot, requestedSnapshotID) {
		return errors.New("repository returned a different snapshot than requested")
	}
	if taggedServer := b.snapshot.Tags["server_uuid"]; taggedServer != "" && taggedServer != serverUUID {
		return errors.New("snapshot belongs to a different server")
	}
	if b.snapshot.BackupUUID != "" && backupUUID != "" && b.snapshot.BackupUUID != backupUUID {
		return errors.New("snapshot belongs to a different backup")
	}
	return b.snapshot.validateRestoreSource()
}

func (s *Snapshot) validateRestoreSource() error {
	if len(s.Paths) != 1 || !filepath.IsAbs(s.Paths[0]) {
		return errors.New("snapshot does not contain exactly one absolute source path")
	}
	return nil
}

// Restore restores files from backup
func (r *RusticBackup) Restore(ctx context.Context, reader io.Reader, callback RestoreCallback) error {
	defer r.Close()

	if r.snapshot == nil {
		return errors.New("no snapshot to restore")
	}

	// Create temp directory for restoration
	tempDir, err := os.MkdirTemp("", TempPrefix+"restore-")
	if err != nil {
		return errors.Wrap(err, "failed to create temp directory")
	}
	defer os.RemoveAll(tempDir)

	// Get original backup path (first path in snapshot)
	if len(r.snapshot.Paths) == 0 {
		return errors.New("no paths found in snapshot")
	}
	originalPath := r.snapshot.Paths[0]

	// Restore snapshot
	err = r.repository.RestoreSnapshot(ctx, r.snapshot.ID, tempDir, originalPath)
	if err != nil {
		return errors.Wrap(err, "failed to restore snapshot")
	}

	// Walk restored files and call callback
	return filepath.Walk(tempDir, func(path string, info fs.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}

		relPath, err := filepath.Rel(tempDir, path)
		if err != nil {
			return err
		}

		if strings.Contains(relPath, "..") {
			return nil // Skip unsafe paths
		}

		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()

		return callback(relPath, info, file)
	})
}

func validateRestoreTarget(target string) error {
	if !filepath.IsAbs(target) {
		return errors.New("restore target must be absolute")
	}
	st, err := os.Lstat(target)
	if err != nil {
		return errors.Wrap(err, "failed to inspect restore target")
	}
	if !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return errors.New("restore target must be a real directory")
	}
	entries, err := os.ReadDir(target)
	if err != nil {
		return errors.Wrap(err, "failed to inspect restore target")
	}
	if len(entries) != 0 {
		return errors.New("restore target must be empty")
	}
	return nil
}

// RestoreToDirectory restores the selected snapshot directly into a caller-
// provided clean staging directory. Unlike Restore, this method does not walk
// the output and open entries for callback-based writes into the live tree.
func (r *RusticBackup) RestoreToDirectory(ctx context.Context, target string, budget *filesystem.RestoreBudget) error {
	if ctx == nil {
		return errors.New("restore context is required")
	}
	if r.snapshot == nil {
		return errors.New("no snapshot to restore")
	}
	if r.repository == nil {
		return errors.New("backup repository is closed")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	target = filepath.Clean(target)
	if err := validateRestoreTarget(target); err != nil {
		return err
	}
	if err := r.snapshot.validateRestoreSource(); err != nil {
		return err
	}
	if budget == nil {
		return errors.New("restore budget is required")
	}

	dumpTarget, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0])
	if err != nil {
		return err
	}
	streamer, ok := r.repository.(rusticArchiveStreamer)
	if !ok {
		return errors.New("backup repository does not support safe restore streaming")
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	producerDone := make(chan error, 1)
	go func() {
		streamErr := streamer.streamSnapshotTarGz(streamCtx, dumpTarget, writer)
		_ = writer.CloseWithError(streamErr)
		producerDone <- streamErr
	}()

	extractErr := filesystem.ExtractRestoreTarGz(streamCtx, target, reader, budget)
	if extractErr != nil {
		// Closing the pipe makes streamRusticCommand's io.Copy fail, which kills
		// and then reaps rustic. Canceling also covers producers blocked outside
		// a pipe write. Always wait before returning so no subprocess/goroutine is
		// left reconstructing the rejected snapshot in the background.
		_ = reader.CloseWithError(extractErr)
		cancel()
		<-producerDone
		return errors.Wrap(extractErr, "failed to safely extract snapshot")
	}
	_ = reader.Close()
	if streamErr := <-producerDone; streamErr != nil {
		return errors.Wrap(streamErr, "failed to stream snapshot")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := filesystem.ValidateRestoreTree(target); err != nil {
		return errors.Wrap(err, "restored snapshot contains unsafe entries")
	}
	return nil
}

// streamRusticCommand pipes the archive into the restore extractor. Stop
// fetching packs immediately if the extractor rejects an entry.
func streamRusticCommand(ctx context.Context, cmd *exec.Cmd, writer io.Writer) error {
	if ctx == nil {
		return errors.New("download context is required")
	}
	if cmd == nil {
		return errors.New("rustic archive command is required")
	}
	if writer == nil {
		return errors.New("download writer is required")
	}

	var stderr boundedStderr
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return errors.Wrap(err, "failed to open rustic archive stream")
	}
	if err := cmd.Start(); err != nil {
		return errors.Wrap(err, "failed to start rustic archive stream")
	}

	_, copyErr := io.Copy(writer, stdout)
	waitErr := waitForRusticStream(cmd, copyErr)

	if copyErr != nil && ctx.Err() == nil {
		return errors.Wrap(copyErr, "failed to write rustic archive stream")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if copyErr != nil {
		return errors.Wrap(copyErr, "failed to copy rustic archive stream")
	}
	if waitErr != nil {
		return errors.Wrap(waitErr, summarizeRusticFailure("archive stream", string(stderr.data), waitErr))
	}
	return nil
}
