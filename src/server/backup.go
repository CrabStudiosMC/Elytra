package server

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/docker/docker/client"

	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/backup"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

// Notifies the panel of a backup's state and returns an error if one is encountered
// while performing this action.
func (s *Server) notifyPanelOfBackup(uuid string, ad *backup.ArchiveDetails, successful bool) error {
	if err := s.client.SetBackupStatus(s.Context(), uuid, ad.ToRequest(successful)); err != nil {
		if !remote.IsRequestError(err) {
			s.Log().WithFields(log.Fields{
				"backup": uuid,
				"error":  err,
			}).Error("failed to notify panel of backup status due to elytra error")
			return err
		}

		return errors.New(err.Error())
	}

	return nil
}

// GetServerwideIgnoredFiles reads the server's optional .pteroignore file.
func (s *Server) GetServerwideIgnoredFiles() (string, error) {
	f, err := s.Filesystem().UnixFS().Open(".pteroignore")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !st.Mode().IsRegular() {
		return "", errors.New(".pteroignore must be a regular file")
	}

	// Bound the actual read even if the file grows while it is open.
	b, err := io.ReadAll(io.LimitReader(f, serverfs.MaxIgnoreLength+1))
	if err != nil {
		return "", err
	}
	if len(b) > serverfs.MaxIgnoreLength {
		return "", fmt.Errorf(".pteroignore may not be larger than %d KiB", serverfs.MaxIgnoreLength/1024)
	}
	return string(b), nil
}

// BackupIgnorePatterns resolves and validates exclusions before a backup can
// create a snapshot. Explicit exclusions take precedence over .pteroignore.
func (s *Server) BackupIgnorePatterns(ctx context.Context, ignored string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if ignored == "" {
		var err error
		ignored, err = s.GetServerwideIgnoredFiles()
		if err != nil {
			return "", errors.Wrap(err, "failed to read server-wide backup exclusions")
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := serverfs.ValidateIgnore(ignored); err != nil {
		return "", err
	}
	return ignored, nil
}

// Backup performs a server backup and then emits the event over the server
// websocket. We let the actual backup system handle notifying the panel of the
// status, but that won't emit a websocket event.
func (s *Server) Backup(b backup.BackupInterface) error {
	ctx := s.Context()
	ignored, err := s.BackupIgnorePatterns(ctx, b.Ignored())
	var ad *backup.ArchiveDetails
	if err == nil {
		ad, err = b.Generate(ctx, s.Filesystem(), ignored)
	}
	if err != nil {
		if err := s.notifyPanelOfBackup(b.Identifier(), &backup.ArchiveDetails{}, false); err != nil {
			s.Log().WithFields(log.Fields{
				"backup": b.Identifier(),
				"error":  err,
			}).Warn("failed to notify panel of failed backup state")
		} else {
			s.Log().WithField("backup", b.Identifier()).Info("notified panel of failed backup state")
		}

		s.Events().Publish(BackupCompletedEvent+":"+b.Identifier(), map[string]interface{}{
			"uuid":          b.Identifier(),
			"is_successful": false,
			"checksum":      "",
			"checksum_type": "sha1",
			"file_size":     0,
		})

		return errors.WrapIf(err, "backup: error while generating server backup")
	}

	// Try to notify the panel about the status of this backup. If for some reason this request
	// fails, delete the archive from the daemon and return that error up the chain to the caller.
	if notifyError := s.notifyPanelOfBackup(b.Identifier(), ad, true); notifyError != nil {
		_ = b.Remove()

		s.Log().WithField("error", notifyError).Info("failed to notify panel of successful backup state")
		return notifyError
	} else {
		s.Log().WithField("backup", b.Identifier()).Info("notified panel of successful backup state")
	}

	// Emit an event over the socket so we can update the backup in realtime on
	// the frontend for the server.
	s.Events().Publish(BackupCompletedEvent+":"+b.Identifier(), map[string]interface{}{
		"uuid":          b.Identifier(),
		"is_successful": true,
		"checksum":      ad.Checksum,
		"checksum_type": "sha1",
		"file_size":     ad.Size,
	})

	return nil
}

// RestoreBackup calls the Restore function on the provided backup. Once this
// restoration is completed an event is emitted to the websocket to notify the
// Panel that is has been completed.
//
// In addition to the websocket event an API call is triggered to notify the
// Panel of the new state.
func (s *Server) RestoreBackup(b backup.BackupInterface, reader io.ReadCloser) (err error) {
	s.SetRestoring(true)
	// Open SFTP handles pin their filesystem generation until Close. Terminate
	// active sessions so idle handles cannot keep a restore waiting forever.
	s.Sftp().CancelAll()
	// Local backups will not pass a reader through to this function, so check first
	// to make sure it is a valid reader before trying to close it.
	defer func() {
		s.SetRestoring(false)
		if reader != nil {
			_ = reader.Close()
		}
	}()
	// Send an API call to the Panel as soon as this function is done running so that
	// the Panel is informed of the restoration status of this backup.
	defer func() {
		if rerr := s.client.SendRestorationStatus(s.Context(), b.Identifier(), err == nil); rerr != nil {
			s.Log().WithField("error", rerr).WithField("backup", b.Identifier()).Error("failed to notify Panel of backup restoration status")
		}
	}()

	// A start/restart preflight mutates configuration files and can transition
	// an offline container to running. Take the same power lock used by power
	// actions before observing state, then keep it through restoration so Paper
	// cannot start after the stop check but before filesystem commit.
	powerCtx, powerCancel := context.WithTimeout(s.Context(), 2*time.Minute)
	powerErr := s.powerLock.TryAcquire(powerCtx)
	powerCancel()
	if powerErr != nil {
		return errors.Wrap(powerErr, "server/backup: restore: failed to drain active power action")
	}
	defer s.powerLock.Release()

	// Don't try to restore the server until we have completely stopped the running
	// instance, otherwise you'll likely hit all types of write errors due to the
	// server being suspended.
	currentState := s.Environment.State()
	s.Log().WithField("current_state", currentState).Info("checking server state before restoration")

	if currentState != environment.ProcessOfflineState {
		s.Log().Info("waiting for server to stop before restoration")

		// Create a context with timeout for the stop operation
		stopCtx, cancel := context.WithTimeout(s.Context(), 2*time.Minute)
		defer cancel()

		// Monitor the stop operation with logging
		done := make(chan error, 1)
		go func() {
			done <- s.Environment.WaitForStop(stopCtx, 2*time.Minute, false)
		}()

		select {
		case err = <-done:
			if err != nil && !client.IsErrNotFound(err) { // todo: deprecated
				s.Log().WithError(err).Error("server failed to stop gracefully during restoration")
				return errors.WrapIf(err, "server/backup: restore: failed to wait for container stop")
			}
			s.Log().Info("server stopped successfully, proceeding with restoration")
		case <-stopCtx.Done():
			s.Log().Error("server stop operation timed out during restoration")
			return errors.New("server/backup: restore: server stop operation timed out after 2 minutes")
		}
	} else {
		s.Log().Info("server already offline, proceeding with restoration")
	}

	// Drain every HTTP/SFTP data-plane operation that acknowledged the old
	// filesystem before modifying the live tree. New operations wait for this
	// restore and then resolve the current generation.
	filesystemCtx, filesystemCancel := context.WithTimeout(s.Context(), 2*time.Minute)
	filesystemLease, leaseErr := s.AcquireExclusiveFilesystemLeaseContext(filesystemCtx)
	filesystemCancel()
	if leaseErr != nil {
		return errors.Wrap(leaseErr, "server/backup: restore: failed to drain filesystem operations")
	}
	defer filesystemLease.Release()
	fsys := filesystemLease.Filesystem()

	// Attempt to restore the backup to the server by running through each entry
	// in the file one at a time and writing them to the disk.
	s.Log().Debug("starting file writing process for backup restoration")
	err = b.Restore(s.Context(), reader, func(file string, info fs.FileInfo, r io.ReadCloser) error {
		defer r.Close()
		s.Events().Publish(DaemonMessageEvent, "(restoring): "+file)
		// TODO: since this will be called a lot, it may be worth adding an optimized
		// Write with Chtimes method to the UnixFS that is able to re-use the
		// same dirfd and file name.
		if err := fsys.Write(file, r, info.Size(), info.Mode()); err != nil {
			return err
		}
		atime := info.ModTime()
		return fsys.Chtimes(file, atime, atime)
	})

	return errors.WithStackIf(err)
}

// RestoreRusticBackup stages a rustic snapshot beside the live server root and
// commits it with renameat2(RENAME_EXCHANGE). Until that single exchange, every
// failure leaves the live tree untouched. If validation after the exchange
// fails, the old root is exchanged back and the Filesystem is reinitialized.
type directoryRestoreBackup interface {
	Identifier() string
	RestoreToDirectory(context.Context, string, *serverfs.RestoreBudget) error
}

var syncRestoreTreeForCommit = serverfs.SyncRestoreTree

func (s *Server) RestoreRusticBackup(ctx context.Context, b directoryRestoreBackup, reader io.ReadCloser, truncateDirectory bool, recorder RusticRestoreOperationRecorder) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if reader != nil {
		defer reader.Close()
	}
	// Durable restore jobs use their fsynced terminal job callback as the single
	// Panel status authority. Keep the legacy callback only for recorder-less
	// callers, and suppress a false callback whenever an exchange outcome is
	// ambiguous (for example, rollback itself failed).
	legacyNotificationSafe := true
	if recorder == nil {
		defer func() {
			if !legacyNotificationSafe {
				return
			}
			if rerr := s.client.SendRestorationStatus(s.Context(), b.Identifier(), err == nil); rerr != nil {
				s.Log().WithField("error", rerr).WithField("backup", b.Identifier()).Error("failed to notify Panel of backup restoration status")
			}
		}()
	}

	initialFilesystemLease, leaseErr := s.AcquireFilesystemLeaseContext(ctx)
	if leaseErr != nil {
		return errors.Wrap(leaseErr, "server/backup: restore: failed to acquire filesystem for staging")
	}
	oldGeneration := initialFilesystemLease.Generation()
	liveRoot := filepath.Clean(initialFilesystemLease.Filesystem().Path())
	initialFilesystemLease.Release()
	parent := filepath.Dir(liveRoot)
	if err := serverfs.ProbeAtomicDirectoryExchange(parent); err != nil {
		return errors.Wrap(err, "server/backup: restore: atomic directory exchange unavailable")
	}
	restoreBudget, err := serverfs.NewRestoreBudget(parent, s.DiskSpace())
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to initialize restore quota")
	}

	stageReservation, err := restoreBudget.ReserveSpace(0)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to reserve staging directory")
	}
	stage, err := os.MkdirTemp(parent, "."+filepath.Base(liveRoot)+".restore-")
	stageReservation()
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to create staging directory")
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			if cleanupErr := os.RemoveAll(stage); cleanupErr != nil {
				s.Log().WithFields(log.Fields{"path": stage, "error": cleanupErr}).Warn("failed to remove restore staging directory")
			} else if syncErr := serverfs.FsyncDirectory(parent); syncErr != nil {
				s.Log().WithFields(log.Fields{"path": stage, "error": syncErr}).Warn("failed to persist restore staging cleanup")
			}
		}
	}()

	// Repository restoration and tree validation happen while Paper is still
	// untouched and the server is not marked suspended/restoring.
	if err := b.RestoreToDirectory(ctx, stage, restoreBudget); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to stage snapshot")
	}

	wasSuspended := s.IsSuspended()
	s.SetRestoring(true)
	// An SFTP client can keep a file handle open without issuing more packets.
	// Disconnect active sessions so those handles close and release their
	// shared filesystem leases before the commit boundary.
	s.Sftp().CancelAll()
	safeToResume := true
	defer func() {
		if safeToResume {
			s.SetRestoring(false)
		}
	}()

	// Serialize against start/restart preflight and the offline-to-running
	// transition. New power actions already reject IsRestoring; this waits for
	// an action that began before the restore was admitted.
	if powerErr := s.powerLock.TryAcquire(ctx); powerErr != nil {
		return errors.Wrap(powerErr, "server/backup: restore: failed to drain active power action")
	}
	defer s.powerLock.Release()

	currentState := s.Environment.State()
	s.Log().WithField("current_state", currentState).Info("checking server state before atomic restoration")
	if currentState != environment.ProcessOfflineState {
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		stopErr := s.Environment.WaitForStop(stopCtx, 2*time.Minute, false)
		cancel()
		if stopErr != nil && !client.IsErrNotFound(stopErr) { // todo: deprecated
			return errors.Wrap(stopErr, "server/backup: restore: failed to wait for container stop")
		}
	}

	// This is the restore commit boundary. Drain every operation which resolved
	// the old filesystem generation and prevent new operations from resolving a
	// filesystem until merge/exchange/reinitialization has completed.
	filesystemLease, leaseErr := s.AcquireExclusiveFilesystemLeaseContext(ctx)
	if leaseErr != nil {
		return errors.Wrap(leaseErr, "server/backup: restore: failed to drain filesystem operations")
	}
	defer func() {
		var admissionErr error
		if safeToResume {
			admissionErr = filesystemLease.Reactivate()
		} else {
			admissionErr = filesystemLease.Quarantine()
		}
		filesystemLease.Release()
		if admissionErr != nil {
			if err == nil {
				err = errors.Wrap(admissionErr, "server/backup: restore: failed to finalize filesystem admission")
			} else {
				s.Log().WithFields(log.Fields{"error": admissionErr, "restore_error": err}).Error("failed to quarantine ambiguous restore filesystem")
			}
		}
	}()
	oldFS := filesystemLease.Filesystem()
	if filesystemLease.Generation() != oldGeneration || filepath.Clean(oldFS.Path()) != liveRoot {
		return errors.New("server/backup: restore: filesystem generation changed while staging snapshot")
	}

	// Overlay restores retain only live entries missing from the snapshot.
	// This merge happens after Paper stops and never traverses symlinks.
	if !truncateDirectory {
		if err := serverfs.MergeMissingTreeNoFollowBudget(liveRoot, stage, restoreBudget); err != nil {
			return errors.Wrap(err, "server/backup: restore: failed to merge live-only entries")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	denylist := append([]string(nil), s.Config().Egg.FileDenylist...)
	if err := s.prepareDurableRestoreStage(stage, denylist); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	liveIdentity, err := serverfs.ReadDirectoryIdentity(liveRoot)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to record live directory identity")
	}
	stageIdentity, err := serverfs.ReadDirectoryIdentity(stage)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to record staged directory identity")
	}
	operation := RusticRestoreOperation{
		LivePath: liveRoot, StagePath: stage, LiveIdentity: liveIdentity, StageIdentity: stageIdentity,
		WasSuspended: wasSuspended, TruncateDirectory: truncateDirectory,
	}
	if err := operation.validate(); err != nil {
		return errors.Wrap(err, "server/backup: restore: invalid atomic restore evidence")
	}
	if recorder != nil {
		// Once preparation is attempted its durability can be ambiguous on an I/O
		// error. Preserve both named inodes and keep the server suspended so either
		// an on-disk checkpoint or an operator can reconcile them safely.
		cleanupStage = false
		safeToResume = false
		if err := recorder.PrepareRusticRestore(operation); err != nil {
			return errors.Wrap(err, "server/backup: restore: failed to persist atomic restore checkpoint")
		}
		// The recorder is an external durability boundary and can itself mutate
		// filesystem state (or invoke a test/fault hook). Revalidate, normalize,
		// and sync the exact staged inode again after it returns, before the first
		// exchange can make that tree authoritative.
		actualLive, identityErr := serverfs.ReadDirectoryIdentity(liveRoot)
		if identityErr != nil || !actualLive.Equal(liveIdentity) {
			if identityErr != nil {
				return errors.Wrap(identityErr, "server/backup: restore: failed to revalidate live directory identity")
			}
			return errors.New("server/backup: restore: live directory identity changed after checkpoint preparation")
		}
		actualStage, identityErr := serverfs.ReadDirectoryIdentity(stage)
		if identityErr != nil || !actualStage.Equal(stageIdentity) {
			if identityErr != nil {
				return errors.Wrap(identityErr, "server/backup: restore: failed to revalidate staged directory identity")
			}
			return errors.New("server/backup: restore: staged directory identity changed after checkpoint preparation")
		}
		if err := s.prepareDurableRestoreStage(stage, denylist); err != nil {
			return errors.Wrap(err, "server/backup: restore: failed post-checkpoint stage revalidation")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := serverfs.AtomicExchangeDirectories(liveRoot, stage); err != nil {
		return errors.Wrap(err, "server/backup: restore: atomic commit failed")
	}
	// The old root now lives at stage. Never let the generic staging cleanup
	// remove it on an ambiguous post-exchange error.
	cleanupStage = false
	safeToResume = false
	legacyNotificationSafe = false
	if err := serverfs.FsyncDirectory(parent); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to persist atomic commit")
	}

	newFS, verifyErr := serverfs.New(liveRoot, s.DiskSpace(), denylist)
	var usage int64
	if verifyErr == nil {
		verifyErr = serverfs.ValidateRestoreTree(liveRoot)
	}
	if verifyErr == nil {
		usage, verifyErr = newFS.RecalculateDiskUsage()
	}
	if verifyErr == nil && newFS.MaxDisk() > 0 && usage > newFS.MaxDisk() {
		verifyErr = fmt.Errorf("restored data uses %d bytes, exceeding the %d byte quota", usage, newFS.MaxDisk())
	}
	if verifyErr != nil {
		if newFS != nil {
			_ = newFS.UnixFS().Close()
		}
		rollbackErr := serverfs.AtomicExchangeDirectories(liveRoot, stage)
		if rollbackErr != nil {
			// stage is the only remaining name for the original live root; never
			// delete it or expose the unverified root when rollback itself fails.
			s.Log().WithFields(log.Fields{
				"live_root":    liveRoot,
				"old_root":     stage,
				"rollback_err": rollbackErr,
			}).Error("CRITICAL: atomic restore rollback failed; server remains suspended and both roots were preserved")
			return errors.Wrapf(verifyErr, "server/backup: restore: post-commit verification failed and rollback failed: %v", rollbackErr)
		}
		if syncErr := serverfs.FsyncDirectory(parent); syncErr != nil {
			return errors.Wrapf(verifyErr, "server/backup: restore: post-commit verification failed; rollback exchange completed but was not durable: %v", syncErr)
		}

		// Reinitialize against the path restored by the rollback. If this
		// unexpectedly fails, oldFS still references the same old root inode.
		rolledBackFS, reinitErr := serverfs.New(liveRoot, s.DiskSpace(), denylist)
		if reinitErr == nil {
			_, reinitErr = rolledBackFS.RecalculateDiskUsage()
		}
		if reinitErr == nil {
			s.replaceFilesystem(rolledBackFS)
			_ = oldFS.UnixFS().Close()
		} else if rolledBackFS != nil {
			_ = rolledBackFS.UnixFS().Close()
		}
		if reinitErr != nil {
			return errors.Wrapf(verifyErr, "server/backup: restore: post-commit verification failed; live tree rolled back but filesystem reinitialization failed: %v", reinitErr)
		}
		if recorder == nil {
			// A recorder-less call has no later recovery pass. The rollback is
			// durable and the original root is rebound, so legacy cleanup and a
			// truthful failure callback are safe.
			cleanupStage = true
			safeToResume = true
			legacyNotificationSafe = true
		}
		// Durable calls retain the exact staged inode. Recovery observes the
		// proven pre-exchange state, removes only that inode, and safely retries.
		return errors.Wrap(verifyErr, "server/backup: restore: post-commit verification failed; live tree rolled back")
	}

	s.replaceFilesystem(newFS)
	_ = oldFS.UnixFS().Close()
	if cleanupErr := removeProvenRestoreDirectory(stage, liveIdentity); cleanupErr != nil {
		return errors.Wrap(cleanupErr, "server/backup: restore: failed to durably remove old server root")
	}
	if recorder != nil {
		if err := recorder.CommitRusticRestore(); err != nil {
			return errors.Wrap(err, "server/backup: restore: failed to persist committed restore result")
		}
	}
	safeToResume = true
	legacyNotificationSafe = true
	return nil
}

// prepareDurableRestoreStage performs every mutating normalization before the
// atomic exchange, validates the resulting tree, and then makes file data,
// metadata, directory entries, the stage root, and its parent durable.
func (s *Server) prepareDurableRestoreStage(stage string, denylist []string) error {
	stagedFS, err := serverfs.New(stage, s.DiskSpace(), denylist)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to initialize staged filesystem")
	}
	if err := stagedFS.Chown("/"); err != nil {
		_ = stagedFS.UnixFS().Close()
		return errors.Wrap(err, "server/backup: restore: failed to set staged ownership")
	}
	stagedUsage, err := stagedFS.RecalculateDiskUsage()
	if err != nil {
		_ = stagedFS.UnixFS().Close()
		return errors.Wrap(err, "server/backup: restore: failed to calculate staged usage")
	}
	if stagedFS.MaxDisk() > 0 && stagedUsage > stagedFS.MaxDisk() {
		_ = stagedFS.UnixFS().Close()
		return fmt.Errorf("server/backup: restore: staged data uses %d bytes, exceeding the %d byte quota", stagedUsage, stagedFS.MaxDisk())
	}
	if err := stagedFS.UnixFS().Close(); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to close staged filesystem")
	}
	if err := serverfs.ValidateRestoreTree(stage); err != nil {
		return errors.Wrap(err, "server/backup: restore: staged tree validation failed")
	}
	if err := syncRestoreTreeForCommit(stage); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to sync staged tree")
	}
	if err := serverfs.FsyncDirectory(filepath.Dir(filepath.Clean(stage))); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to sync restore parent")
	}
	return nil
}

// NotifyPanelOfBackup is a public wrapper for notifyPanelOfBackup
func (s *Server) NotifyPanelOfBackup(uuid string, ad *backup.ArchiveDetails, successful bool) error {
	return s.notifyPanelOfBackup(uuid, ad, successful)
}
