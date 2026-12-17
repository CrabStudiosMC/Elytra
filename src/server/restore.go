package server

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/docker/docker/client"

	"github.com/pyrohost/elytra/src/environment"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

type directoryRestoreBackup interface {
	Identifier() string
	RestoreToDirectory(context.Context, string, *serverfs.RestoreBudget) error
}

var syncRestoreTreeForCommit = serverfs.SyncRestoreTree

// RestoreRusticBackup stages a snapshot beside the live root while the server
// runs. The exclusive filesystem lease then protects the atomic exchange,
// verification and any rollback from concurrent filesystem operations.
func (s *Server) RestoreRusticBackup(ctx context.Context, b directoryRestoreBackup, reader io.ReadCloser, truncateDirectory bool, recorder RusticRestoreOperationRecorder) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if reader != nil {
		defer reader.Close()
	}
	// A durable job reports its own result. A legacy caller may report a
	// failure only when the authoritative root is known.
	safeToResume := true
	if recorder == nil {
		defer func() {
			if !safeToResume {
				return
			}
			if rerr := s.client.SendRestorationStatus(s.Context(), b.Identifier(), err == nil); rerr != nil {
				s.Log().WithField("error", rerr).WithField("backup", b.Identifier()).Error("failed to notify Panel of backup restoration status")
			}
		}()
	}

	// Remember which generation the snapshot is being staged against.
	initial, err := s.AcquireFilesystemLeaseContext(ctx)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to acquire filesystem for staging")
	}
	oldGeneration := initial.Generation()
	liveRoot := filepath.Clean(initial.Filesystem().Path())
	initial.Release()

	stage, budget, err := s.newRestoreStage(liveRoot)
	if err != nil {
		return err
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			s.removeRestoreStage(stage)
		}
	}()
	if err := b.RestoreToDirectory(ctx, stage, budget); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to stage snapshot")
	}

	operation := RusticRestoreOperation{
		LivePath: liveRoot, StagePath: stage,
		WasSuspended: s.IsSuspended(), TruncateDirectory: truncateDirectory,
	}
	s.SetRestoring(true)
	// Disconnect idle SFTP handles so they release their shared leases.
	s.Sftp().CancelAll()
	defer func() {
		if safeToResume {
			s.SetRestoring(false)
		}
	}()

	// Drain any power action that began before the server was marked restoring.
	if powerErr := s.powerLock.TryAcquire(ctx); powerErr != nil {
		return errors.Wrap(powerErr, "server/backup: restore: failed to drain active power action")
	}
	defer s.powerLock.Release()
	if err := s.stopForRestore(ctx); err != nil {
		return err
	}

	lease, err := s.AcquireExclusiveFilesystemLeaseContext(ctx)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to drain filesystem operations")
	}
	defer func() {
		err = s.releaseRestoreLease(lease, safeToResume, err)
	}()
	oldFS := lease.Filesystem()
	if lease.Generation() != oldGeneration || filepath.Clean(oldFS.Path()) != liveRoot {
		return errors.New("server/backup: restore: filesystem generation changed while staging snapshot")
	}

	denylist, err := s.prepareRestoreExchange(ctx, &operation, budget)
	if err != nil {
		return err
	}
	if recorder != nil {
		// Even a failed checkpoint write may have reached disk. Preserve both
		// roots and quarantine the filesystem until recovery proves the outcome.
		cleanupStage, safeToResume = false, false
		if err := s.checkpointRestore(recorder, operation, denylist); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := serverfs.AtomicExchangeDirectories(liveRoot, stage); err != nil {
		return errors.Wrap(err, "server/backup: restore: atomic commit failed")
	}
	// The stage now holds the original root. Only remove it by proven identity.
	cleanupStage, safeToResume = false, false
	if err := serverfs.FsyncDirectory(filepath.Dir(liveRoot)); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to persist atomic commit")
	}

	newFS, verifyErr := s.openVerifiedRestore(liveRoot, denylist)
	if verifyErr != nil {
		if err := s.rollbackRestore(operation, oldFS, denylist, verifyErr); err != nil {
			return err
		}
		// Durable jobs keep the staged inode for recovery to classify and retry.
		if recorder == nil {
			cleanupStage, safeToResume = true, true
		}
		return errors.Wrap(verifyErr, "server/backup: restore: post-commit verification failed; live tree rolled back")
	}

	s.replaceFilesystem(newFS)
	_ = oldFS.UnixFS().Close()
	if cleanupErr := removeProvenRestoreDirectory(stage, operation.LiveIdentity); cleanupErr != nil {
		return errors.Wrap(cleanupErr, "server/backup: restore: failed to durably remove old server root")
	}
	if recorder != nil {
		if err := recorder.CommitRusticRestore(); err != nil {
			return errors.Wrap(err, "server/backup: restore: failed to persist committed restore result")
		}
	}
	safeToResume = true
	return nil
}

func (s *Server) newRestoreStage(liveRoot string) (string, *serverfs.RestoreBudget, error) {
	parent := filepath.Dir(liveRoot)
	if err := serverfs.ProbeAtomicDirectoryExchange(parent); err != nil {
		return "", nil, errors.Wrap(err, "server/backup: restore: atomic directory exchange unavailable")
	}
	restoreBudget, err := serverfs.NewRestoreBudget(parent, s.DiskSpace())
	if err != nil {
		return "", nil, errors.Wrap(err, "server/backup: restore: failed to initialize restore quota")
	}

	stageReservation, err := restoreBudget.ReserveSpace(0)
	if err != nil {
		return "", nil, errors.Wrap(err, "server/backup: restore: failed to reserve staging directory")
	}
	stage, err := os.MkdirTemp(parent, "."+filepath.Base(liveRoot)+".restore-")
	stageReservation()
	if err != nil {
		return "", nil, errors.Wrap(err, "server/backup: restore: failed to create staging directory")
	}
	return stage, restoreBudget, nil
}

func (s *Server) removeRestoreStage(stage string) {
	if err := os.RemoveAll(stage); err != nil {
		s.Log().WithFields(log.Fields{"path": stage, "error": err}).Warn("failed to remove restore staging directory")
	} else if err := serverfs.FsyncDirectory(filepath.Dir(stage)); err != nil {
		s.Log().WithFields(log.Fields{"path": stage, "error": err}).Warn("failed to persist restore staging cleanup")
	}
}

func (s *Server) stopForRestore(ctx context.Context) error {
	currentState := s.Environment.State()
	s.Log().WithField("current_state", currentState).Info("checking server state before atomic restoration")
	if currentState == environment.ProcessOfflineState {
		return nil
	}
	stopCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	stopErr := s.Environment.WaitForStop(stopCtx, 2*time.Minute, false)
	cancel()
	if stopErr != nil && !client.IsErrNotFound(stopErr) {
		return errors.Wrap(stopErr, "server/backup: restore: failed to wait for container stop")
	}
	return nil
}

func (s *Server) releaseRestoreLease(lease *FilesystemLease, safeToResume bool, restoreErr error) error {
	var admissionErr error
	if safeToResume {
		admissionErr = lease.Reactivate()
	} else {
		admissionErr = lease.Quarantine()
	}
	lease.Release()
	if admissionErr != nil {
		if restoreErr == nil {
			return errors.Wrap(admissionErr, "server/backup: restore: failed to finalize filesystem admission")
		}
		s.Log().WithFields(log.Fields{"error": admissionErr, "restore_error": restoreErr}).Error("failed to quarantine ambiguous restore filesystem")
	}
	return restoreErr
}

// prepareRestoreExchange finishes the stage under the exclusive lease and
// captures the identities needed to classify an interrupted exchange.
func (s *Server) prepareRestoreExchange(ctx context.Context, operation *RusticRestoreOperation, budget *serverfs.RestoreBudget) ([]string, error) {
	// Overlay restores retain only live entries missing from the snapshot.
	// This merge happens after Paper stops and never traverses symlinks.
	if !operation.TruncateDirectory {
		if err := serverfs.MergeMissingTreeNoFollowBudget(operation.LivePath, operation.StagePath, budget); err != nil {
			return nil, errors.Wrap(err, "server/backup: restore: failed to merge live-only entries")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	denylist := append([]string(nil), s.Config().Egg.FileDenylist...)
	if err := s.prepareDurableRestoreStage(operation.StagePath, denylist); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var err error
	operation.LiveIdentity, err = serverfs.ReadDirectoryIdentity(operation.LivePath)
	if err != nil {
		return nil, errors.Wrap(err, "server/backup: restore: failed to record live directory identity")
	}
	operation.StageIdentity, err = serverfs.ReadDirectoryIdentity(operation.StagePath)
	if err != nil {
		return nil, errors.Wrap(err, "server/backup: restore: failed to record staged directory identity")
	}
	if err := operation.validate(); err != nil {
		return nil, errors.Wrap(err, "server/backup: restore: invalid atomic restore evidence")
	}
	return denylist, nil
}

func (s *Server) checkpointRestore(recorder RusticRestoreOperationRecorder, operation RusticRestoreOperation, denylist []string) error {
	if err := recorder.PrepareRusticRestore(operation); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to persist atomic restore checkpoint")
	}

	// Recording a checkpoint can change the filesystem. Verify both identities
	// and sync the exact staged inode again before making it authoritative.
	live, err := serverfs.ReadDirectoryIdentity(operation.LivePath)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to revalidate live directory identity")
	}
	if !live.Equal(operation.LiveIdentity) {
		return errors.New("server/backup: restore: live directory identity changed after checkpoint preparation")
	}
	stage, err := serverfs.ReadDirectoryIdentity(operation.StagePath)
	if err != nil {
		return errors.Wrap(err, "server/backup: restore: failed to revalidate staged directory identity")
	}
	if !stage.Equal(operation.StageIdentity) {
		return errors.New("server/backup: restore: staged directory identity changed after checkpoint preparation")
	}
	if err := s.prepareDurableRestoreStage(operation.StagePath, denylist); err != nil {
		return errors.Wrap(err, "server/backup: restore: failed post-checkpoint stage revalidation")
	}
	return nil
}

// openVerifiedRestore is shared by the normal exchange and crash recovery.
// Ownership changes belong before the exchange so no unsynced metadata is
// introduced immediately before the previous root is removed.
func (s *Server) openVerifiedRestore(path string, denylist []string) (*serverfs.Filesystem, error) {
	newFS, verifyErr := serverfs.New(path, s.DiskSpace(), denylist)
	var usage int64
	if verifyErr == nil {
		verifyErr = serverfs.ValidateRestoreTree(path)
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
		return nil, verifyErr
	}
	return newFS, nil
}

// rollbackRestore returns nil only once the original live root is durable and
// bound to a fresh filesystem. On failure the caller keeps both roots intact.
func (s *Server) rollbackRestore(operation RusticRestoreOperation, oldFS *serverfs.Filesystem, denylist []string, verifyErr error) error {
	liveRoot, stage := operation.LivePath, operation.StagePath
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
	if syncErr := serverfs.FsyncDirectory(filepath.Dir(liveRoot)); syncErr != nil {
		return errors.Wrapf(verifyErr, "server/backup: restore: post-commit verification failed; rollback exchange completed but was not durable: %v", syncErr)
	}

	// Reinitialise against the path restored by the rollback. If this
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
