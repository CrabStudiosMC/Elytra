package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/docker/docker/client"

	"github.com/pyrohost/elytra/src/environment"
	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

// RusticRestoreOperation is the non-secret filesystem evidence persisted by a
// durable restore job immediately before its atomic directory exchange. The
// repository password and S3 credentials are deliberately absent.
type RusticRestoreOperation struct {
	LivePath          string
	StagePath         string
	LiveIdentity      serverfs.DirectoryIdentity
	StageIdentity     serverfs.DirectoryIdentity
	WasSuspended      bool
	TruncateDirectory bool
}

// RusticRestoreOperationRecorder bridges the server package's atomic commit
// boundary to the job manager without introducing a server -> jobs dependency.
// An error from either method has an ambiguous durability outcome, so the
// caller preserves both directory names and leaves the server suspended for
// recovery.
type RusticRestoreOperationRecorder interface {
	PrepareRusticRestore(RusticRestoreOperation) error
	CommitRusticRestore() error
}

type RusticRestoreRecoveryDisposition string

const (
	RusticRestoreRecoveryCompleted  RusticRestoreRecoveryDisposition = "completed"
	RusticRestoreRecoveryRetrySafe  RusticRestoreRecoveryDisposition = "retry_safe"
	RusticRestoreRecoveryUnresolved RusticRestoreRecoveryDisposition = "unresolved"
)

type RusticRestoreRecoveryOutcome struct {
	Disposition RusticRestoreRecoveryDisposition
	Reason      string
}

func (o RusticRestoreOperation) validate() error {
	live := filepath.Clean(o.LivePath)
	stage := filepath.Clean(o.StagePath)
	if !filepath.IsAbs(live) || !filepath.IsAbs(stage) || live == stage || filepath.Dir(live) != filepath.Dir(stage) {
		return errors.New("restore recovery paths must be distinct absolute siblings")
	}
	prefix := "." + filepath.Base(live) + ".restore-"
	if !strings.HasPrefix(filepath.Base(stage), prefix) {
		return errors.New("restore recovery stage path does not match the server root")
	}
	_, err := serverfs.ClassifyRestoreExchange(o.LiveIdentity, o.StageIdentity, nil, nil)
	return err
}

func readOptionalRestoreIdentity(path string) (*serverfs.DirectoryIdentity, error) {
	identity, err := serverfs.ReadDirectoryIdentity(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &identity, nil
}

// removeProvenRestoreDirectory removes only the directory identity captured in
// the durable checkpoint. Server users cannot rename siblings in the
// root-owned parent, and the immediate identity check prevents a stale path
// from deleting an unrelated restore tree.
func removeProvenRestoreDirectory(path string, expected serverfs.DirectoryIdentity) error {
	actual, err := serverfs.ReadDirectoryIdentity(path)
	if os.IsNotExist(err) {
		return serverfs.FsyncDirectory(filepath.Dir(filepath.Clean(path)))
	}
	if err != nil {
		return errors.Wrap(err, "failed to inspect restore cleanup directory")
	}
	if !actual.Equal(expected) {
		return errors.New("restore cleanup directory identity changed")
	}
	if err := os.RemoveAll(filepath.Clean(path)); err != nil {
		return errors.Wrap(err, "failed to remove restore cleanup directory")
	}
	if remaining, err := readOptionalRestoreIdentity(path); err != nil {
		return errors.Wrap(err, "failed to verify restore cleanup")
	} else if remaining != nil {
		return errors.New("restore cleanup directory still exists")
	}
	if err := serverfs.FsyncDirectory(filepath.Dir(filepath.Clean(path))); err != nil {
		return errors.Wrap(err, "failed to persist restore cleanup")
	}
	return nil
}

// RecoverRusticRestore reconciles a prepared atomic restore after a daemon
// restart. It never guesses which root is authoritative: any foreign or
// missing identity leaves the server suspended and both available trees
// untouched.
func (s *Server) RecoverRusticRestore(ctx context.Context, operation RusticRestoreOperation) (outcome RusticRestoreRecoveryOutcome, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := operation.validate(); err != nil {
		return RusticRestoreRecoveryOutcome{}, err
	}

	// The durable value was captured before the restore's temporary suspension
	// was applied. The current in-memory value may itself be that temporary guard
	// when recovery runs without a process restart, so it cannot be ORed in.
	adminSuspended := operation.WasSuspended
	s.Config().SetSuspended(true)
	s.SetRestoring(true)
	s.Sftp().CancelAll()
	safeToResume := false
	defer func() {
		if safeToResume {
			s.SetRestoring(false)
			s.Config().SetSuspended(adminSuspended)
		}
	}()

	if powerErr := s.powerLock.TryAcquire(ctx); powerErr != nil {
		return RusticRestoreRecoveryOutcome{}, errors.Wrap(powerErr, "server/backup: restore recovery: failed to drain active power action")
	}
	defer s.powerLock.Release()

	// After a daemon restart the in-memory state starts as offline even if an
	// operator or external restart policy brought the container up while Elytra
	// was unavailable. Ask Docker directly under the power lock before touching
	// either restore root.
	actuallyRunning, runningErr := s.Environment.IsRunning(ctx)
	if runningErr != nil && !client.IsErrNotFound(runningErr) {
		return RusticRestoreRecoveryOutcome{}, errors.Wrap(runningErr, "server/backup: restore recovery: failed to inspect actual container state")
	}
	if actuallyRunning || s.Environment.State() != environment.ProcessOfflineState {
		stopCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		stopErr := s.Environment.WaitForStop(stopCtx, 2*time.Minute, false)
		cancel()
		if stopErr != nil && !client.IsErrNotFound(stopErr) { // todo: deprecated
			return RusticRestoreRecoveryOutcome{}, errors.Wrap(stopErr, "server/backup: restore recovery: failed to wait for container stop")
		}
	}

	filesystemLease, leaseErr := s.AcquireExclusiveFilesystemLeaseContext(ctx)
	if leaseErr != nil {
		return RusticRestoreRecoveryOutcome{}, errors.Wrap(leaseErr, "server/backup: restore recovery: failed to drain filesystem operations")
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
			outcome = RusticRestoreRecoveryOutcome{}
			if err != nil {
				err = errors.Wrapf(admissionErr, "server/backup: restore recovery: failed to quarantine after recovery error %v", err)
			} else {
				err = errors.Wrap(admissionErr, "server/backup: restore recovery: failed to finalize filesystem admission")
			}
		}
	}()
	oldFS := filesystemLease.Filesystem()
	if oldFS == nil || filepath.Clean(oldFS.Path()) != filepath.Clean(operation.LivePath) {
		return RusticRestoreRecoveryOutcome{
			Disposition: RusticRestoreRecoveryUnresolved,
			Reason:      "the current server filesystem does not match the restore checkpoint",
		}, nil
	}

	actualLive, err := readOptionalRestoreIdentity(operation.LivePath)
	if err != nil {
		return RusticRestoreRecoveryOutcome{}, errors.Wrap(err, "failed to inspect the live restore root")
	}
	actualStage, err := readOptionalRestoreIdentity(operation.StagePath)
	if err != nil {
		return RusticRestoreRecoveryOutcome{}, errors.Wrap(err, "failed to inspect the staged restore root")
	}
	state, err := serverfs.ClassifyRestoreExchange(operation.LiveIdentity, operation.StageIdentity, actualLive, actualStage)
	if err != nil {
		return RusticRestoreRecoveryOutcome{}, err
	}

	switch state {
	case serverfs.RestoreExchangeNotCommitted:
		// The live name still resolves to the original root and the stage name
		// still resolves to the exact staged inode. It is safe to remove only that
		// stage and replay the restore from scratch.
		if err := removeProvenRestoreDirectory(operation.StagePath, operation.StageIdentity); err != nil {
			return RusticRestoreRecoveryOutcome{}, err
		}
		safeToResume = true
		return RusticRestoreRecoveryOutcome{
			Disposition: RusticRestoreRecoveryRetrySafe,
			Reason:      "the atomic restore exchange did not occur",
		}, nil

	case serverfs.RestoreExchangeCommitted:
		denylist := append([]string(nil), s.Config().Egg.FileDenylist...)
		newFS, verifyErr := serverfs.New(operation.LivePath, s.DiskSpace(), denylist)
		if verifyErr == nil {
			// Ownership was normalized and the complete stage was synced before
			// the checkpoint/exchange. Recovery must remain read-only here: a
			// post-exchange Chown followed by old-root deletion could otherwise
			// make unsynced metadata the only surviving server tree.
			verifyErr = serverfs.ValidateRestoreTree(operation.LivePath)
		}
		var usage int64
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
			return RusticRestoreRecoveryOutcome{
				Disposition: RusticRestoreRecoveryUnresolved,
				Reason:      "the exchanged restore tree failed safety or quota verification: " + verifyErr.Error(),
			}, nil
		}

		// The exclusive lease remains held across pointer replacement and old
		// root cleanup, so no queued request can resolve either generation in the
		// middle of recovery. Restore recovery never retires the gate.
		s.replaceFilesystem(newFS)
		_ = oldFS.UnixFS().Close()
		if actualStage != nil {
			if err := removeProvenRestoreDirectory(operation.StagePath, operation.LiveIdentity); err != nil {
				return RusticRestoreRecoveryOutcome{}, err
			}
		} else if err := serverfs.FsyncDirectory(filepath.Dir(filepath.Clean(operation.LivePath))); err != nil {
			return RusticRestoreRecoveryOutcome{}, errors.Wrap(err, "failed to persist recovered restore root")
		}

		safeToResume = true
		return RusticRestoreRecoveryOutcome{
			Disposition: RusticRestoreRecoveryCompleted,
			Reason:      "the exchanged restore tree was verified and rebound",
		}, nil

	default:
		return RusticRestoreRecoveryOutcome{
			Disposition: RusticRestoreRecoveryUnresolved,
			Reason:      "directory identities do not prove either side of the atomic restore exchange",
		}, nil
	}
}
