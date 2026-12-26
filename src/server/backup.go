package server

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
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

// GetServerwideIgnoredFiles reads .crabignore, falling back to .pteroignore only if absent.
func (s *Server) GetServerwideIgnoredFiles() (string, error) {
	name := ".crabignore"
	fs := s.Filesystem().UnixFS()
	f, err := fs.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		name = ".pteroignore"
		f, err = fs.Open(name)
	}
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
		return "", fmt.Errorf("%s must be a regular file", name)
	}

	// Bound the actual read even if the file grows while it is open.
	b, err := io.ReadAll(io.LimitReader(f, serverfs.MaxIgnoreLength+1))
	if err != nil {
		return "", err
	}
	if len(b) > serverfs.MaxIgnoreLength {
		return "", fmt.Errorf("%s may not be larger than %d KiB", name, serverfs.MaxIgnoreLength/1024)
	}
	return string(b), nil
}

// BackupIgnorePatterns resolves and validates exclusions before a backup can
// create a snapshot. Explicit exclusions take precedence over both files.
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

// NotifyPanelOfBackup is a public wrapper for notifyPanelOfBackup
func (s *Server) NotifyPanelOfBackup(uuid string, ad *backup.ArchiveDetails, successful bool) error {
	return s.notifyPanelOfBackup(uuid, ad, successful)
}
