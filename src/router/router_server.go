package router

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/downloader"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
	"github.com/pyrohost/elytra/src/server/transfer"
)

// Returns a single server from the collection of servers.
func getServer(c *gin.Context) {
	c.JSON(http.StatusOK, ExtractServer(c).ToAPIResponse())
}

// Returns the logs for a given server instance.
func getServerLogs(c *gin.Context) {
	s := ExtractServer(c)

	l, _ := strconv.Atoi(c.DefaultQuery("size", "100"))
	if l <= 0 {
		l = 100
	} else if l > 100 {
		l = 100
	}

	out, err := s.ReadLogfile(l)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	c.JSON(http.StatusOK, gin.H{"data": out})
}

// Handles a request to control the power state of a server. If the action being passed
// through is invalid a 404 is returned. Otherwise, a HTTP/202 Accepted response is returned
// and the actual power action is run asynchronously so that we don't have to block the
// request until a potentially slow operation completes.
//
// This is done because for the most part the Panel is using websockets to determine when
// things are happening, so theres no reason to sit and wait for a request to finish. We'll
// just see over the socket if something isn't working correctly.
func postServerPower(c *gin.Context) {
	s := ExtractServer(c)

	var data struct {
		Action      server.PowerAction `json:"action"`
		WaitSeconds int                `json:"wait_seconds"`
	}

	if err := c.BindJSON(&data); err != nil {
		return
	}

	if !data.Action.IsValid() {
		c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
			"error": "The power action provided was not valid, should be one of \"stop\", \"start\", \"restart\", \"kill\"",
		})
		return
	}

	// Because we route all of the actual bootup process to a separate thread we need to
	// check the suspension status here, otherwise the user will hit the endpoint and then
	// just sit there wondering why it returns a success but nothing actually happens.
	//
	// We don't really care about any of the other actions at this point, they'll all result
	// in the process being stopped, which should have happened anyways if the server is suspended.
	if (data.Action == server.PowerActionStart || data.Action == server.PowerActionRestart) && s.IsSuspended() {
		c.AbortWithStatusJSON(http.StatusBadRequest, gin.H{
			"error": "Cannot start or restart a server that is suspended.",
		})
		return
	}

	// Pass the actual heavy processing off to a separate thread to handle so that
	// we can immediately return a response from the server. Some of these actions
	// can take quite some time, especially stopping or restarting.
	go func(s *server.Server) {
		if data.WaitSeconds < 0 || data.WaitSeconds > 300 {
			data.WaitSeconds = 30
		}
		if err := s.HandlePowerAction(data.Action, data.WaitSeconds); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				s.Log().WithField("action", data.Action).WithField("error", err).Warn("could not process server power action")
			} else if errors.Is(err, server.ErrIsRunning) {
				// Do nothing, this isn't something we care about for logging,
			} else {
				s.Log().WithFields(log.Fields{"action": data.Action, "wait_seconds": data.WaitSeconds, "error": err}).
					Error("encountered error processing a server power action in the background")
			}
		}
	}(s)

	c.Status(http.StatusAccepted)
}

// Sends an array of commands to a running server instance.
func postServerCommands(c *gin.Context) {
	s := ExtractServer(c)

	if running, err := s.Environment.IsRunning(c.Request.Context()); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	} else if !running {
		c.AbortWithStatusJSON(http.StatusBadGateway, gin.H{
			"error": "Cannot send commands to a stopped server instance.",
		})
		return
	}

	var data struct {
		Commands []string `json:"commands"`
	}
	// BindJSON sends 400 if the request fails, all we need to do is return
	if err := c.BindJSON(&data); err != nil {
		return
	}

	for _, command := range data.Commands {
		if err := s.Environment.SendCommand(command); err != nil {
			s.Log().WithFields(log.Fields{"command": command, "error": err}).Warn("failed to send command to server instance")
		}
	}

	c.Status(http.StatusNoContent)
}

// postServerSync will accept a POST request and trigger a re-sync of the given
// server against the Panel. This can be manually triggered when needed by an
// external system, or triggered by the Panel itself when modifications are made
// to the build of a server internally.
func postServerSync(c *gin.Context) {
	s := ExtractServer(c)

	if err := s.Sync(); err != nil {
		middleware.CaptureAndAbort(c, err)
	} else {
		c.Status(http.StatusNoContent)
	}
}

// Performs a server installation in a background thread.
func postServerInstall(c *gin.Context) {
	s := ExtractServer(c)

	go func(s *server.Server) {
		s.Log().Info("syncing server state with remote source before executing installation process")
		if err := s.Sync(); err != nil {
			s.Log().WithField("error", err).Error("failed to sync server state with Panel")
			return
		}

		if err := s.Install(); err != nil {
			s.Log().WithField("error", err).Error("failed to execute server installation process")
		}
	}(s)

	c.Status(http.StatusAccepted)
}

// Reinstalls a server.
func postServerReinstall(c *gin.Context) {
	s := ExtractServer(c)

	if s.ExecutingPowerAction() {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{
			"error": "Cannot execute server reinstall event while another power action is running.",
		})
		return
	}

	go func(s *server.Server) {
		if err := s.Reinstall(); err != nil {
			s.Log().WithField("error", err).Error("failed to complete server re-install process")
		}
	}(s)

	c.Status(http.StatusAccepted)
}

// Deletes a server from the elytra daemon and dissociate its objects.
func deleteServer(c *gin.Context) {
	s := middleware.ExtractServer(c)
	serverManager := middleware.ExtractManager(c)
	jobManager := middleware.ExtractJobManager(c)
	cleanupManager := serverManager.DeletionCleanupManager()
	serverID := s.ID()
	wasSuspended := s.IsSuspended()
	if cleanupManager == nil {
		middleware.CaptureAndAbort(c, errors.New("durable deletion cleanup is not configured"))
		return
	}

	s.Config().SetSuspended(true)
	sealed := false
	handedOff := false
	var lease *server.BackupLease
	var filesystemLease *server.FilesystemLease
	var powerActionLease *server.PowerActionLease
	defer func() {
		if filesystemLease != nil {
			filesystemLease.Release()
		}
		if powerActionLease != nil {
			powerActionLease.Release()
		}
		if handedOff {
			return
		}
		if lease != nil {
			lease.Release()
		}
		if sealed {
			jobManager.UnsealServer(serverID)
		}
		s.Config().SetSuspended(wasSuspended)
	}()

	// Stop admission and drain/cancel all active jobs before joining the same
	// per-server repository critical section used by backup jobs and readers.
	preflightCtx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Minute)
	defer cancel()
	sealed = true
	if err := jobManager.SealServerAndWait(preflightCtx, serverID); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	var err error
	lease, err = serverManager.AcquireBackupLeaseContext(preflightCtx, serverID)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Repository cleanup must finish before the daemon returns 204. The Panel
	// retains the server record until that response, so every retry can fetch a
	// fresh repository password and STS session instead of persisting secrets in
	// the daemon's durable queue. Do not inherit the HTTP disconnect: a Panel
	// client timeout must leave cleanup running to a bounded completion while the
	// server remains sealed and its repository lease is held.
	repositoryCtx, repositoryCancel := context.WithTimeout(s.Context(), 45*time.Minute)
	defer repositoryCancel()
	repositoryConfigs, err := captureServerBackupRepositoryConfigs(repositoryCtx, serverManager.Client(), serverID)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := destroyCapturedServerBackupRepositories(repositoryCtx, serverID, repositoryConfigs); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Only non-secret filesystem cleanup is durable. If Elytra crashes before
	// this record is activated, the Panel still owns the server and a retry will
	// repeat the idempotent repository cleanup with fresh credentials. Once it is
	// activated, all remote repositories have already been proven absent.
	cleanupTask := server.DeletionCleanupTask{
		ServerID: serverID,
		RootPath: s.Filesystem().Path(),
	}
	if err := cleanupManager.Prepare(cleanupTask); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	discardPrepared := true
	defer func() {
		if discardPrepared {
			if err := cleanupManager.DiscardPrepared(serverID); err != nil {
				log.WithFields(log.Fields{"server_id": serverID, "error": err}).Error("failed to discard uncommitted deletion cleanup task")
			}
		}
	}()

	// Drain every power action before touching the environment. This gate also
	// joins the underlying power lock used directly by restore, and remains held
	// through the durable handoff so Paper cannot start between preflight and
	// committed removal. Like repository cleanup, finishing the already accepted
	// deletion is independent of an HTTP client disconnect.
	commitCtx, commitCancel := context.WithTimeout(s.Context(), 2*time.Minute)
	defer commitCancel()
	powerActionLease, err = s.AcquireExclusivePowerActionLeaseContext(commitCtx)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Cancel long-lived SFTP and downloader users before requesting the write
	// side of the filesystem gate. Open handles and acknowledged background
	// writers hold shared leases, so acquiring this lease drains them before the
	// filesystem is closed or its root is removed.
	s.Sftp().CancelAll()
	for _, dl := range downloader.ByServer(serverID) {
		dl.Cancel()
	}
	filesystemLease, err = s.AcquireExclusiveFilesystemLeaseContext(commitCtx)
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	cleanupFilesystem := filesystemLease.Filesystem()
	if cleanupFilesystem.Path() != cleanupTask.RootPath {
		middleware.CaptureAndAbort(c, errors.New("server filesystem changed during deletion preflight"))
		return
	}

	// Repository users were drained and their cleanup completed above. Nothing
	// can touch the environment or live tree until the remaining power and
	// filesystem users have drained and the root-cleanup record is safely on disk.
	if err := s.Environment.Destroy(); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	cleanupLease := lease
	if err := cleanupManager.ActivateWithHandoff(serverID, cleanupLease.Release, func() {
		if err := powerActionLease.Retire(); err != nil {
			// The cleanup task is already durably committed. Failure here can only
			// indicate programmer misuse, so replay is safer than permitting a
			// queued start against an environment that is about to be destroyed.
			log.WithFields(log.Fields{"server_id": serverID, "error": err}).Fatal("failed to retire power actions during committed server deletion")
		}
		if err := filesystemLease.Retire(); err != nil {
			// This can only indicate programmer misuse of a nil/shared lease. The
			// cleanup task is already durably committed, so terminating and replaying
			// is safer than allowing stale requests to mutate the deleted root.
			log.WithFields(log.Fields{"server_id": serverID, "error": err}).Fatal("failed to retire filesystem during committed server deletion")
		}
		// Notify all websocket clients only after cleanup is durably committed.
		if s.IsTransferring() {
			s.Events().Publish(server.TransferStatusEvent, transfer.StatusCompleted)
		}
		s.Events().Publish(server.DeletedEvent, nil)
		s.CleanupForDestroy()

		// Retiring the lock wakes and rejects requests which authenticated
		// before the server was removed. The tombstone is deliberately retained
		// after cleanup and can only be cleared by an explicit server re-add.
		serverManager.RetireBackupRepository(serverID)
		serverManager.Remove(func(match *server.Server) bool {
			return match.ID() == serverID
		})
		if err := cleanupFilesystem.UnixFS().Close(); err != nil {
			log.WithFields(log.Fields{"server_id": serverID, "error": err}).Warn("failed to close server filesystem before durable deletion cleanup")
		}
	}); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	discardPrepared = false
	filesystemLease.Release()
	filesystemLease = nil
	powerActionLease.Release()
	powerActionLease = nil
	lease = nil
	handedOff = true

	c.Status(http.StatusNoContent)
}

func captureServerBackupRepositoryConfigs(ctx context.Context, client remote.Client, serverID string) ([]server.DeletionCleanupRepository, error) {
	out := make([]server.DeletionCleanupRepository, 0, 2)
	for _, backupType := range []string{"local", "s3"} {
		rusticConfig, err := client.GetServerRusticConfig(ctx, serverID, backupType)
		if err != nil {
			return nil, fmt.Errorf("failed to capture %s rustic configuration: %w", backupType, err)
		}

		captured := server.DeletionCleanupRepository{
			Type:      backupType,
			Password:  rusticConfig.RepositoryPassword,
			LocalPath: rusticConfig.RepositoryPath,
		}
		if backupType == "local" && captured.LocalPath == "" {
			continue
		}
		if backupType == "s3" {
			// S3 repository identity comes from the bucket/endpoint. Historical
			// Panel responses legitimately leave RepositoryPath empty, so path is
			// not a configuredness signal for this adapter.
			if captured.LocalPath == "" && rusticConfig.S3Credentials == nil {
				continue
			}
			if rusticConfig.S3Credentials == nil {
				return nil, errors.New("cannot capture S3 rustic configuration: credentials are missing")
			}
			creds := rusticConfig.S3Credentials
			if creds.Bucket == "" {
				return nil, errors.New("cannot capture S3 rustic configuration: bucket is missing")
			}
			captured.S3Config = &backup.S3Config{
				Bucket:          creds.Bucket,
				Region:          creds.Region,
				Endpoint:        creds.Endpoint,
				ReadEndpoint:    creds.ReadEndpoint,
				AccessKeyID:     creds.AccessKeyID,
				SecretAccessKey: creds.SecretAccessKey,
				SessionToken:    creds.SessionToken,
				ForcePathStyle:  creds.ForcePathStyle,
				DisableSSL:      creds.DisableSSL,
				CACertPath:      creds.CACertPath,
			}
		}
		out = append(out, captured)
	}
	return out, nil
}

// destroyCapturedServerBackupRepositories consumes credentials only in memory
// and proves each configured repository absent before server deletion can be
// acknowledged to the Panel. Callers fetch a new capture for every HTTP retry,
// which naturally refreshes temporary S3 credentials.
func destroyCapturedServerBackupRepositories(ctx context.Context, serverID string, repositories []server.DeletionCleanupRepository) error {
	for _, captured := range repositories {
		cfg := backup.Config{
			ServerUUID: serverID,
			Password:   captured.Password,
			BackupType: captured.Type,
			LocalPath:  captured.LocalPath,
			S3Config:   captured.S3Config,
		}

		var repository backup.Repository
		var err error
		switch captured.Type {
		case "local":
			repository, err = backup.NewLocalRepository(cfg)
		case "s3":
			repository, err = backup.NewS3Repository(cfg)
		default:
			return fmt.Errorf("unsupported backup repository type %q", captured.Type)
		}
		if err != nil {
			return fmt.Errorf("create %s repository cleanup: %w", captured.Type, err)
		}

		destroyErr := repository.Destroy(ctx)
		closeErr := repository.Close()
		if destroyErr != nil {
			return fmt.Errorf("destroy %s repository: %w", captured.Type, destroyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close %s repository cleanup: %w", captured.Type, closeErr)
		}
		log.WithFields(log.Fields{"server_id": serverID, "type": captured.Type}).Info("synchronously destroyed backup repository before server deletion")
	}
	return nil
}

// Adds any of the JTIs passed through in the body to the deny list for the websocket
// preventing any JWT generated before the current time from being used to connect to
// the socket or send along commands.
//
// deprecated: prefer /api/deauthorize-user
func postServerDenyWSTokens(c *gin.Context) {
	var data struct {
		JTIs []string `json:"jtis"`
	}

	if err := c.BindJSON(&data); err != nil {
		return
	}

	for _, jti := range data.JTIs {
		tokens.DenyJTI(jti)
	}

	c.Status(http.StatusNoContent)
}
