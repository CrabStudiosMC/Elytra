package cmd

import (
	"context"
	"errors"
	"net/http"
	"syscall"
	"time"

	"github.com/apex/log"
	"github.com/docker/docker/client"
	"github.com/gammazero/workerpool"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/internal/database"
	"github.com/pyrohost/elytra/src/internal/rustic"
	"github.com/pyrohost/elytra/src/jobs"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	serverbackup "github.com/pyrohost/elytra/src/server/backup"
)

// Run under the daemon state lock. Failed cleanup leaves backup paths guarded
// by the normal safety checks and allows game servers to start.
func cleanBackupFiles() {
	staging, err := serverbackup.CleanupDownloadStaging()
	if err != nil {
		log.WithError(err).Warn("failed to completely clean stale backup download staging data")
	}
	logCleanup("checked backup download staging data", staging.Removed, staging.Preserved, staging.Skipped)

	profiles, err := serverbackup.CleanupRusticS3Profiles()
	if err != nil {
		log.WithError(err).Warn("failed to completely clean stale Rustic S3 profile data")
	}
	logCleanup("checked Rustic S3 profile temporary data", profiles.Removed, profiles.Preserved, profiles.Skipped)
}

func logCleanup(message string, removed, preserved, skipped int) {
	if removed > 0 || preserved > 0 || skipped > 0 {
		log.WithFields(log.Fields{
			"removed":   removed,
			"preserved": preserved,
			"skipped":   skipped,
		}).Info(message)
	}
}

func configureSystemUser() {
	if err := config.EnsurePterodactylUser(); err != nil {
		log.WithField("error", err).Fatal("failed to create the daemon system user")
	}
	if err := config.ConfigurePasswd(); err != nil {
		log.WithField("error", err).Fatal("failed to configure container passwd file")
	}
	sys := config.Get().System
	log.WithFields(log.Fields{
		"username": sys.Username,
		"uid":      sys.User.Uid,
		"gid":      sys.User.Gid,
	}).Info("configured system user successfully")
}

func checkRusticBinary() {
	cfg := config.Get().System.Backups.Rustic
	binary, err := rustic.ResolveBinaryPath(cfg.BinaryPath)
	switch {
	case err == nil:
		log.WithField("binary_path", binary).Info("rustic backup functionality is available")
	case cfg.BinaryPath != "" && cfg.BinaryPath != "rustic":
		log.WithError(err).WithField("binary_path", cfg.BinaryPath).Error("rustic binary is unavailable at the configured path; backup operations will fail until the node image or configuration is repaired")
	case cfg.Local.Enabled || cfg.S3.Enabled:
		log.Error("rustic backups are enabled but the binary is unavailable; continuing with backup functionality degraded")
	default:
		log.Warn("rustic not found in PATH - rustic backup functionality will not be available")
	}
}

func loadServerManager(ctx context.Context) *server.Manager {
	cfg := config.Get()
	pclient := remote.New(
		cfg.PanelLocation,
		remote.WithCredentials(cfg.Token.ID, cfg.Token.Token),
		remote.WithHttpClient(&http.Client{
			Timeout: time.Second * time.Duration(cfg.RemoteQuery.Timeout),
		}),
	)

	if err := database.Initialize(); err != nil {
		log.WithField("error", err).Fatal("failed to initialize database")
	}

	manager, err := server.NewManager(ctx, pclient)
	if err != nil {
		log.WithField("error", err).Fatal("failed to load server configurations")
	}
	return manager
}

func reconcileDeletions(manager *server.Manager, sys *config.SystemConfiguration) *server.DeletionCleanupManager {
	deletionCleanups := server.NewDeletionCleanupManager(sys.GetDeletionCleanupPath(), sys.Data)
	if err := deletionCleanups.Load(); err != nil {
		log.WithField("error", err).Fatal("failed to load durable server deletion cleanup state")
	}
	if err := deletionCleanups.Reconcile(manager.Keys()); err != nil {
		log.WithField("error", err).Fatal("failed to reconcile durable server deletion cleanup state")
	}
	for _, serverID := range deletionCleanups.TombstonedServerIDs() {
		if stale, ok := manager.Get(serverID); ok {
			// A committed deletion tombstone takes precedence over stale Panel
			// state so the server cannot be bootstrapped while cleanup replays.
			stale.CleanupForDestroy()
			_ = stale.Filesystem().UnixFS().Close()
			manager.Remove(func(match *server.Server) bool { return match.ID() == serverID })
			log.WithField("server", serverID).Warn("skipping server bootstrap while committed deletion cleanup replays")
		}
	}
	manager.SetDeletionCleanupManager(deletionCleanups)
	return deletionCleanups
}

func configureDocker(ctx context.Context) {
	if err := environment.ConfigureDocker(ctx); err != nil {
		log.WithField("error", err).Fatal("failed to configure docker environment")
	}

	if err := config.WriteToDisk(config.Get()); err != nil {
		if !errors.Is(err, syscall.EROFS) {
			log.WithField("error", err).Error("failed to write configuration to disk")
		} else {
			log.WithField("error", err).Debug("failed to write configuration to disk")
		}
	}
}

func loadJobs(ctx context.Context, manager *server.Manager, statePath string) *jobs.Manager {
	pclient := manager.Client()
	jobManager := jobs.NewManager(4)
	jobManager.SetClient(pclient)
	jobManager.SetServerManager(manager)
	jobs.SetupJobs(jobManager, manager, pclient)
	if err := jobManager.SetStatePath(statePath); err != nil {
		log.WithError(err).Fatal("failed to configure persistent job state")
	}
	for _, serverID := range manager.DeletionCleanupManager().TombstonedServerIDs() {
		jobManager.SealServer(serverID)
	}
	if err := jobManager.LoadState(); err != nil {
		log.WithError(err).Fatal("failed to safely reload persistent job state")
	}
	if err := jobManager.QuarantinePreparedRusticRestores(ctx); err != nil {
		log.WithError(err).Fatal("failed to quarantine interrupted server restoration before startup admission")
	}
	return jobManager
}

func bootstrapServers(ctx context.Context, manager *server.Manager) {
	for _, s := range manager.All() {
		log.WithField("server", s.ID()).Info("finished loading configuration for server")
	}

	states, err := manager.ReadStates()
	if err != nil {
		log.WithField("error", err).Error("failed to retrieve locally cached server states from disk, assuming all servers in offline state")
	}
	startStatePersistence(ctx, manager)

	pool := workerpool.New(4)
	for _, s := range manager.All() {
		if s.IsFilesystemQuarantined() {
			s.Log().Warn("skipping server bootstrap while durable restore recovery is pending")
			continue
		}

		if err := s.EnsureDataDirectoryExists(); err != nil {
			s.Log().Error("could not create base environment for server: not loading server...")
			continue
		}

		pool.Submit(func() {
			restoreServerState(ctx, s, states[s.ID()])
		})
	}
	pool.StopWait()
}

func startStatePersistence(ctx context.Context, manager *server.Manager) {
	ticker := time.NewTicker(time.Minute)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if err := manager.PersistStates(); err != nil {
					log.WithField("error", err).Warn("failed to persist server states to disk")
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

func restoreServerState(parent context.Context, s *server.Server, previous string) {
	s.Log().Info("configuring server environment and restoring to previous state")
	// Bound Docker inspection and attachment so an unresponsive container cannot stall startup.
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()

	running, err := s.Environment.IsRunning(ctx)
	// Missing containers are recreated when the server next starts.
	if err != nil && !client.IsErrNotFound(err) {
		s.Log().WithField("error", err).Error("error checking server environment status")
	}

	switch {
	case !running && (previous == environment.ProcessRunningState || previous == environment.ProcessStartingState):
		if err := s.HandlePowerAction(server.PowerActionStart); err != nil {
			s.Log().WithField("error", err).Warn("failed to return server to running state")
		}
	case running || s.IsRunning():
		// Reattach to processes that continued running while Elytra was offline.
		s.Log().Info("detected server is running, re-attaching to process...")

		s.Environment.SetState(environment.ProcessRunningState)
		if err := s.Environment.Attach(ctx); err != nil {
			s.Log().WithField("error", err).Warn("failed to attach to running server environment")
		}
	default:
		s.Environment.SetState(environment.ProcessOfflineState)
	}

	if state := s.Environment.State(); state == environment.ProcessStartingState || state == environment.ProcessRunningState {
		s.Log().Debug("re-syncing server configuration for already running server")
		if err := s.Sync(); err != nil {
			s.Log().WithError(err).Error("failed to re-sync server configuration")
		}
	}
}

func resetPanelState(ctx context.Context, pclient remote.Client, skipPanelStateReset bool) {
	if skipPanelStateReset {
		log.Warn("leaving Panel server states unchanged while durable restore recovery remains unresolved")
		return
	}
	log.Info("updating server states on Panel: marking installing/restoring servers as normal")
	// Update state only after durable restore checkpoints were loaded and
	// quarantined, so the Panel cannot re-admit an unresolved server early.
	if err := pclient.ResetServersState(ctx); err != nil {
		log.WithField("error", err).Error("failed to reset server states on Panel: some instances may be stuck in an installing/restoring state unexpectedly")
	}
}
