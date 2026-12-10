package router

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/apex/log"
	"github.com/gin-gonic/gin"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/installer"
	"github.com/pyrohost/elytra/src/server/transfer"
	"github.com/pyrohost/elytra/src/system"
)

// Returns information about the system that elytra is running on.
func getSystemInformation(c *gin.Context) {
	i, err := system.GetSystemInformation()
	if err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}

	if c.Query("v") == "2" {
		c.JSON(http.StatusOK, i)
		return
	}

	c.JSON(http.StatusOK, struct {
		Architecture  string `json:"architecture"`
		CPUCount      int    `json:"cpu_count"`
		KernelVersion string `json:"kernel_version"`
		OS            string `json:"os"`
		Version       string `json:"version"`
	}{
		Architecture:  i.System.Architecture,
		CPUCount:      i.System.CPUThreads,
		KernelVersion: i.System.KernelVersion,
		OS:            i.System.OSType,
		Version:       i.Version,
	})
}

// Returns all the servers that are registered and configured correctly on
// this elytra instance.
func getAllServers(c *gin.Context) {
	servers := middleware.ExtractManager(c).All()
	out := make([]server.APIResponse, len(servers), len(servers))
	for i, v := range servers {
		out[i] = v.ToAPIResponse()
	}
	c.JSON(http.StatusOK, out)
}

// Creates a new server on the elytra daemon and begins the installation process
// for it.
func postCreateServer(c *gin.Context) {
	manager := middleware.ExtractManager(c)

	details := installer.ServerDetails{}
	if err := c.BindJSON(&details); err != nil {
		return
	}

	// Reserve the identifier before initialising its filesystem. Transfers use
	// the same reservation so a losing request cannot open or retire its files.
	release, acquired := manager.ReserveServerID(details.UUID)
	if !acquired {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}
	defer release()
	if transfer.Incoming().Get(details.UUID) != nil {
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}

	install, err := installer.New(c.Request.Context(), manager, details)
	if err != nil {
		if installer.IsValidationError(err) {
			c.AbortWithStatusJSON(http.StatusUnprocessableEntity, gin.H{
				"error": "The data provided in the request could not be validated.",
			})
			return
		}

		middleware.CaptureAndAbort(c, err)
		return
	}
	if err := reactivateDeletedServerForAdd(c, manager, install.Server().ID()); err != nil {
		install.Server().CtxCancel()
		_ = install.Server().Filesystem().UnixFS().Close()
		middleware.CaptureAndAbort(c, err)
		return
	}

	// Plop that server instance onto the request so that it can be referenced in
	// requests from here-on out.
	if !manager.AddIfMissing(install.Server()) {
		install.Server().CtxCancel()
		_ = install.Server().Filesystem().UnixFS().Close()
		c.AbortWithStatusJSON(http.StatusConflict, gin.H{"error": "A server with this identifier already exists on this instance."})
		return
	}

	// Begin the installation process in the background to not block the request
	// cycle. If there are any errors they will be logged and communicated back
	// to the Panel where a reinstall may take place.
	go func(i *installer.Installer) {
		filesystemLease, err := i.Server().AcquireFilesystemLeaseContext(i.Server().Context())
		if err != nil {
			i.Server().Log().WithField("error", err).Error("failed to acquire server filesystem during environment creation")
			return
		}
		createErr := i.Server().CreateEnvironment()
		filesystemLease.Release()
		if createErr != nil {
			i.Server().Log().WithField("error", createErr).Error("failed to create server environment during install process")
			return
		}

		if err := i.Server().Install(); err != nil {
			log.WithFields(log.Fields{"server": i.Server().ID(), "error": err}).Error("failed to run install process for server")
			return
		}

		if i.StartOnCompletion {
			log.WithField("server_id", i.Server().ID()).Debug("starting server after successful installation")
			if err := i.Server().HandlePowerAction(server.PowerActionStart, 30); err != nil {
				if errors.Is(err, context.DeadlineExceeded) {
					log.WithFields(log.Fields{"server_id": i.Server().ID(), "action": "start"}).Warn("could not acquire a lock while attempting to perform a power action")
				} else {
					log.WithFields(log.Fields{"server_id": i.Server().ID(), "action": "start", "error": err}).Error("encountered error processing a server power action in the background")
				}
			}
		} else {
			log.WithField("server_id", i.Server().ID()).Debug("skipping automatic start after successful server installation")
		}
	}(install)

	c.Status(http.StatusAccepted)
}

// reactivateDeletedServerForAdd is intentionally called only by authenticated
// server-create and incoming-transfer paths. Ordinary or stale requests can
// never clear deletion tombstones.
func reactivateDeletedServerForAdd(c *gin.Context, manager *server.Manager, serverID string) error {
	cleanups := manager.DeletionCleanupManager()
	if cleanups == nil {
		return errors.New("durable deletion cleanup is not configured")
	}
	reactivated, err := cleanups.Reactivate(serverID)
	if err != nil {
		return err
	}
	if reactivated {
		manager.ReactivateBackupRepository(serverID)
		middleware.ExtractJobManager(c).UnsealServer(serverID)
	}
	return nil
}

type postUpdateConfigurationResponse struct {
	Applied bool `json:"applied"`
}

// Keep the persisted configuration, live token and outbound credentials in the
// same order when multiple configuration requests arrive together.
var configurationUpdateMu sync.Mutex

// Updates the running configuration for this Elytra instance.
func postUpdateConfiguration(c *gin.Context) {
	configurationUpdateMu.Lock()
	defer configurationUpdateMu.Unlock()

	cfg := config.Get()

	if cfg.IgnorePanelConfigUpdates {
		c.JSON(http.StatusOK, postUpdateConfigurationResponse{
			Applied: false,
		})
		return
	}

	// Values missing from the request retain their current value.
	update := cfg.PanelConfiguration()
	if err := c.BindJSON(&update); err != nil {
		return
	}
	// Keep the certificate paths chosen by the node operator.
	update.Api.Ssl.CertificateFile = cfg.Api.Ssl.CertificateFile
	update.Api.Ssl.KeyFile = cfg.Api.Ssl.KeyFile
	cfg.ApplyPanelConfiguration(update)
	if err := cfg.ResolveToken(true); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	if cfg.Token.ID == "" || cfg.Token.Token == "" {
		middleware.CaptureAndAbort(c, errors.New("config: refusing to apply an update with an empty authentication token"))
		return
	}

	credentials, canRotate := middleware.ExtractManager(c).Client().(interface{ SetCredentials(string, string) })
	if current := config.Get().Token; !canRotate && (current.ID != cfg.Token.ID || current.Token != cfg.Token.Token) {
		middleware.CaptureAndAbort(c, errors.New("config: remote client does not support credential rotation"))
		return
	}

	// Try to write this new configuration to the disk before updating our global
	// state with it.
	if err := config.WriteToDisk(cfg); err != nil {
		middleware.CaptureAndAbort(c, err)
		return
	}
	// Since we wrote it to the disk successfully now update the global configuration
	// state to use this new configuration struct.
	config.Set(cfg)
	if canRotate {
		credentials.SetCredentials(cfg.Token.ID, cfg.Token.Token)
	}
	c.JSON(http.StatusOK, postUpdateConfigurationResponse{
		Applied: true,
	})
}

func postDeauthorizeUser(c *gin.Context) {
	var data struct {
		User    string   `json:"user"`
		Servers []string `json:"servers"`
	}

	if err := c.BindJSON(&data); err != nil {
		return
	}

	// todo: disconnect websockets more gracefully
	m := middleware.ExtractManager(c)
	if len(data.Servers) > 0 {
		for _, uuid := range data.Servers {
			if s, ok := m.Get(uuid); ok {
				tokens.DenyForServer(s.ID(), data.User)
				s.Websockets().CancelUser(data.User)
				s.Sftp().Cancel(data.User)
			}
		}
	} else {
		for _, s := range m.All() {
			tokens.DenyForServer(s.ID(), data.User)
			s.Websockets().CancelUser(data.User)
			s.Sftp().Cancel(data.User)
		}
	}
	c.Status(http.StatusNoContent)
}
