package jobs

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
)

func TestPreparedRestoreIsQuarantinedBeforeStartupAdmission(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "restore-startup-admission-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]any{"uuid": serverID})
	require.NoError(t, err)
	serverManager := server.NewEmptyManager(nil)
	srv, err := serverManager.InitServer(remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	defer srv.Filesystem().UnixFS().Close()
	serverManager.Add(srv)

	manager := NewManager(0)
	manager.SetServerManager(serverManager)
	manager.jobs["restore-job"] = &jobRecord{
		serverID: serverID,
		operation: &OperationCheckpoint{
			Kind:  OperationRusticRestore,
			Phase: OperationPrepared,
			Restore: &RusticRestoreEvidence{
				ServerID: serverID,
			},
		},
	}

	require.NoError(t, manager.QuarantinePreparedRusticRestores(context.Background()))
	_, err = srv.AcquireFilesystemLease()
	require.ErrorIs(t, err, server.ErrFilesystemQuarantined)
	require.True(t, srv.IsFilesystemQuarantined())
	require.ErrorIs(t, srv.HandlePowerAction(server.PowerActionStart), server.ErrFilesystemQuarantined)

	// The recovery side remains admitted while shared data-plane/start actions
	// are closed, and can reopen the gate after proving the live root.
	recoveryCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	recoveryLease, err := srv.AcquireExclusiveFilesystemLeaseContext(recoveryCtx)
	require.NoError(t, err)
	require.NoError(t, recoveryLease.Reactivate())
	recoveryLease.Release()
	shared, err := srv.AcquireFilesystemLease()
	require.NoError(t, err)
	shared.Release()
}
