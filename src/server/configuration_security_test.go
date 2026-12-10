package server

import (
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/stretchr/testify/require"
)

func newConfigurationSecurityServer(t *testing.T) *Server {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "configuration-security-test"
	config.Set(cfg)
	s, err := New(nil)
	require.NoError(t, err)
	return s
}

func configurationSecurityResponse(t *testing.T, id string, disk int64) remote.ServerConfigurationResponse {
	t.Helper()
	settings, err := json.Marshal(map[string]any{"uuid": id, "build": map[string]any{"disk_space": disk}})
	require.NoError(t, err)
	return remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}
}

func TestConfigurationRejectsInvalidAndChangedServerIdentity(t *testing.T) {
	s := newConfigurationSecurityServer(t)
	for _, id := range []string{"", "../outside", "not-a-uuid", "/etc/passwd"} {
		require.Error(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 1)))
		require.Empty(t, s.ID())
	}
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	require.NoError(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 1)))
	require.Error(t, s.SyncWithConfiguration(configurationSecurityResponse(t, "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", 2)))
	require.Equal(t, id, s.ID())
	require.EqualValues(t, 1024*1024, s.DiskSpace())
	require.NoError(t, s.SyncWithConfiguration(configurationSecurityResponse(t, id, 2)))
	require.EqualValues(t, 2*1024*1024, s.DiskSpace())
}

func TestConfigurationSnapshotDoesNotCopyLiveMutex(t *testing.T) {
	s := newConfigurationSecurityServer(t)
	const id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	responses := []remote.ServerConfigurationResponse{configurationSecurityResponse(t, id, 1), configurationSecurityResponse(t, id, 2)}
	require.NoError(t, s.SyncWithConfiguration(responses[0]))
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := s.SyncWithConfiguration(responses[j%2]); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				snapshot := s.cfg.snapshot()
				if snapshot.GetUuid() != id {
					t.Error("snapshot identity changed")
					return
				}
				snapshot.SetSuspended(true)
				if s.IsSuspended() {
					t.Error("snapshot mutation changed live suspension")
					return
				}
			}
		}()
	}
	wg.Wait()
	encoded, err := json.Marshal(s.cfg.snapshot())
	require.NoError(t, err)
	var data map[string]any
	require.NoError(t, json.Unmarshal(encoded, &data))
	require.Equal(t, id, data["uuid"])
	require.Contains(t, data, "build")
}
