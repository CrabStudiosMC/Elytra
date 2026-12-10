package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
)

func TestManagerRegistrationExcludesConcurrentCreators(t *testing.T) {
	m := NewEmptyManager(nil)
	release, acquired := m.ReserveServerID("server")
	require.True(t, acquired)
	_, acquired = m.ReserveServerID("server")
	require.False(t, acquired)
	otherRelease, acquired := m.ReserveServerID("other")
	require.True(t, acquired, "different servers must remain independent")
	otherRelease()
	release()
	release()
	release, acquired = m.ReserveServerID("server")
	require.True(t, acquired, "failed initialisation must permit a retry")
	defer release()
	s, err := New(nil)
	require.NoError(t, err)
	s.Config().Uuid = "server"
	require.True(t, m.AddIfMissing(s))
	_, acquired = m.ReserveServerID("server")
	require.False(t, acquired, "a registered server must never be initialised again")
}

func TestManagerAddIfMissingIsAtomic(t *testing.T) {
	m := NewEmptyManager(nil)
	var added atomic.Int32
	var workers sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		s, err := New(nil)
		require.NoError(t, err)
		s.Config().Uuid = "same-server"
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			if m.AddIfMissing(s) {
				added.Add(1)
			}
		}()
	}
	close(start)
	workers.Wait()
	require.EqualValues(t, 1, added.Load())
	require.Equal(t, 1, m.Len())
}

func TestInitServerForIDRejectsDifferentServerBeforeFilesystemCreation(t *testing.T) {
	root := t.TempDir()
	cfg, err := config.NewAtPath(filepath.Join(root, "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "registration-test"
	cfg.System.Data = filepath.Join(root, "volumes")
	config.Set(cfg)
	requested := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	returned := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	settings, err := json.Marshal(map[string]string{"uuid": returned})
	require.NoError(t, err)
	_, err = NewEmptyManager(nil).InitServerForID(requested, remote.ServerConfigurationResponse{
		Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.Error(t, err)
	_, err = os.Stat(cfg.System.Data)
	require.True(t, os.IsNotExist(err), "a mismatched response must not create either server's directory")
}
