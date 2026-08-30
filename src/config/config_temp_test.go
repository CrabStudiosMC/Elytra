package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPersistentPathDefaults(t *testing.T) {
	cfg, err := NewAtPath("")
	require.NoError(t, err)
	require.Equal(t, "/var/lib/elytra/tmp", cfg.System.TmpDirectory)
	require.Equal(t, "/var/lib/pterodactyl/rustic-repos", cfg.System.Backups.Rustic.Local.RepositoryPath)
}

func TestGetIfConfiguredHandlesPreStartupState(t *testing.T) {
	mu.Lock()
	previous := _config
	_config = nil
	mu.Unlock()
	t.Cleanup(func() {
		mu.Lock()
		_config = previous
		mu.Unlock()
	})

	require.Nil(t, GetIfConfigured())
	require.PanicsWithValue(t, "config: global configuration has not been initialized", func() {
		_ = Get()
	})
}
