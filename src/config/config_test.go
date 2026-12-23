package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"
)

func TestBackupDefaultsAndTimeoutOverrides(t *testing.T) {
	cfg, err := NewAtPath("")
	require.NoError(t, err)
	b := &cfg.System.Backups
	require.Equal(t, "/var/lib/elytra/tmp", cfg.System.TmpDirectory)
	require.Equal(t, "/var/lib/elytra/rustic-repos", b.Rustic.Local.RepositoryPath)
	require.Equal(t, 2, b.DownloadConcurrency)
	require.Equal(t, 30, b.DownloadAdmissionTimeout)
	require.Equal(t, 86400, b.DownloadTimeout)
	require.Equal(t, 120, b.DownloadWriteIdleTimeout)
	require.Equal(t, 21600, b.Rustic.PruneTimeout)
	require.Equal(t, 3600, b.Rustic.PruneCleanupTimeout)
	require.Equal(t, 86400, b.Rustic.DeleteAllTimeout)
	require.Equal(t, 86400, b.Rustic.IntegrityCheckTimeout)

	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_PRUNE_CLEANUP_TIMEOUT", "7200")
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_DELETE_ALL_TIMEOUT", "43200")
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_INTEGRITY_CHECK_TIMEOUT", "21600")
	require.NoError(t, MergeEnv(cfg))
	require.Equal(t, 7200, b.Rustic.PruneCleanupTimeout)
	require.Equal(t, 43200, b.Rustic.DeleteAllTimeout)
	require.Equal(t, 21600, b.Rustic.IntegrityCheckTimeout)
}

func TestNodeLocalSettingsIgnorePanelJSON(t *testing.T) {
	cfg, err := NewAtPath("")
	require.NoError(t, err)
	require.False(t, cfg.Api.AllowLegacyRequestIDlessMutations)
	rustic := cfg.System.Backups.Rustic

	// The panel must not override executable paths or disable request ID checks.
	body := []byte(`{
		"api":{"allow_legacy_request_idless_mutations":true,"AllowLegacyRequestIDlessMutations":true},
		"system":{"Backups":{"Rustic":{
			"BinaryPath":"/tmp/evil",
			"Local":{"RepositoryPath":"/etc/evil","HotRepositoryPath":"/etc/evil-hot"}
		}}}
	}`)
	require.NoError(t, json.Unmarshal(body, cfg))
	require.False(t, cfg.Api.AllowLegacyRequestIDlessMutations)
	require.Equal(t, rustic, cfg.System.Backups.Rustic)

	require.NoError(t, yaml.Unmarshal([]byte("api:\n  allow_legacy_request_idless_mutations: true\n"), cfg))
	require.True(t, cfg.Api.AllowLegacyRequestIDlessMutations)
}

func TestResolveRemoteToken(t *testing.T) {
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")
	cfg := Configuration{AuthenticationTokenId: "panel-id", AuthenticationToken: "panel-token"}
	require.NoError(t, cfg.ResolveToken(true))
	require.Equal(t, Token{ID: "panel-id", Token: "panel-token"}, cfg.Token)

	for _, invalid := range []Configuration{
		{AuthenticationTokenId: "file:///tmp/id", AuthenticationToken: "panel-token"},
		{AuthenticationTokenId: "panel-id", AuthenticationToken: "$PANEL_TOKEN"},
	} {
		require.Error(t, invalid.ResolveToken(true))
	}

	// Only local overrides may use indirection, and they must match the panel.
	secret := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(secret, []byte("panel-token\n"), 0o600))
	t.Setenv("ELYTRA_TOKEN_ID", "panel-id")
	t.Setenv("ELYTRA_TOKEN", "file://"+secret)
	require.NoError(t, cfg.ResolveToken(true))
	cfg.AuthenticationToken = "rotated-token"
	require.Error(t, cfg.ResolveToken(true))
}

func TestDockerRegistryCredentialsForImage(t *testing.T) {
	cfg := DockerConfiguration{Registries: map[string]RegistryConfiguration{
		"registry.example.com":        {Username: "registry"},
		"registry.example.com/team":   {Username: "team"},
		"registry.example.com:5000":   {Username: "port"},
		"https://index.docker.io/v1/": {Username: "docker"},
	}}
	for _, tc := range []struct{ image, username string }{
		{"registry.example.com/project/image:latest", "registry"},
		{"registry.example.com:5000/project/image:latest", "port"},
		{"registry.example.com/team/image:latest", "team"},
		{"registry.example.com/team-evil/image:latest", "registry"},
		{"docker.io/library/busybox:latest", "docker"},
	} {
		_, got := cfg.RegistryCredentialsForImage(tc.image)
		require.NotNil(t, got, tc.image)
		require.Equal(t, tc.username, got.Username, tc.image)
	}

	_, got := cfg.RegistryCredentialsForImage("registry.example.com.evil/project/image:latest")
	require.Nil(t, got)
	delete(cfg.Registries, "registry.example.com")
	_, got = cfg.RegistryCredentialsForImage("registry.example.com/team-evil/image:latest")
	require.Nil(t, got, "sibling paths must not receive team credentials")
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

func TestRepositoryMountUpgrade(t *testing.T) {
	dir := t.TempDir()
	current, legacy := filepath.Join(dir, "current"), filepath.Join(dir, "legacy")
	require.NoError(t, os.Mkdir(legacy, 0700))
	old, err := os.MkdirTemp(legacy, "")
	require.NoError(t, err)
	root, err := selectRepositoryRoot(current, legacy)
	require.NoError(t, err)
	require.Equal(t, legacy, root)
	require.NoError(t, os.Mkdir(current, 0700))
	root, err = selectRepositoryRoot(current, legacy)
	require.NoError(t, err)
	require.Equal(t, legacy, root)
	_, err = os.MkdirTemp(current, "")
	require.NoError(t, err)
	_, err = selectRepositoryRoot(current, legacy)
	require.Error(t, err)
	require.DirExists(t, old)

	id := filepath.Base(old)
	for _, root := range []string{DefaultRepositoryRoot, LegacyRepositoryRoot} {
		local := LocalRepositoryConfig{RepositoryPath: root}
		for _, panel := range []string{DefaultRepositoryRoot, LegacyRepositoryRoot} {
			path, err := local.LocalPath(id, filepath.Join(panel, id))
			require.NoError(t, err)
			require.Equal(t, filepath.Join(root, id), path)
		}
	}
}
