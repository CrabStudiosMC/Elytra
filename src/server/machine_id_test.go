package server

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestEnsureMachineIDExistsRecreatesEphemeralBindSource(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "machine-id-test"
	cfg.System.MachineID.Enable = true
	cfg.System.MachineID.Directory = filepath.Join(t.TempDir(), "run", "machine-id")
	config.Set(cfg)

	s, err := New(nil)
	require.NoError(t, err)
	s.cfg.Uuid = "5109824c-7d9e-456d-83c7-7c7b5c0b0822"

	path := filepath.Join(cfg.System.MachineID.Directory, s.ID())
	for attempt := 0; attempt < 2; attempt++ {
		require.NoError(t, s.ensureMachineIDExists())
		contents, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, "5109824c7d9e456d83c77c7b5c0b0822\n", string(contents))
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o644), info.Mode().Perm())
		require.NoError(t, os.Remove(path))
	}
}
