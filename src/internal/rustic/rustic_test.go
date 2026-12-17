package rustic

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveBinaryPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable permission semantics are Unix-specific")
	}

	pathDir, configuredDir := t.TempDir(), t.TempDir()
	t.Setenv("PATH", pathDir)
	t.Chdir(configuredDir)
	defaultBinary := filepath.Join(pathDir, "rustic")
	configured := filepath.Join(configuredDir, "rustic")
	for _, path := range []string{defaultBinary, configured} {
		require.NoError(t, os.WriteFile(path, nil, 0o700))
	}

	for _, tc := range []struct{ input, want string }{
		{"", defaultBinary},
		{configured, configured},
		{"./rustic", configured},
	} {
		resolved, err := ResolveBinaryPath(tc.input)
		require.NoError(t, err)
		require.Equal(t, tc.want, resolved, "configured path %q", tc.input)
	}

	// Invalid overrides must fail even with a usable executable on PATH.
	require.NoError(t, os.Chmod(configured, 0o600))
	for _, invalid := range []string{"./missing", configured, configuredDir} {
		_, err := ResolveBinaryPath(invalid)
		require.ErrorContains(t, err, "configured rustic binary", "configured path %q", invalid)
	}
}
