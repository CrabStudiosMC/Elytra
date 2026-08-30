package rustic

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeExecutable(t *testing.T, directory, name string) string {
	t.Helper()
	path := filepath.Join(directory, name)
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o700))
	return path
}

func TestResolveBinaryPathPrefersConfiguredExecutable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable permission semantics are Unix-specific")
	}

	pathDirectory := t.TempDir()
	pathRustic := writeExecutable(t, pathDirectory, "rustic")
	configured := writeExecutable(t, t.TempDir(), "rustic-configured")
	t.Setenv("PATH", pathDirectory)

	resolved, err := ResolveBinaryPath(configured)
	require.NoError(t, err)
	require.Equal(t, configured, resolved)
	require.NotEqual(t, pathRustic, resolved)
}

func TestResolveBinaryPathDoesNotFallBackFromInvalidConfiguredPath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable permission semantics are Unix-specific")
	}

	pathDirectory := t.TempDir()
	writeExecutable(t, pathDirectory, "rustic")
	t.Setenv("PATH", pathDirectory)

	missing := filepath.Join(t.TempDir(), "missing-rustic")
	_, err := ResolveBinaryPath(missing)
	require.Error(t, err)
	require.ErrorContains(t, err, "configured rustic binary")
}

func TestResolveBinaryPathRejectsNonExecutableAndDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable permission semantics are Unix-specific")
	}

	nonExecutable := filepath.Join(t.TempDir(), "rustic")
	require.NoError(t, os.WriteFile(nonExecutable, []byte("not executable"), 0o600))
	_, err := ResolveBinaryPath(nonExecutable)
	require.Error(t, err)

	_, err = ResolveBinaryPath(t.TempDir())
	require.Error(t, err)
}

func TestResolveBinaryPathUsesPathForDefaultName(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test helper is a Unix shell script")
	}

	pathDirectory := t.TempDir()
	expected := writeExecutable(t, pathDirectory, "rustic")
	t.Setenv("PATH", pathDirectory)

	resolved, err := ResolveBinaryPath("")
	require.NoError(t, err)
	require.Equal(t, expected, resolved)
}

func TestResolveBinaryPathReturnsAbsolutePathForRelativeConfiguration(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("executable permission semantics are Unix-specific")
	}

	absolute := writeExecutable(t, t.TempDir(), "rustic-relative")
	workingDirectory, err := os.Getwd()
	require.NoError(t, err)
	relative, err := filepath.Rel(workingDirectory, absolute)
	require.NoError(t, err)

	resolved, err := ResolveBinaryPath(relative)
	require.NoError(t, err)
	require.True(t, filepath.IsAbs(resolved))
	require.Equal(t, absolute, resolved)
}
