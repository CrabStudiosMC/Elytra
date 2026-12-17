package cmd

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server"
)

func clearTokenEnvironment(t *testing.T) {
	t.Helper()
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")
}

func TestConfigureWritesToConfigPath(t *testing.T) {
	clearTokenEnvironment(t)
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/application/nodes/1/configuration" || r.Header.Get("Authorization") != "Bearer test-token" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"uuid":"11111111-2222-3333-4444-555555555555","token_id":"panel-id","token":"panel-token"}`))
	}))
	t.Cleanup(panel.Close)

	previous, previousPath := configureArgs, configPath
	t.Cleanup(func() { configureArgs, configPath = previous, previousPath })
	dir := t.TempDir()
	globalPath := filepath.Join(dir, "global.yml")
	configurePath := filepath.Join(dir, "configure.yml")
	const existing = "uuid: existing-node\n"
	require.NoError(t, os.WriteFile(globalPath, []byte(existing), 0o600))
	configPath = globalPath
	configureArgs.PanelURL = panel.URL
	configureArgs.Token = "test-token"
	configureArgs.Node = "1"
	configureArgs.ConfigPath = configurePath
	configureArgs.Override = false
	configureArgs.AllowInsecure = false

	configureCmdRun(nil, nil)

	got, err := os.ReadFile(globalPath)
	require.NoError(t, err)
	require.Equal(t, existing, string(got), "the --config file should not be written when --config-path is given")

	cfg, err := config.Load(configurePath)
	require.NoError(t, err)
	require.Equal(t, "panel-token", cfg.AuthenticationToken)
	require.Equal(t, panel.URL, cfg.PanelLocation)
}

func TestConfigureRejectsTokenIndirection(t *testing.T) {
	clearTokenEnvironment(t)
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("file-token"), 0o600))

	for _, token := range []string{"file://" + tokenFile, "$HOME"} {
		path := filepath.Join(t.TempDir(), "config.yml")
		body := `{"token_id":"panel-id","token":"` + token + `"}`

		require.Error(t, writePanelConfiguration(path, "http://panel.test", []byte(body)), token)
		require.NoFileExists(t, path)
	}
}

// Configuring an existing node keeps the settings the Panel does not manage.
func TestConfigureKeepsExistingSettings(t *testing.T) {
	clearTokenEnvironment(t)
	path := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(path, []byte(`token_id: old-id
token: old-token
allowed_mounts:
  - /srv/shared
validate_jwt_iss_aud: true
restrict_transfer_destinations: true
api:
  remote_download_allowlist:
    - 10.1.0.0/16
system:
  backups:
    rustic:
      binary_path: /opt/rustic
      local:
        repository_path: /srv/rustic
docker:
  registries:
    registry.example.com:
      username: user
      password: pass
`), 0o600))

	require.NoError(t, writePanelConfiguration(path, "http://panel.test", []byte(`{"token_id":"new-id","token":"new-token"}`)))

	cfg, err := config.Load(path)
	require.NoError(t, err)
	require.Equal(t, "new-id", cfg.AuthenticationTokenId)
	require.Equal(t, "new-token", cfg.AuthenticationToken)
	require.Equal(t, []string{"/srv/shared"}, cfg.AllowedMounts)
	require.Contains(t, cfg.Docker.Registries, "registry.example.com")
	require.True(t, cfg.ValidateTokenIssuerAudience)
	require.True(t, cfg.RestrictTransferDestinations)
	require.Equal(t, []string{"10.1.0.0/16"}, cfg.Api.RemoteDownloadAllowlist)
	require.Equal(t, "/opt/rustic", cfg.System.Backups.Rustic.BinaryPath)
	require.Equal(t, "/srv/rustic", cfg.System.Backups.Rustic.Local.RepositoryPath)
}

func TestDiagnosticsReadsConfigFromConfigPath(t *testing.T) {
	clearTokenEnvironment(t)
	previous, previousPath := diagnosticsArgs, configPath
	t.Cleanup(func() { diagnosticsArgs, configPath = previous, previousPath })

	p := filepath.Join(t.TempDir(), "config.yml")
	cfg, err := config.NewAtPath(p)
	require.NoError(t, err)
	cfg.AuthenticationTokenId = "token-id"
	cfg.AuthenticationToken = "test-token"
	cfg.PanelLocation = "https://panel.example.test"
	require.NoError(t, config.WriteToDisk(cfg))

	configPath = p
	diagnosticsArgs.IncludeEndpoints = true

	var out strings.Builder
	got := writeConfiguration(&out)
	require.NotNil(t, got, out.String())
	require.Contains(t, out.String(), "https://panel.example.test")
}

// An upload that gets no response times out.
func TestDiagnosticsUploadTimesOut(t *testing.T) {
	prev := hastebinTimeout
	hastebinTimeout = 200 * time.Millisecond
	t.Cleanup(func() { hastebinTimeout = prev })

	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	done := make(chan error, 1)
	go func() {
		_, err := uploadToHastebin(srv.URL, "report")
		done <- err
	}()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("expected the upload to time out")
	}
}

func TestDiagnosticsUploadReturnsDocumentURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/documents" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"key":"abc123"}`))
	}))
	t.Cleanup(srv.Close)

	u, err := uploadToHastebin(srv.URL, "report")
	require.NoError(t, err)
	require.Equal(t, srv.URL+"/abc123", u)
}

func TestShutdownOnSignalSavesStatesAndStopsServer(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "test-token"
	cfg.System.RootDirectory = t.TempDir()
	config.Set(cfg)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &http.Server{ReadHeaderTimeout: time.Second}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(l) }()

	signals := make(chan os.Signal, 1)
	go shutdownOnSignal(signals, server.NewEmptyManager(nil), srv)
	signals <- syscall.SIGTERM

	select {
	case err := <-served:
		require.ErrorIs(t, err, http.ErrServerClosed)
	case <-time.After(5 * time.Second):
		t.Fatal("expected the HTTP server to stop")
	}
	require.FileExists(t, cfg.System.GetStatesPath())
}
