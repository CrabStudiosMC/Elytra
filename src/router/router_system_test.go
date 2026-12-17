package router

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server"
)

func newRouterConfig(t *testing.T) *config.Configuration {
	t.Helper()
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")
	root := t.TempDir()
	cfg, err := config.NewAtPath(filepath.Join(root, "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationTokenId = uuid.NewString()
	cfg.AuthenticationToken = uuid.NewString()
	cfg.PanelLocation = "http://panel.test"
	cfg.System.RootDirectory = root
	cfg.System.Data = t.TempDir()
	cfg.System.User.Uid, cfg.System.User.Gid = os.Getuid(), os.Getgid()
	require.NoError(t, cfg.ResolveToken(false))
	return cfg
}

func newRouterServer(t *testing.T, cfg *config.Configuration, diskLimit int64) (*server.Manager, *server.Server) {
	t.Helper()
	config.Set(cfg)
	settings, err := json.Marshal(gin.H{"uuid": uuid.NewString(), "build": gin.H{"disk_space": diskLimit}})
	require.NoError(t, err)
	manager := server.NewEmptyManager(nil)
	s, err := manager.InitServer(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}})
	require.NoError(t, err)
	t.Cleanup(func() { s.CtxCancel(); _ = s.Filesystem().UnixFS().Close() })
	manager.Add(s)
	return manager, s
}

func sendRequest(handler http.Handler, req *http.Request) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	return recorder
}

func panelRequest(handler http.Handler, method, path string, body io.Reader) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, body)
	req.Header.Set("Authorization", "Bearer "+config.Get().Token.Token)
	req.Header.Set("Content-Type", "application/json")
	return sendRequest(handler, req)
}

func TestPostCreateServerRejectsExistingOrReservedServer(t *testing.T) {
	manager, s := newRouterServer(t, newRouterConfig(t), 0)
	reserved := uuid.NewString()
	release, ok := manager.ReserveServerID(reserved)
	require.True(t, ok)
	defer release()
	router := Configure(manager, nil, nil)
	for _, id := range []string{s.ID(), reserved} {
		res := panelRequest(router, http.MethodPost, "/api/servers", strings.NewReader(`{"uuid":"`+id+`"}`))
		require.Equal(t, http.StatusConflict, res.Code)
		require.Equal(t, 1, manager.Len())
	}
}

func configurationRouter(client remote.Client) *gin.Engine {
	engine := gin.New()
	engine.Use(middleware.CaptureErrors(), middleware.AttachServerManager(server.NewEmptyManager(client)))
	engine.POST("/api/update", postUpdateConfiguration)
	return engine
}

func TestPostUpdateConfigurationOnlyAppliesPanelValues(t *testing.T) {
	cfg := newRouterConfig(t)
	cfg.System.Username = "pyrodactyl"
	cfg.Api.Ssl.CertificateFile = "/custom/cert.pem"
	cfg.Api.Ssl.KeyFile = "/custom/key.pem"
	cfg.Api.RemoteDownloadAllowlist = []string{"10.1.1.0/24"}
	cfg.Api.AllowLegacyRequestIDlessMutations = false
	cfg.ValidateTokenIssuerAudience = true
	cfg.RestrictTransferDestinations = true
	cfg.System.User.Uid = 988
	cfg.System.User.Gid = 988

	config.Set(cfg)
	// Everything the Panel sends, plus values that only the node operator may set.
	body := `{
		"debug": true,
		"uuid": "node-uuid",
		"token_id": "new-id",
		"token": "new-token",
		"api": {
			"host": "127.0.0.1",
			"port": 8443,
			"ssl": {"enabled": true, "cert": "/srv/certs/node.pem", "key": "/srv/certs/node.key"},
			"upload_limit": 250,
			"trusted_proxies": ["10.0.0.0/8"],
			"remote_download_allowlist": ["0.0.0.0/0"],
			"allow_legacy_request_idless_mutations": true
		},
		"system": {
			"data": "/srv/data",
			"root_directory": "/srv/root",
			"sftp": {"bind_port": 2023, "bind_address": "127.0.0.2", "read_only": true},
			"user": {"uid": 1000, "gid": 1000, "rootless": {"enabled": true}},
			"username": "other",
			"passwd": {"enabled": true, "directory": "/srv/passwd"},
			"machineid": {"enabled": true, "directory": "/srv/machine-id"},
			"openatmode": "openat",
			"backups": {"restore_host_allowlist": ["10.0.0.0/8"]}
		},
		"docker": {
			"network": {"mode": "bridge"},
			"userns_mode": "private",
			"registries": {"registry.example.com": {"username": "u", "password": "p"}}
		},
		"allowed_mounts": ["/srv"],
		"allowed_origins": ["https://other.invalid"],
		"remote": "http://other.invalid",
		"ignore_panel_config_updates": false,
		"validate_jwt_iss_aud": false,
		"restrict_transfer_destinations": false
	}`

	expected := config.Get()
	expected.Debug = true
	expected.Uuid = "node-uuid"
	expected.AuthenticationTokenId = "new-id"
	expected.AuthenticationToken = "new-token"
	expected.Api.Host = "127.0.0.1"
	expected.Api.Port = 8443
	expected.Api.Ssl.Enabled = true
	expected.Api.UploadLimit = 250
	expected.System.Sftp.Port = 2023
	want, err := yaml.Marshal(expected)
	require.NoError(t, err)

	credentials := make(chan [2]string, 1)
	router := configurationRouter(configurationTestRemoteClient{credentials: credentials})
	res := panelRequest(router, http.MethodPost, "/api/update", strings.NewReader(body))
	require.Equal(t, http.StatusOK, res.Code)
	require.Equal(t, config.Token{ID: "new-id", Token: "new-token"}, config.Get().Token)
	require.Len(t, credentials, 1)
	require.Equal(t, [2]string{"new-id", "new-token"}, <-credentials)

	got, err := yaml.Marshal(config.Get())
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))
	onDisk, err := os.ReadFile(filepath.Join(cfg.System.RootDirectory, "config.yml"))
	require.NoError(t, err)
	require.Equal(t, string(want), string(onDisk))
}

// Embed the client contract so these tests exercise only credential rotation.
type configurationTestRemoteClient struct {
	remote.Client
	credentials chan [2]string
}

func (c configurationTestRemoteClient) SetCredentials(id, token string) {
	if c.credentials != nil {
		c.credentials <- [2]string{id, token}
	}
}

func TestPostUpdateConfigurationRejectsRemoteTokenIndirection(t *testing.T) {
	for _, token := range []string{"$HOME", "file:///etc/hostname", ""} {
		t.Run(token, func(t *testing.T) {
			cfg := newRouterConfig(t)
			before := cfg.Token
			config.Set(cfg)
			router := configurationRouter(configurationTestRemoteClient{})
			data, err := json.Marshal(gin.H{"token_id": uuid.NewString(), "token": token})
			require.NoError(t, err)
			res := panelRequest(router, http.MethodPost, "/api/update", bytes.NewReader(data))
			require.GreaterOrEqual(t, res.Code, 400)
			require.Equal(t, before, config.Get().Token)
			require.NoFileExists(t, filepath.Join(cfg.System.RootDirectory, "config.yml"))
		})
	}
}

type configurationRotationBarrierClient struct {
	remote.Client
	mu          sync.Mutex
	credentials config.Token
	entered     chan struct{}
	resume      chan struct{}
}

func (c *configurationRotationBarrierClient) SetCredentials(id, token string) {
	if id == "first-id" {
		close(c.entered)
		<-c.resume
	}
	c.mu.Lock()
	c.credentials = config.Token{ID: id, Token: token}
	c.mu.Unlock()
}

func TestPostUpdateConfigurationConcurrentRotationsStayConsistent(t *testing.T) {
	cfg := newRouterConfig(t)
	config.Set(cfg)
	client := &configurationRotationBarrierClient{entered: make(chan struct{}), resume: make(chan struct{})}
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(client.resume) }) }
	defer resume()

	router := configurationRouter(client)
	update := func(id, token string, done chan<- int) {
		body, _ := json.Marshal(gin.H{"token_id": id, "token": token})
		done <- panelRequest(router, http.MethodPost, "/api/update", bytes.NewReader(body)).Code
	}
	first := make(chan int, 1)
	second := make(chan int, 1)
	go update("first-id", "first-token", first)
	select {
	case <-client.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first rotation did not reach the remote client")
	}
	go update("second-id", "second-token", second)
	// The first update is deliberately held after changing the live configuration.
	// Let a competing request run before its outbound credentials are applied.
	select {
	case status := <-second:
		second <- status
	case <-time.After(100 * time.Millisecond):
	}
	resume()
	for _, done := range []<-chan int{first, second} {
		select {
		case status := <-done:
			if status != http.StatusOK {
				t.Fatalf("update returned %d", status)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("configuration update did not finish")
		}
	}
	stored, err := config.Load(filepath.Join(cfg.System.RootDirectory, "config.yml"))
	require.NoError(t, err)
	current := config.Get().Token
	client.mu.Lock()
	outbound := client.credentials
	client.mu.Unlock()
	if current != outbound || current.ID != stored.AuthenticationTokenId || current.Token != stored.AuthenticationToken {
		t.Fatalf("credential rotation diverged: live=%+v outbound=%+v stored=%s.%s", current, outbound, stored.AuthenticationTokenId, stored.AuthenticationToken)
	}
}

func TestCaptureServerBackupRepositoryConfigs(t *testing.T) {
	serverID := uuid.NewString()
	for _, tc := range []struct {
		name   string
		status int
		path   string
	}{
		{"missing server", 404, ""},
		{"custom prefix", 200, "bucket/prefix/" + serverID},
		{"implicit prefix", 200, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Query().Get("type") == "local" {
					_, _ = io.WriteString(w, `{"backup_type":"local"}`)
					return
				}
				if tc.status == 404 {
					w.WriteHeader(http.StatusNotFound)
					_, _ = io.WriteString(w, `{"errors":[{"code":"NotFound","status":"404","detail":"server no longer exists"}]}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"backup_type":"s3","repository_password":"password","repository_path":%q,
    "s3_credentials":{"bucket":"bucket","region":"eu-west-2","endpoint":"https://s3.example.test",
    "read_endpoint":"https://reader.example.test","access_key_id":"key","secret_access_key":"secret",
    "session_token":"session","force_path_style":true,"disable_ssl":true,"ca_cert_path":"/etc/elytra/s3-ca.pem"}}`, tc.path)
			}))
			defer panel.Close()
			client := remote.New(panel.URL, remote.WithHttpClient(panel.Client()))
			repos, err := captureServerBackupRepositoryConfigs(t.Context(), client, serverID)
			if tc.status == 404 {
				require.Error(t, err, "a missing server must abort deletion")
				return
			}
			require.NoError(t, err)
			require.Len(t, repos, 1)
			repo := repos[0]
			require.Equal(t, "s3", repo.Type)
			require.Equal(t, "password", repo.Password)
			require.Equal(t, tc.path, repo.LocalPath)
			require.NotNil(t, repo.S3Config)
			s3 := repo.S3Config
			require.Equal(t, "bucket", s3.Bucket)
			require.Equal(t, "https://reader.example.test", s3.ReadEndpoint)
			require.Equal(t, "session", s3.SessionToken)
			require.True(t, s3.ForcePathStyle)
			require.True(t, s3.DisableSSL)
			require.Equal(t, "/etc/elytra/s3-ca.pem", s3.CACertPath)
		})
	}
}
