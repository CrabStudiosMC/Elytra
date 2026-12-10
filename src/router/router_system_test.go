package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gopkg.in/yaml.v2"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server"
)

func TestPostUpdateConfigurationRotatesCredentials(t *testing.T) {
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")

	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationTokenId = "old-id"
	cfg.AuthenticationToken = "old-token"
	if err := cfg.ResolveToken(false); err != nil {
		t.Fatal(err)
	}
	config.Set(cfg)

	credentials := make(chan [2]string, 1)
	manager := server.NewEmptyManager(configurationTestRemoteClient{credentials: credentials})
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Set("manager", manager)
	c.Request = httptest.NewRequest("POST", "/api/update", strings.NewReader(`{"token_id":"new-id","token":"new-token"}`))
	c.Request.Header.Set("Content-Type", "application/json")

	postUpdateConfiguration(c)

	if recorder.Code != 200 {
		t.Fatalf("expected successful update, got status %d", recorder.Code)
	}
	updated := config.Get()
	if updated.Token.ID != "new-id" || updated.Token.Token != "new-token" {
		t.Fatalf("unexpected resolved credentials: %#v", updated.Token)
	}
	select {
	case got := <-credentials:
		if got != [2]string{"new-id", "new-token"} {
			t.Fatalf("unexpected client credentials: %#v", got)
		}
	default:
		t.Fatal("expected client credentials to be rotated")
	}
}

func TestPostCreateServerRejectsExistingServer(t *testing.T) {
	const uuid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	s, err := server.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	settings, _ := json.Marshal(map[string]string{"uuid": uuid})
	if err := s.SyncWithConfiguration(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}}); err != nil {
		t.Fatal(err)
	}
	manager := server.NewEmptyManager(configurationTestRemoteClient{})
	manager.Add(s)

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Set("manager", manager)
	c.Request = httptest.NewRequest("POST", "/api/servers", strings.NewReader(`{"uuid":"`+uuid+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")

	postCreateServer(c)

	if recorder.Code != http.StatusConflict {
		t.Fatalf("expected a conflict, got status %d", recorder.Code)
	}
	if manager.Len() != 1 {
		t.Fatalf("expected one server, got %d", manager.Len())
	}
}

func TestPostUpdateConfigurationOnlyAppliesPanelValues(t *testing.T) {
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")

	p := filepath.Join(t.TempDir(), "config.yml")
	cfg, err := config.NewAtPath(p)
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationTokenId = "old-id"
	cfg.AuthenticationToken = "old-token"
	cfg.System.Username = "pyrodactyl"
	cfg.Api.Ssl.CertificateFile = "/custom/cert.pem"
	cfg.Api.Ssl.KeyFile = "/custom/key.pem"
	cfg.Api.RemoteDownloadAllowlist = []string{"10.1.1.0/24"}
	cfg.Api.AllowLegacyRequestIDlessMutations = false
	cfg.ValidateTokenIssuerAudience = true
	cfg.RestrictTransferDestinations = true
	cfg.System.User.Uid = 988
	cfg.System.User.Gid = 988
	if err := cfg.ResolveToken(false); err != nil {
		t.Fatal(err)
	}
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
	if err != nil {
		t.Fatal(err)
	}

	manager := server.NewEmptyManager(configurationTestRemoteClient{credentials: make(chan [2]string, 1)})
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Set("manager", manager)
	c.Request = httptest.NewRequest("POST", "/api/update", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")

	postUpdateConfiguration(c)

	if recorder.Code != 200 {
		t.Fatalf("expected successful update, got status %d", recorder.Code)
	}
	got, err := yaml.Marshal(config.Get())
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("unexpected configuration after update:\n%s\nexpected:\n%s", got, want)
	}
	onDisk, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if string(onDisk) != string(want) {
		t.Fatalf("unexpected configuration written to disk:\n%s", onDisk)
	}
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

func TestPostCreateServerRejectsReservedIdentifier(t *testing.T) {
	const id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	manager := server.NewEmptyManager(configurationTestRemoteClient{})
	release, acquired := manager.ReserveServerID(id)
	if !acquired {
		t.Fatal("failed to reserve identifier")
	}
	defer release()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Set("manager", manager)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/servers", strings.NewReader(`{"uuid":"`+id+`"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	postCreateServer(c)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("expected conflict before filesystem initialisation, got %d", recorder.Code)
	}
	if manager.Len() != 0 {
		t.Fatal("a reserved server identifier was registered")
	}
}

func TestPostUpdateConfigurationRejectsRemoteTokenIndirection(t *testing.T) {
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")
	for _, token := range []string{"$HOME", "file:///etc/hostname", ""} {
		t.Run(token, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yml")
			cfg, err := config.NewAtPath(p)
			if err != nil {
				t.Fatal(err)
			}
			cfg.AuthenticationTokenId = "old-id"
			cfg.AuthenticationToken = "old-token"
			if err := cfg.ResolveToken(false); err != nil {
				t.Fatal(err)
			}
			config.Set(cfg)
			manager := server.NewEmptyManager(configurationTestRemoteClient{})
			recorder := httptest.NewRecorder()
			engine := gin.New()
			engine.Use(middleware.CaptureErrors(), middleware.AttachServerManager(manager))
			engine.POST("/api/update", postUpdateConfiguration)
			body, _ := json.Marshal(map[string]string{"token_id": "new-id", "token": token})
			request := httptest.NewRequest(http.MethodPost, "/api/update", strings.NewReader(string(body)))
			request.Header.Set("Content-Type", "application/json")
			engine.ServeHTTP(recorder, request)
			if recorder.Code < 400 {
				t.Fatalf("invalid token update accepted: %d", recorder.Code)
			}
			if got := config.Get().Token; got.ID != "old-id" || got.Token != "old-token" {
				t.Fatalf("credentials changed on rejected update: %+v", got)
			}
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("rejected configuration written to disk: %v", err)
			}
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
	t.Setenv("ELYTRA_TOKEN_ID", "")
	t.Setenv("ELYTRA_TOKEN", "")
	p := filepath.Join(t.TempDir(), "config.yml")
	cfg, err := config.NewAtPath(p)
	if err != nil {
		t.Fatal(err)
	}
	cfg.AuthenticationTokenId = "old-id"
	cfg.AuthenticationToken = "old-token"
	if err := cfg.ResolveToken(false); err != nil {
		t.Fatal(err)
	}
	config.Set(cfg)
	client := &configurationRotationBarrierClient{entered: make(chan struct{}), resume: make(chan struct{})}
	var resumeOnce sync.Once
	resume := func() { resumeOnce.Do(func() { close(client.resume) }) }
	defer resume()
	manager := server.NewEmptyManager(client)
	update := func(id, token string, done chan<- int) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Set("manager", manager)
		body, _ := json.Marshal(map[string]string{"token_id": id, "token": token})
		c.Request = httptest.NewRequest(http.MethodPost, "/api/update", strings.NewReader(string(body)))
		c.Request.Header.Set("Content-Type", "application/json")
		postUpdateConfiguration(c)
		done <- recorder.Code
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
	stored, err := config.Load(p)
	if err != nil {
		t.Fatal(err)
	}
	current := config.Get().Token
	client.mu.Lock()
	outbound := client.credentials
	client.mu.Unlock()
	if current != outbound || current.ID != stored.AuthenticationTokenId || current.Token != stored.AuthenticationToken {
		t.Fatalf("credential rotation diverged: live=%+v outbound=%+v stored=%s.%s", current, outbound, stored.AuthenticationTokenId, stored.AuthenticationToken)
	}
}
