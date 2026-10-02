package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/server"
	"github.com/stretchr/testify/require"
)

func TestFileWriteModeRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "file-write-mode-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)
	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]any{"uuid": serverID})
	require.NoError(t, err)
	manager := server.NewEmptyManager(nil)
	srv, err := manager.InitServer(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}})
	require.NoError(t, err)
	defer srv.Filesystem().UnixFS().Close()
	manager.Add(srv)
	router := gin.New()
	router.Use(middleware.AttachRequestID(), middleware.CaptureErrors())
	router.Use(middleware.AttachServerManager(manager))
	router.Use(func(c *gin.Context) { c.Set("server", srv) })
	router.POST("/write", postServerWriteFile)
	router.POST("/write/:mode", postServerWriteFile)
	write := func(t *testing.T, mode, file, contents string, status int) *httptest.ResponseRecorder {
		t.Helper()
		recorder := httptest.NewRecorder()
		route := "/write"
		if mode != "" {
			route += "/" + mode
		}
		request := httptest.NewRequest(http.MethodPost, route+"?file="+url.QueryEscape(file), strings.NewReader(contents))
		router.ServeHTTP(recorder, request)
		require.Equal(t, status, recorder.Code, recorder.Body.String())
		return recorder
	}
	write(t, "create", "config.txt", "original", http.StatusNoContent)
	response := write(t, "create", "config.txt", "overwrite", http.StatusConflict)
	require.Contains(t, response.Body.String(), "already exists")
	file, _, err := srv.Filesystem().File("config.txt")
	require.NoError(t, err)
	data := make([]byte, 8)
	_, err = file.Read(data)
	require.NoError(t, err)
	_ = file.Close()
	require.Equal(t, "original", string(data))
	write(t, "update", "config.txt", "updated", http.StatusNoContent)
	write(t, "update", "missing.txt", "contents", http.StatusNotFound)
	write(t, "upsert", "legacy.txt", "first", http.StatusNoContent)
	write(t, "", "legacy.txt", "second", http.StatusNoContent)
	write(t, "invalid", "invalid.txt", "contents", http.StatusBadRequest)
	for _, test := range []struct {
		name  string
		limit int64
	}{
		{name: "writes disabled", limit: -1},
		{name: "over quota", limit: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			srv.Filesystem().SetDiskLimit(test.limit)
			write(t, "create", "config.txt", "overwrite", http.StatusConflict)
			write(t, "update", "missing.txt", "contents", http.StatusNotFound)
			write(t, "update", "absent/child.txt", "contents", http.StatusNotFound)
			write(t, "create", "new.txt", "contents", http.StatusBadRequest)
			write(t, "update", "config.txt", "longer contents", http.StatusBadRequest)
			write(t, "upsert", "legacy.txt", "longer contents", http.StatusBadRequest)
			contents, err := os.ReadFile(filepath.Join(srv.Filesystem().Path(), "config.txt"))
			require.NoError(t, err)
			require.Equal(t, "updated", string(contents))
			_, err = os.Stat(filepath.Join(srv.Filesystem().Path(), "absent"))
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = os.Stat(filepath.Join(srv.Filesystem().Path(), "new.txt"))
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}
