package router

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server/filesystem"
	"github.com/stretchr/testify/require"
)

func TestFileSearchRouteValidatesAndReturnsContentMatches(t *testing.T) {
	gin.SetMode(gin.TestMode)
	config.Set(&config.Configuration{AuthenticationToken: "file-search-test", System: config.SystemConfiguration{DiskCheckInterval: 150}})
	root := t.TempDir()
	fs, err := filesystem.New(root, 0, nil)
	require.NoError(t, err)
	defer fs.UnixFS().Close()
	require.NoError(t, os.WriteFile(filepath.Join(root, "server.properties"), []byte("motd=CrabCraft\n"), 0o644))
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set("filesystem", fs) })
	router.GET("/search", getServerSearchFiles)

	for _, query := range []url.Values{
		{"query": {"CrabCraft"}, "mode": {"content"}},
		{"query": {"CrabCraft"}, "mode": {"content"}, "case_sensitive": {"1"}},
	} {
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/search?"+query.Encode(), nil))
		require.Equal(t, http.StatusOK, recorder.Code)
		var response filesystem.SearchResponse
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &response))
		require.Len(t, response.Results, 1)
		require.Equal(t, "/server.properties", response.Results[0].Path)
		require.Equal(t, 1, response.Results[0].Line)
	}
	for _, query := range []url.Values{
		{},
		{"query": {"x"}, "case_sensitive": {"true"}},
		{"query": {"x"}, "mode": {"regex"}},
		{"query": {"x"}, "directory": {"/missing"}},
		{"query": {"a\nb"}},
	} {
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/search?"+query.Encode(), nil))
		require.Equal(t, http.StatusBadRequest, recorder.Code, query)
	}
}
