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

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/server/filesystem"
)

func TestFileSearchRouteValidatesAndReturnsContentMatches(t *testing.T) {
	manager, s := newRouterServer(t, newRouterConfig(t), 0)
	term := uuid.NewString()
	require.NoError(t, os.WriteFile(filepath.Join(s.Filesystem().Path(), "server.properties"), []byte("motd="+term+"\n"), 0600))
	router := Configure(manager, nil, nil)
	search := func(query url.Values) *httptest.ResponseRecorder {
		return panelRequest(router, http.MethodGet, "/api/servers/"+s.ID()+"/files/search?"+query.Encode(), nil)
	}
	for _, query := range []url.Values{
		{"query": {term}, "mode": {"content"}},
		{"query": {term}, "mode": {"content"}, "case_sensitive": {"1"}},
	} {
		recorder := search(query)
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
		recorder := search(query)
		require.Equal(t, http.StatusBadRequest, recorder.Code, query)
	}
}

func TestFileWriteModeRoute(t *testing.T) {
	manager, srv := newRouterServer(t, newRouterConfig(t), 0)
	router := Configure(manager, nil, nil)
	write := func(t *testing.T, mode, file, contents string, status int) *httptest.ResponseRecorder {
		t.Helper()
		route := "/api/servers/" + srv.ID() + "/files/write"
		if mode != "" {
			route += "/" + mode
		}
		res := panelRequest(router, http.MethodPost, route+"?file="+url.QueryEscape(file), strings.NewReader(contents))
		require.Equal(t, status, res.Code, res.Body.String())
		return res
	}
	write(t, "create", "config.txt", "original", http.StatusNoContent)
	response := write(t, "create", "config.txt", "overwrite", http.StatusConflict)
	require.Contains(t, response.Body.String(), "already exists")
	data, err := os.ReadFile(filepath.Join(srv.Filesystem().Path(), "config.txt"))
	require.NoError(t, err)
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
