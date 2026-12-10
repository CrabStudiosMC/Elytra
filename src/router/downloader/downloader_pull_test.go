package downloader

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

const pullTestServerUuid = "ffffffff-ffff-4fff-8fff-ffffffffffff"

// newPullTestServer returns a server whose files are stored in a temporary data
// directory and owned by the user running the tests, so that they pass without
// root. Loopback is allowed so that the tests can use a local origin.
func newPullTestServer(t *testing.T, denylist ...string) *server.Server {
	t.Helper()
	previous := config.Get()
	t.Cleanup(func() { config.Set(previous) })
	next := *previous
	next.System.Data = t.TempDir()
	next.System.User.Uid = os.Getuid()
	next.System.User.Gid = os.Getgid()
	next.Api.RemoteDownloadAllowlist = []string{"127.0.0.1"}
	config.Set(&next)

	settings, err := json.Marshal(map[string]any{"uuid": pullTestServerUuid, "egg": map[string]any{"file_denylist": denylist}})
	require.NoError(t, err)
	s, err := server.NewEmptyManager(nil).InitServer(remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(s.Filesystem().Path(), 0o755))
	t.Cleanup(func() { _ = s.Filesystem().UnixFS().Close(); s.CtxCancel() })
	return s
}

// A file from a server that compresses responses for clients that accept gzip
// can be pulled.
func TestDownloadAcceptsGzipEncodedResponses(t *testing.T) {
	s := newPullTestServer(t)

	payload := []byte(strings.Repeat("pull test payload\n", 4096))
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	_, err := zw.Write(payload)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := payload
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			body = compressed.Bytes()
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = w.Write(body)
	}))
	t.Cleanup(origin.Close)

	u, err := url.Parse(origin.URL + "/payload.bin")
	require.NoError(t, err)
	dl, createErr := New(s, DownloadRequest{Directory: "/", URL: u, FileName: "payload.bin"})
	require.NoError(t, createErr)
	require.NoError(t, dl.Execute())

	got, err := os.ReadFile(filepath.Join(s.Filesystem().Path(), "payload.bin"))
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

// Only the name of a file from Content-Disposition is used, so the file is saved
// in the directory that was asked for.
func TestDownloadFilenameFromHeaderIsSavedInRequestedDirectory(t *testing.T) {
	tests := []struct {
		directory string
		want      string
	}{
		{directory: "/chosen/dir", want: "chosen/dir/named.txt"},
		{directory: "chosen/dir", want: "chosen/dir/named.txt"},
		{directory: "", want: "named.txt"},
	}
	for _, tt := range tests {
		t.Run(tt.directory, func(t *testing.T) {
			s := newPullTestServer(t)

			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Disposition", `attachment; filename="../../named.txt"`)
				w.Header().Set("Content-Length", "5")
				_, _ = w.Write([]byte("hello"))
			}))
			t.Cleanup(origin.Close)

			u, err := url.Parse(origin.URL + "/file")
			require.NoError(t, err)
			dl, createErr := New(s, DownloadRequest{Directory: tt.directory, URL: u, FileName: "file", UseHeader: true})
			require.NoError(t, createErr)
			require.NoError(t, dl.Execute())

			root := s.Filesystem().Path()
			require.FileExists(t, filepath.Join(root, tt.want))
			require.NoFileExists(t, filepath.Join(filepath.Dir(root), "named.txt"))
		})
	}
}

// A download that fails to connect is reported as a failed download.
func TestDownloadConnectionFailureIsDownloadError(t *testing.T) {
	s := newPullTestServer(t)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	u, err := url.Parse("http://" + addr + "/file")
	require.NoError(t, err)
	dl, createErr := New(s, DownloadRequest{Directory: "/", URL: u, FileName: "file"})
	require.NoError(t, createErr)
	err = dl.Execute()
	require.Error(t, err)
	require.True(t, IsDownloadError(err), "got %v", err)
	require.ErrorIs(t, err, ErrDownloadFailed)
}

// The final name, including a header-selected filename, must pass the same
// protected-file denylist as other file writes.
func TestDownloadHonoursFileDenylist(t *testing.T) {
	for _, useHeader := range []bool{false, true} {
		t.Run(strconv.FormatBool(useHeader), func(t *testing.T) {
			s := newPullTestServer(t, "protected.txt")
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Disposition", `attachment; filename="../../protected.txt"`)
				w.Header().Set("Content-Length", "5")
				_, _ = w.Write([]byte("hello"))
			}))
			t.Cleanup(origin.Close)
			u, err := url.Parse(origin.URL + "/file")
			require.NoError(t, err)
			dl, createErr := New(s, DownloadRequest{Directory: "/", URL: u, FileName: "protected.txt", UseHeader: useHeader})
			require.NoError(t, createErr)
			err = dl.Execute()
			require.True(t, filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile), "got %v", err)
			require.NoFileExists(t, filepath.Join(s.Filesystem().Path(), "protected.txt"))
		})
	}
}

func TestDownloadTransportDoesNotUseProxy(t *testing.T) {
	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	require.Nil(t, transport.Proxy)
}

func TestDownloadLimitReleasesSlots(t *testing.T) {
	s := newPullTestServer(t)
	downloads := make([]*Download, 0, maxServerDownloads)
	for range maxServerDownloads {
		dl, err := New(s, DownloadRequest{})
		require.NoError(t, err)
		t.Cleanup(dl.Cancel)
		downloads = append(downloads, dl)
	}

	_, err := New(s, DownloadRequest{})
	require.ErrorIs(t, err, ErrDownloadLimit)
	downloads[0].Cancel()

	replacement, err := New(s, DownloadRequest{})
	require.NoError(t, err)
	t.Cleanup(replacement.Cancel)
	require.Len(t, ByServer(s.ID()), maxServerDownloads)

	for _, dl := range downloads {
		dl.Cancel()
	}
	replacement.Cancel()
	instance.mu.RLock()
	_, tracked := instance.serverCache[s.ID()]
	instance.mu.RUnlock()
	require.False(t, tracked)
}
