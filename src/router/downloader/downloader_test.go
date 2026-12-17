package downloader

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

func pullServer(t *testing.T, denylist ...string) *server.Server {
	t.Helper()
	cfg := &config.Configuration{AuthenticationToken: rand.Text()}
	cfg.System.Data = t.TempDir()
	cfg.System.User.Uid, cfg.System.User.Gid = os.Getuid(), os.Getgid()
	cfg.Api.RemoteDownloadAllowlist = []string{"127.0.0.1"}
	config.Set(cfg)

	settings, err := json.Marshal(map[string]any{"uuid": uuid.NewString(), "egg": map[string]any{"file_denylist": denylist}})
	require.NoError(t, err)
	s, err := server.NewEmptyManager(nil).InitServer(remote.ServerConfigurationResponse{
		Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Filesystem().UnixFS().Close(); s.CtxCancel() })
	require.NoError(t, os.MkdirAll(s.Filesystem().Path(), 0o755))
	return s
}

func download(t *testing.T, s *server.Server, origin string, req DownloadRequest) *Download {
	t.Helper()
	u, err := url.Parse(origin + "/file")
	require.NoError(t, err)
	req.URL = u
	dl, err := New(s, req)
	require.NoError(t, err)
	t.Cleanup(dl.Cancel)
	return dl
}

func TestRemoteDownloadPolicy(t *testing.T) {
	s := pullServer(t)
	config.Update(func(c *config.Configuration) { c.Api.RemoteDownloadAllowlist = nil })
	require.Nil(t, client.Transport.(*http.Transport).Proxy)
	var connections atomic.Int32
	origin := httptest.NewUnstartedServer(http.NotFoundHandler())
	origin.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	origin.Start()
	t.Cleanup(origin.Close)
	port := origin.Listener.Addr().(*net.TCPAddr).Port
	for _, host := range []string{"127.0.0.1", "::1", "::ffff:127.0.0.1", "100.64.0.5", "198.18.0.5", "0.0.0.0"} {
		addr := "http://" + net.JoinHostPort(host, strconv.Itoa(port))
		require.ErrorIs(t, download(t, s, addr, DownloadRequest{}).Execute(), ErrInternalResolution, host)
	}
	origin.Close()
	require.Zero(t, connections.Load())
	require.ErrorIs(t, download(t, s, origin.URL, DownloadRequest{}).Execute(), ErrInternalResolution)
	require.True(t, IsDownloadError(download(t, s, "http://does-not-exist.invalid", DownloadRequest{}).Execute()))

	// An allowed destination that stops listening is a network failure.
	config.Update(func(c *config.Configuration) { c.Api.RemoteDownloadAllowlist = []string{"127.0.0.1"} })
	err := download(t, s, origin.URL, DownloadRequest{}).Execute()
	require.ErrorIs(t, err, ErrDownloadFailed)
	require.True(t, IsDownloadError(err))
}

func TestConnectionRechecksDestination(t *testing.T) {
	config.Set(&config.Configuration{AuthenticationToken: rand.Text()})
	for _, addr := range []string{"127.0.0.1:80", "[::1]:80", "10.0.0.1:443", "100.64.0.1:80", "[fe80::1%lo]:80", "[64:ff9b::7f00:1]:80"} {
		require.ErrorIs(t, checkConnection(t.Context(), "tcp", addr, nil), ErrInternalResolution, addr)
	}
	for _, addr := range []string{"1.1.1.1:443", "[2606:4700:4700::1111]:443"} {
		require.NoError(t, checkConnection(t.Context(), "tcp", addr, nil), addr)
	}
	config.Update(func(c *config.Configuration) {
		c.Api.RemoteDownloadAllowlist = []string{"100.64.0.0/10", "internal.example."}
	})
	for _, addr := range []string{"100.64.0.1:80", "100.127.255.254:443", "1.1.1.1:443"} {
		require.NoError(t, checkConnection(t.Context(), "tcp", addr, nil), addr)
	}
	host := func(h string) context.Context { return context.WithValue(t.Context(), dialHostKey{}, h) }
	require.NoError(t, checkConnection(host("internal.example"), "tcp", "10.0.0.1:80", nil))
	require.ErrorIs(t, checkConnection(host("other.example"), "tcp", "10.0.0.1:80", nil), ErrInternalResolution)
	require.ErrorIs(t, checkConnection(t.Context(), "tcp", "10.0.0.1:80", nil), ErrInternalResolution)
}

func TestDownloadFilenameAndContent(t *testing.T) {
	file := rand.Text() + ".txt"
	payload := strings.Repeat(rand.Text(), 4096)
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	_, err := io.WriteString(zw, payload)
	require.NoError(t, err)
	require.NoError(t, zw.Close())

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", "attachment; filename=\"../../"+file+"\"")
		body := payload
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			body = compressed.String()
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(origin.Close)

	for _, dir := range []string{"/chosen/dir", "chosen/dir", ""} {
		s := pullServer(t)
		dl := download(t, s, origin.URL, DownloadRequest{Directory: dir, UseHeader: true})
		require.NoError(t, dl.Execute())
		root := s.Filesystem().Path()
		got, err := os.ReadFile(filepath.Join(root, dir, file))
		require.NoError(t, err)
		require.Equal(t, payload, string(got))
		require.NoFileExists(t, filepath.Join(filepath.Dir(root), file))
	}
	s := pullServer(t, file)
	for _, req := range []DownloadRequest{{FileName: file}, {UseHeader: true}} {
		err := download(t, s, origin.URL, req).Execute()
		require.True(t, filesystem.IsErrorCode(err, filesystem.ErrCodeDenylistFile), "got %v", err)
		require.NoFileExists(t, filepath.Join(s.Filesystem().Path(), file))
	}
}

func TestDownloadLimitAndCancellation(t *testing.T) {
	s := pullServer(t)
	var requests atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) }))
	t.Cleanup(origin.Close)
	for range maxServerDownloads {
		download(t, s, origin.URL, DownloadRequest{})
	}
	_, err := New(s, DownloadRequest{})
	require.ErrorIs(t, err, ErrDownloadLimit)

	cancelled := ByServer(s.ID())[0]
	cancelled.acquireFilesystem = func(context.Context) (*filesystem.Filesystem, func(), error) {
		t.Fatal("cancelled download acquired a filesystem")
		return nil, nil, nil
	}
	cancelled.Cancel()
	require.ErrorIs(t, cancelled.Execute(), context.Canceled)
	require.Zero(t, requests.Load())
	require.Nil(t, ByID(cancelled.Identifier))
	download(t, s, origin.URL, DownloadRequest{})
	require.Len(t, ByServer(s.ID()), maxServerDownloads)
	for _, dl := range ByServer(s.ID()) {
		dl.Cancel()
	}
	instance.mu.RLock()
	_, tracked := instance.serverCache[s.ID()]
	instance.mu.RUnlock()
	require.False(t, tracked)
}

func TestAsyncDownloadPinsFilesystemUntilBackgroundWriteCompletes(t *testing.T) {
	s := pullServer(t)
	current := s.Filesystem()
	first, second := rand.Text(), rand.Text()
	var requests atomic.Int32
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := first
		if requests.Add(1) > 1 {
			body = second
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.(http.Flusher).Flush()
		<-release
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(unblock)
	u, err := url.Parse(origin.URL + "/file")
	require.NoError(t, err)
	var gate sync.RWMutex
	acquired := make(chan struct{}, 1)
	start := func() <-chan error {
		dl := &Download{server: s, req: DownloadRequest{URL: u}}
		dl.acquireFilesystem = func(context.Context) (*filesystem.Filesystem, func(), error) {
			gate.RLock()
			acquired <- struct{}{}
			return current, gate.RUnlock, nil
		}
		done := make(chan error, 1)
		go func() { done <- dl.Execute() }()
		select {
		case <-acquired:
		case <-time.After(5 * time.Second):
			t.Fatal("download did not acquire a filesystem")
		}
		return done
	}
	check := func(done <-chan error, want string) {
		require.NoError(t, <-done)
		contents, err := os.ReadFile(filepath.Join(current.Path(), "file"))
		require.NoError(t, err)
		require.Equal(t, want, string(contents))
	}
	done := start()
	require.False(t, gate.TryLock(), "restore could replace the filesystem during a download")
	unblock()
	check(done, first)

	require.True(t, gate.TryLock(), "download did not release its filesystem")
	current, err = filesystem.New(t.TempDir(), 0, nil)
	gate.Unlock()
	require.NoError(t, err)
	t.Cleanup(func() { _ = current.UnixFS().Close() })
	check(start(), second)
}
