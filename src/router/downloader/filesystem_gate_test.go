package downloader

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestAsyncDownloadPinsFilesystemUntilBackgroundWriteCompletes(t *testing.T) {
	oldClient := client
	t.Cleanup(func() { client = oldClient })
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "filesystem-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	oldRoot := filepath.Join(t.TempDir(), "old")
	newRoot := filepath.Join(t.TempDir(), "new")
	oldFS, err := filesystem.New(oldRoot, 0, nil)
	require.NoError(t, err)
	newFS, err := filesystem.New(newRoot, 0, nil)
	require.NoError(t, err)

	srv, err := server.New(nil)
	require.NoError(t, err)
	downloadURL, err := url.Parse("https://example.invalid/file")
	require.NoError(t, err)

	var gate sync.RWMutex
	current := oldFS
	leaseAcquired := make(chan struct{})
	var acquiredOnce sync.Once
	acquire := func(context.Context) (*filesystem.Filesystem, func(), error) {
		gate.RLock()
		acquiredOnce.Do(func() { close(leaseAcquired) })
		return current, gate.RUnlock, nil
	}

	bodyReader, bodyWriter := io.Pipe()
	client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Body:          bodyReader,
			ContentLength: int64(len("first-generation")),
			Header:        make(http.Header),
		}, nil
	})}

	dl := &Download{
		Identifier:        "download-generation-one",
		req:               DownloadRequest{URL: downloadURL, FileName: "download.txt"},
		server:            srv,
		acquireFilesystem: acquire,
	}
	downloadDone := make(chan error, 1)
	go func() { downloadDone <- dl.Execute() }()
	<-leaseAcquired

	restoreAcquired := make(chan struct{})
	go func() {
		gate.Lock()
		current = newFS
		close(restoreAcquired)
		gate.Unlock()
	}()
	select {
	case <-restoreAcquired:
		t.Fatal("restore gate acquired while the asynchronous download still held its write lease")
	case <-time.After(100 * time.Millisecond):
	}

	_, err = bodyWriter.Write([]byte("first-generation"))
	require.NoError(t, err)
	require.NoError(t, bodyWriter.Close())
	require.NoError(t, <-downloadDone)
	<-restoreAcquired

	contents, err := os.ReadFile(filepath.Join(oldRoot, "download.txt"))
	require.NoError(t, err)
	require.Equal(t, "first-generation", string(contents))

	client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Body:          io.NopCloser(strings.NewReader("second-generation")),
			ContentLength: int64(len("second-generation")),
			Header:        make(http.Header),
		}, nil
	})}
	dl = &Download{
		Identifier:        "download-generation-two",
		req:               DownloadRequest{URL: downloadURL, FileName: "download.txt"},
		server:            srv,
		acquireFilesystem: acquire,
	}
	require.NoError(t, dl.Execute())
	contents, err = os.ReadFile(filepath.Join(newRoot, "download.txt"))
	require.NoError(t, err)
	require.Equal(t, "second-generation", string(contents))
}

func TestCancelBeforeExecuteIsStickyAndNeverWrites(t *testing.T) {
	oldClient := client
	t.Cleanup(func() { client = oldClient })

	srv, err := server.New(nil)
	require.NoError(t, err)
	downloadURL, err := url.Parse("https://example.invalid/file")
	require.NoError(t, err)

	var requests atomic.Int32
	client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		requests.Add(1)
		return nil, errors.New("request should not start after cancellation")
	})}

	dl, err := New(srv, DownloadRequest{URL: downloadURL, FileName: "must-not-exist.txt"})
	require.NoError(t, err)
	var filesystemAcquisitions atomic.Int32
	dl.acquireFilesystem = func(context.Context) (*filesystem.Filesystem, func(), error) {
		filesystemAcquisitions.Add(1)
		return nil, func() {}, nil
	}

	// Restore/deletion can observe and cancel the tracked Download immediately
	// after New returns, before its asynchronous goroutine reaches Execute.
	dl.Cancel()
	require.ErrorIs(t, dl.Execute(), context.Canceled)
	require.Zero(t, requests.Load())
	require.Zero(t, filesystemAcquisitions.Load())
	require.Nil(t, ByID(dl.Identifier))
}
