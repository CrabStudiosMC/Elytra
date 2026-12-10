package router

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
)

type delayedMultipartBody struct {
	r       io.Reader
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *delayedMultipartBody) Read(p []byte) (int, error) {
	b.once.Do(func() {
		close(b.started)
		<-b.release
	})
	return b.r.Read(p)
}

func (*delayedMultipartBody) Close() error { return nil }

func TestSignedUploadDoesNotHoldFilesystemGateWhileParsingMultipart(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "signed-upload-gate-test"
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.Data = filepath.Join(t.TempDir(), "volumes")
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	config.Set(cfg)

	serverID := uuid.NewString()
	settings, err := json.Marshal(map[string]any{"uuid": serverID})
	require.NoError(t, err)
	manager := server.NewEmptyManager(nil)
	srv, err := manager.InitServer(remote.ServerConfigurationResponse{
		Settings:             settings,
		ProcessConfiguration: &remote.ProcessConfiguration{},
	})
	require.NoError(t, err)
	defer srv.Filesystem().UnixFS().Close()
	manager.Add(srv)

	now := time.Now().Add(2 * time.Second)
	payload := tokens.UploadPayload{
		Payload: jwt.Payload{
			IssuedAt:       jwt.NumericDate(now),
			ExpirationTime: jwt.NumericDate(now.Add(time.Hour)),
		},
		Scoped:     tokens.Scoped{Scope: string(tokens.FileUpload)},
		ServerUuid: serverID,
		UserUuid:   uuid.NewString(),
		UniqueId:   uuid.NewString(),
	}
	signed, err := jwt.Sign(payload, config.GetJwtAlgorithm())
	require.NoError(t, err)

	var multipartData bytes.Buffer
	multipartWriter := multipart.NewWriter(&multipartData)
	require.NoError(t, multipartWriter.WriteField("metadata", "parse-only"))
	require.NoError(t, multipartWriter.Close())
	body := &delayedMultipartBody{
		r:       bytes.NewReader(multipartData.Bytes()),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	req := httptest.NewRequest(http.MethodPost, "/upload/file?token="+url.QueryEscape(string(signed)), body)
	req.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	recorder := httptest.NewRecorder()
	router := gin.New()
	router.Use(middleware.AttachServerManager(manager))
	router.POST("/upload/file", postServerUploadFiles)
	requestDone := make(chan struct{})
	go func() {
		router.ServeHTTP(recorder, req)
		close(requestDone)
	}()
	<-body.started

	// Multipart parsing is blocked on the request body, but it has not touched
	// the live server root. Restore/deletion must therefore acquire immediately.
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	exclusive, err := srv.AcquireExclusiveFilesystemLeaseContext(ctx)
	cancel()
	require.NoError(t, err)

	close(body.release)
	select {
	case <-requestDone:
	case <-time.After(time.Second):
		t.Fatal("multipart request did not finish parsing")
	}
	exclusive.Release()
	require.Equal(t, http.StatusBadRequest, recorder.Code)
}
