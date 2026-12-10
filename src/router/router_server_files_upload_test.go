package router

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/environment"
	"github.com/pyrohost/elytra/src/internal/database"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/middleware"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/filesystem"
)

const uploadTestServerUuid = "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee"

// countingBody counts the bytes a handler reads from a request body.
type countingBody struct {
	io.ReadCloser
	read *atomic.Int64
}

func (b countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.read.Add(int64(n))
	return n, err
}

var (
	testDatabaseOnce sync.Once
	testDatabaseErr  error
)

// initTestDatabase opens the activity database, which can only be opened once
// per process.
func initTestDatabase(t *testing.T) {
	t.Helper()
	testDatabaseOnce.Do(func() {
		dir, err := os.MkdirTemp("/tmp", "elytra-router-test")
		if err != nil {
			testDatabaseErr = err
			return
		}
		cfg := config.Get()
		cfg.System.RootDirectory = dir
		config.Set(cfg)
		testDatabaseErr = database.Initialize()
	})
	require.NoError(t, testDatabaseErr)
}

type uploadTest struct {
	url     string
	root    string
	read    *atomic.Int64
	server  *server.Server
	handler http.Handler
	temp    string
}

// newUploadTest starts the router with one server whose files live in a
// temporary directory. uploadLimit is in MiB and diskLimit in MiB (0 is
// unlimited).
func newUploadTest(t *testing.T, uploadLimit int64, diskLimit int64) *uploadTest {
	t.Helper()
	staging := t.TempDir()
	previous := config.GetIfConfigured()
	t.Cleanup(func() {
		if previous != nil {
			config.Set(previous)
		}
	})

	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = "test-token"
	cfg.PanelLocation = "http://panel.test"
	cfg.System.Data = t.TempDir()
	cfg.System.RootDirectory = t.TempDir()
	cfg.System.User.Uid = os.Getuid()
	cfg.System.User.Gid = os.Getgid()
	cfg.Api.UploadLimit = uploadLimit
	config.Set(cfg)
	initTestDatabase(t)

	settings, err := json.Marshal(map[string]any{
		"uuid":  uploadTestServerUuid,
		"build": map[string]any{"disk_space": diskLimit},
	})
	require.NoError(t, err)
	manager := server.NewEmptyManager(nil)
	s, err := manager.InitServer(remote.ServerConfigurationResponse{Settings: settings, ProcessConfiguration: &remote.ProcessConfiguration{}})
	require.NoError(t, err)
	t.Cleanup(func() { s.CtxCancel(); _ = s.Filesystem().UnixFS().Close() })
	manager.Add(s)

	read := &atomic.Int64{}
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(middleware.AttachRequestID(), middleware.AttachServerManager(manager), middleware.CaptureErrors())
	engine.POST("/upload/file", postServerUploadFiles)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = countingBody{ReadCloser: r.Body, read: read}
		engine.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("TMPDIR", staging)
	return &uploadTest{url: srv.URL, root: s.Filesystem().Path(), read: read, server: s, handler: engine, temp: staging}
}

func (u *uploadTest) token(t *testing.T) string {
	t.Helper()
	// Match the second precision used by upload tokens.
	now := time.Now().Add(time.Second * 2)
	payload := tokens.UploadPayload{
		Payload: jwt.Payload{
			IssuedAt:       jwt.NumericDate(now),
			ExpirationTime: jwt.NumericDate(now.Add(time.Minute * 15)),
		},
		Scoped:     tokens.Scoped{Scope: string(tokens.FileUpload)},
		ServerUuid: uploadTestServerUuid,
		UserUuid:   "cccccccc-cccc-4ccc-8ccc-cccccccccccc",
		UniqueId:   uuid.NewString(),
	}
	token, err := jwt.Sign(&payload, config.GetJwtAlgorithm())
	require.NoError(t, err)
	return string(token)
}

// upload posts the files, keyed by name, and returns the response status and
// the size of the request body.
func (u *uploadTest) upload(t *testing.T, files map[string][]byte) (int, int64) {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for name, content := range files {
		part, err := mw.CreateFormFile("files", name)
		require.NoError(t, err)
		_, err = part.Write(content)
		require.NoError(t, err)
	}
	require.NoError(t, mw.Close())
	size := int64(body.Len())

	req, err := http.NewRequest(http.MethodPost, u.url+"/upload/file?directory=/uploads&token="+u.token(t), &body)
	require.NoError(t, err)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		// The server may close the connection before reading all of the body.
		return 0, size
	}
	_ = res.Body.Close()
	return res.StatusCode, size
}

func TestUploadWritesFiles(t *testing.T) {
	u := newUploadTest(t, 1, 0)

	status, _ := u.upload(t, map[string][]byte{
		"a.txt": []byte("first"),
		"b.txt": []byte("second"),
	})
	require.Equal(t, http.StatusOK, status)

	for name, want := range map[string]string{"a.txt": "first", "b.txt": "second"} {
		got, err := os.ReadFile(filepath.Join(u.root, "uploads", name))
		require.NoError(t, err)
		require.Equal(t, want, string(got))
	}
}

// A file over the upload limit is refused once the limit is passed.
func TestUploadRejectsFileOverLimit(t *testing.T) {
	u := newUploadTest(t, 1, 0)

	status, size := u.upload(t, map[string][]byte{"big.bin": bytes.Repeat([]byte("a"), 40<<20)})
	if status != 0 {
		require.Equal(t, http.StatusBadRequest, status)
	}
	require.Less(t, u.read.Load(), size/2, "read %d of %d request body bytes before refusing the file", u.read.Load(), size)

	_, err := os.Stat(filepath.Join(u.root, "uploads", "big.bin"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Uploads count against the server's disk limit while they are written.
func TestUploadRespectsDiskLimit(t *testing.T) {
	u := newUploadTest(t, 10, 1)

	status, _ := u.upload(t, map[string][]byte{"big.bin": bytes.Repeat([]byte("a"), 2<<20)})
	require.GreaterOrEqual(t, status, http.StatusBadRequest)

	_, err := os.Stat(filepath.Join(u.root, "uploads", "big.bin"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestUploadStagingIsCleanedAfterRejection(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	status, _ := u.upload(t, map[string][]byte{"too-big.bin": bytes.Repeat([]byte("x"), 2<<20)})
	require.Equal(t, http.StatusBadRequest, status)
	files, err := os.ReadDir(u.temp)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestUploadDoesNotHoldFilesystemGateWhileReadingFile(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	started := make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := handleFileUpload(ctx, "cancelled.txt", u.server, reader, 1024, nil)
		result <- err
	}()
	go func() {
		_, _ = writer.Write([]byte("first chunk"))
		close(started)
	}()
	<-started
	gateContext, stop := context.WithTimeout(context.Background(), 250*time.Millisecond)
	lease, err := u.server.AcquireExclusiveFilesystemLeaseContext(gateContext)
	stop()
	require.NoError(t, err)
	cancel()
	require.NoError(t, writer.Close())
	require.ErrorIs(t, <-result, context.Canceled)
	lease.Release()
	require.NoFileExists(t, filepath.Join(u.root, "cancelled.txt"))
	files, err := os.ReadDir(u.temp)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestUploadAdmissionCancellationDoesNotReadBody(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	for range cap(uploadSlots) {
		uploadSlots <- struct{}{}
	}
	defer func() {
		for range cap(uploadSlots) {
			<-uploadSlots
		}
	}()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), bytes.NewReader([]byte("unread body"))).WithContext(ctx)
	reads := &atomic.Int64{}
	request.Body = countingBody{ReadCloser: request.Body, read: reads}
	response := httptest.NewRecorder()
	u.handler.ServeHTTP(response, request)
	require.GreaterOrEqual(t, response.Code, http.StatusBadRequest)
	require.Zero(t, reads.Load())
}

func TestUploadBoundsIgnoredPartsAndHeaders(t *testing.T) {
	for _, kind := range []string{"field", "header", "part-count"} {
		t.Run(kind, func(t *testing.T) {
			u := newUploadTest(t, 1, 0)
			var body bytes.Buffer
			mw := multipart.NewWriter(&body)
			switch kind {
			case "field":
				require.NoError(t, mw.WriteField("metadata", string(bytes.Repeat([]byte("x"), 40<<20))))
			case "header":
				part, err := mw.CreatePart(textproto.MIMEHeader{
					"Content-Disposition": {`form-data; name="files"; filename="x.txt"`},
					"X-Large-Header":      {string(bytes.Repeat([]byte("x"), 11<<20))},
				})
				require.NoError(t, err)
				_, err = part.Write(bytes.Repeat([]byte("x"), 40<<20))
				require.NoError(t, err)
			case "part-count":
				for range 1001 {
					require.NoError(t, mw.WriteField("metadata", ""))
				}
			}
			require.NoError(t, mw.Close())
			size := body.Len()
			request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), &body)
			request.Header.Set("Content-Type", mw.FormDataContentType())
			reads := &atomic.Int64{}
			request.Body = countingBody{ReadCloser: request.Body, read: reads}
			response := httptest.NewRecorder()
			u.handler.ServeHTTP(response, request)
			require.Equal(t, http.StatusBadRequest, response.Code)
			if kind != "part-count" {
				require.Less(t, reads.Load(), int64(size/2))
			}
			files, err := os.ReadDir(u.temp)
			require.NoError(t, err)
			require.Empty(t, files)
		})
	}
}

func TestUploadRechecksDiskQuotaBeforeCommittingStagedFile(t *testing.T) {
	u := newUploadTest(t, 1, 1)
	payload := bytes.Repeat([]byte("x"), (1<<20)+1)
	_, err := handleFileUpload(context.Background(), "quota.bin", u.server, bytes.NewReader(payload), int64(len(payload)), nil)
	require.True(t, filesystem.IsErrorCode(err, filesystem.ErrCodeDiskSpace), "got %v", err)
	require.NoFileExists(t, filepath.Join(u.root, "quota.bin"))
	files, err := os.ReadDir(u.temp)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestUploadCancellationUnblocksStalledBodyAndReleasesStaging(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	var prefix bytes.Buffer
	mw := multipart.NewWriter(&prefix)
	part, err := mw.CreateFormFile("files", "cancelled.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("incomplete body"))
	require.NoError(t, err)

	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), reader).WithContext(ctx)
	request.Header.Set("Content-Type", mw.FormDataContentType())
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		u.handler.ServeHTTP(response, request)
		close(done)
	}()
	_, err = writer.Write(prefix.Bytes())
	require.NoError(t, err)

	gateContext, stop := context.WithTimeout(context.Background(), 250*time.Millisecond)
	lease, err := u.server.AcquireExclusiveFilesystemLeaseContext(gateContext)
	stop()
	require.NoError(t, err)
	defer lease.Release()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled upload remained blocked on the request body")
	}
	require.Empty(t, uploadSlots)
	require.NoFileExists(t, filepath.Join(u.root, "cancelled.txt"))
	files, err := os.ReadDir(u.temp)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestUploadTooLargePreservesExistingFile(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	require.NoError(t, os.WriteFile(filepath.Join(u.root, "existing.txt"), []byte("original"), 0o600))
	_, err := handleFileUpload(context.Background(), "existing.txt", u.server, bytes.NewReader([]byte("replacement")), 3, nil)
	require.ErrorIs(t, err, errUploadTooLarge)
	content, err := os.ReadFile(filepath.Join(u.root, "existing.txt"))
	require.NoError(t, err)
	require.Equal(t, "original", string(content))
}

type uploadOfflineEnvironment struct {
	environment.ProcessEnvironment
}

func (uploadOfflineEnvironment) State() string                           { return environment.ProcessOfflineState }
func (uploadOfflineEnvironment) IsRunning(context.Context) (bool, error) { return false, nil }

func TestUploadRejectsFilesystemGenerationChange(t *testing.T) {
	for _, afterLastFile := range []bool{false, true} {
		t.Run(strconv.FormatBool(afterLastFile), func(t *testing.T) {
			u := newUploadTest(t, 1, 0)
			u.server.Environment = uploadOfflineEnvironment{}
			var body bytes.Buffer
			mw := multipart.NewWriter(&body)
			part, err := mw.CreateFormFile("files", "first.txt")
			require.NoError(t, err)
			_, err = part.Write([]byte("first generation"))
			require.NoError(t, err)
			var prefix, suffix []byte
			if afterLastFile {
				require.NoError(t, mw.Close())
				// Finish the part, but stall the final boundary's line ending.
				prefix = append([]byte(nil), body.Bytes()[:body.Len()-2]...)
				suffix = []byte("\r\n")
			} else {
				part, err = mw.CreateFormFile("files", "second.txt")
				require.NoError(t, err)
				prefix = append([]byte(nil), body.Bytes()...)
				body.Reset()
				_, err = part.Write([]byte("second generation"))
				require.NoError(t, err)
				require.NoError(t, mw.Close())
				suffix = append([]byte(nil), body.Bytes()...)
			}
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), reader).WithContext(ctx)
			request.Header.Set("Content-Type", mw.FormDataContentType())
			response := httptest.NewRecorder()
			done := make(chan struct{})
			go func() {
				u.handler.ServeHTTP(response, request)
				close(done)
			}()
			_, err = writer.Write(prefix)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				_, err := os.Stat(filepath.Join(u.root, "first.txt"))
				return err == nil
			}, 2*time.Second, time.Millisecond)

			// Commit and recover a real directory exchange while the client is idle.
			lease, err := u.server.AcquireExclusiveFilesystemLease()
			require.NoError(t, err)
			defer lease.Release()
			stage, err := os.MkdirTemp(filepath.Dir(u.root), "."+filepath.Base(u.root)+".restore-")
			require.NoError(t, err)
			liveIdentity, err := filesystem.ReadDirectoryIdentity(u.root)
			require.NoError(t, err)
			stageIdentity, err := filesystem.ReadDirectoryIdentity(stage)
			require.NoError(t, err)
			require.NoError(t, filesystem.AtomicExchangeDirectories(u.root, stage))
			lease.Release()
			outcome, err := u.server.RecoverRusticRestore(context.Background(), server.RusticRestoreOperation{
				LivePath: u.root, StagePath: stage, LiveIdentity: liveIdentity, StageIdentity: stageIdentity,
			})
			require.NoError(t, err)
			require.Equal(t, server.RusticRestoreRecoveryCompleted, outcome.Disposition)

			_, err = writer.Write(suffix)
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("upload did not finish after filesystem replacement")
			}
			require.Equal(t, http.StatusConflict, response.Code)
			require.NoFileExists(t, filepath.Join(u.root, "second.txt"))
		})
	}
}

type uploadDeadlineWriter struct {
	*httptest.ResponseRecorder
	mu       sync.Mutex
	deadline time.Time
}

func (w *uploadDeadlineWriter) SetReadDeadline(deadline time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deadline = deadline
	return nil
}

func TestUploadClearsNetworkDeadlineWhileWaitingForFilesystem(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	lease, err := u.server.AcquireExclusiveFilesystemLease()
	require.NoError(t, err)
	defer lease.Release()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("files", "file.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, mw.Close())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), &body).WithContext(ctx)
	request.Header.Set("Content-Type", mw.FormDataContentType())
	response := &uploadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})
	go func() {
		u.handler.ServeHTTP(response, request)
		close(done)
	}()
	require.Eventually(t, func() bool {
		files, err := os.ReadDir(u.temp)
		if err != nil || len(files) != 1 {
			return false
		}
		st, err := files[0].Info()
		return err == nil && st.Size() == 5
	}, time.Second, time.Millisecond)
	response.mu.Lock()
	deadline := response.deadline
	response.mu.Unlock()
	require.True(t, deadline.IsZero(), "network deadline remains armed while the server is waiting for its filesystem")
	lease.Release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("upload did not complete after releasing filesystem lease")
	}
	require.Equal(t, http.StatusOK, response.Code)
}

func TestUploadWaitsForStagingCapacity(t *testing.T) {
	u := newUploadTest(t, 1, 0)
	occupied := cap(uploadSlots)
	for range occupied {
		uploadSlots <- struct{}{}
	}
	defer func() {
		for range occupied {
			<-uploadSlots
		}
	}()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile("files", "queued.txt")
	require.NoError(t, err)
	_, err = part.Write([]byte("hello"))
	require.NoError(t, err)
	require.NoError(t, mw.Close())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := httptest.NewRequest(http.MethodPost, "/upload/file?token="+u.token(t), &body).WithContext(ctx)
	request.Header.Set("Content-Type", mw.FormDataContentType())
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		u.handler.ServeHTTP(response, request)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("upload was refused instead of waiting for staging capacity")
	case <-time.After(20 * time.Millisecond):
	}
	<-uploadSlots
	occupied--
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("upload did not resume when staging capacity became available")
	}
	require.Equal(t, http.StatusOK, response.Code)
	require.FileExists(t, filepath.Join(u.root, "queued.txt"))
}
