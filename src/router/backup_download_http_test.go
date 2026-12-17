package router

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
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
	"github.com/pyrohost/elytra/src/server/backup"
)

func TestBackupDownloadLimits(t *testing.T) {
	policy := newBackupDownloadPolicy(config.Backups{})
	require.Equal(t, defaultConcurrentBackupDownloads, cap(policy.guard.slots))
	require.Equal(t, defaultBackupDownloadAdmissionTimeout, policy.admissionTimeout)
	require.Equal(t, defaultBackupDownloadTimeout, policy.downloadTimeout)
	require.Equal(t, defaultBackupDownloadWriteIdleTimeout, policy.writeIdleTimeout)
	policy = newBackupDownloadPolicy(config.Backups{DownloadConcurrency: 1000, DownloadAdmissionTimeout: 1000, DownloadTimeout: 60 * 24 * 3600, DownloadWriteIdleTimeout: 10000})
	require.Equal(t, 64, cap(policy.guard.slots))
	require.Equal(t, 5*time.Minute, policy.admissionTimeout)
	require.Equal(t, maxBackupDownloadTimeout, policy.downloadTimeout)
	require.Equal(t, time.Hour, policy.writeIdleTimeout)
}

func TestBackupDownloadGuard(t *testing.T) {
	guard := newBackupDownloadGuard(0)
	first, err := guard.Acquire(t.Context())
	require.NoError(t, err)
	second, ok := guard.TryAcquire()
	require.True(t, ok)
	defer second.Release()
	started := time.Now()
	rejected, ok := guard.TryAcquire()
	require.False(t, ok)
	require.Nil(t, rejected)
	require.Less(t, time.Since(started), 100*time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = guard.Acquire(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ctx, stop := context.WithCancel(t.Context())
	stop()
	_, err = guard.Acquire(ctx)
	require.ErrorIs(t, err, context.Canceled)

	first.Release()
	first.Release()
	replacement, ok := guard.TryAcquire()
	require.True(t, ok)
	defer replacement.Release()
	_, ok = guard.TryAcquire()
	require.False(t, ok, "double release freed another slot")
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
	err       error
}

func (r *deadlineRecorder) SetWriteDeadline(deadline time.Time) error {
	r.deadlines = append(r.deadlines, deadline)
	return r.err
}

func TestBackupDownloadWriteDeadline(t *testing.T) {
	recorder := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	writer := newBackupDownloadResponseWriter(recorder, recorder, 2*time.Minute)
	before := time.Now().Add(2 * time.Minute)
	for _, chunk := range []string{"first", "second"} {
		_, err := writer.Write([]byte(chunk))
		require.NoError(t, err)
	}
	writer.clearDeadline()
	require.Len(t, recorder.deadlines, 3)
	require.False(t, recorder.deadlines[0].Before(before))
	require.False(t, recorder.deadlines[1].Before(recorder.deadlines[0]))
	require.True(t, recorder.deadlines[2].IsZero())

	recorder.err = errors.New("deadline failure")
	_, err := writer.Write([]byte("blocked"))
	require.ErrorIs(t, err, recorder.err)
	require.Equal(t, "firstsecond", recorder.Body.String())
}

type rusticDownloadPreparerStub struct {
	events     []string
	prepareErr error
	closeErr   error
}

func (s *rusticDownloadPreparerStub) PrepareDownload(context.Context, []string) (*backup.PreparedRusticDownload, error) {
	s.events = append(s.events, "prepare")
	if s.prepareErr != nil {
		return nil, s.prepareErr
	}
	return &backup.PreparedRusticDownload{}, nil
}

func (s *rusticDownloadPreparerStub) Close() error {
	s.events = append(s.events, "repository-close")
	return s.closeErr
}

func TestBackupDownloadPreStreamFailureIsJSONNotAttachment(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(middleware.CaptureErrors())
	engine.GET("/download", func(c *gin.Context) {
		c.Header("Content-Disposition", `attachment; filename="backup.tar.gz"`)
		c.Header("Content-Type", "application/gzip")
		c.Header("X-Accel-Buffering", "no")
		clearBackupDownloadHeaders(c)
		middleware.CaptureAndAbort(c, errors.New("rustic failed before stdout"))
	})

	res := sendRequest(engine, httptest.NewRequest(http.MethodGet, "/download", nil))
	require.Equal(t, http.StatusInternalServerError, res.Code)
	require.Empty(t, res.Header().Get("Content-Disposition"))
	require.Contains(t, res.Header().Get("Content-Type"), "application/json")
	require.Contains(t, res.Body.String(), `"error"`)
}

func TestBackupDownloadBusyResponses(t *testing.T) {
	for _, tc := range []struct {
		abort   func(*gin.Context, time.Duration)
		message string
	}{
		{abortBackupRepositoryBusy, "repository is busy with another operation"},
		{abortBackupDownloadAdmission, "download capacity is currently busy"},
	} {
		res := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(res)
		tc.abort(c, 30*time.Second)
		require.Equal(t, http.StatusServiceUnavailable, res.Code)
		require.Equal(t, "30", res.Header().Get("Retry-After"))
		require.Contains(t, res.Body.String(), tc.message)
	}
}

func TestPrepareRusticBackupDownload(t *testing.T) {
	failure := errors.New("failed")
	released := []string{"prepare", "repository-close", "lease-release"}
	for _, tc := range []struct {
		name                 string
		prepareErr, closeErr error
		events               []string
	}{
		{"ready", nil, nil, released},
		{"staging failed", failure, nil, []string{"prepare"}},
		{"cleanup failed", nil, failure, released},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &rusticDownloadPreparerStub{prepareErr: tc.prepareErr, closeErr: tc.closeErr}
			prepared, err := prepareRusticBackupDownload(t.Context(), source, nil, func() { source.events = append(source.events, "lease-release") })
			require.Equal(t, tc.events, source.events)
			if tc.prepareErr != nil || tc.closeErr != nil {
				require.ErrorIs(t, err, failure)
				require.Nil(t, prepared)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, prepared)
			defer prepared.Close()
		})
	}
}

func TestBackupDownloadScopeAndReplay(t *testing.T) {
	manager, s := newRouterServer(t, newRouterConfig(t), 0)
	engine := Configure(manager, remote.New("http://127.0.0.1"), nil)
	const full = "/download/backup"
	const files = full + "/files"
	for _, tc := range []struct {
		scope          tokens.JwtScope
		wrong, correct string
	}{
		{tokens.BackupFiles, full, files},
		{tokens.BackupDownload, files, full},
	} {
		t.Run(string(tc.scope), func(t *testing.T) {
			signed, err := jwt.Sign(tokens.BackupPayload{
				Payload: jwt.Payload{IssuedAt: jwt.NumericDate(time.Now().Add(2 * time.Second)), ExpirationTime: jwt.NumericDate(time.Now().Add(time.Minute))},
				Scoped:  tokens.Scoped{Scope: string(tc.scope)}, ServerUuid: s.ID(), UserUuid: uuid.NewString(), UniqueId: uuid.NewString(),
				BackupUuid: "invalid-backup-uuid-test-sentinel",
			}, config.GetJwtAlgorithm())
			require.NoError(t, err)
			get := func(route, byteRange string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodGet, route+"?token="+url.QueryEscape(string(signed))+"&browse=true&snapshot_path=ignored", nil)
				if byteRange != "" {
					req.Header.Set("Range", byteRange)
				}
				return sendRequest(engine, req)
			}
			require.Equal(t, http.StatusNotFound, get(tc.wrong, "").Code)
			if tc.scope == tokens.BackupFiles {
				ranged := get(tc.correct, "bytes=0-1023")
				require.Equal(t, http.StatusRequestedRangeNotSatisfiable, ranged.Code)
				require.Equal(t, "none", ranged.Header().Get("Accept-Ranges"))
			}
			// Only the correct request reaches UUID validation and consumes the token.
			require.Equal(t, http.StatusInternalServerError, get(tc.correct, "").Code)
			require.Equal(t, http.StatusNotFound, get(tc.correct, "").Code)
		})
	}
}

type snapshotPanel struct {
	remote.Client
	repo remote.RusticBackupRequest
}

func (p snapshotPanel) GetServerRusticConfig(context.Context, string, string) (remote.RusticBackupRequest, error) {
	return p.repo, nil
}

func TestSelectiveRusticDownloads(t *testing.T) {
	if _, err := exec.LookPath("rustic"); err != nil {
		t.Skip("requires rustic")
	}
	panel := snapshotPanel{repo: remote.RusticBackupRequest{RepositoryPath: t.TempDir(), RepositoryPassword: uuid.NewString()}}
	cfg := newRouterConfig(t)
	cfg.System.TmpDirectory = t.TempDir()
	cfg.System.Backups.Rustic.Local.RepositoryPath = panel.repo.RepositoryPath
	manager, s := newRouterServer(t, cfg, 0)
	engine := Configure(manager, panel, nil)
	serverID, backupID := s.ID(), uuid.NewString()
	repo, err := backup.NewLocalRepository(backup.Config{LocalPath: panel.repo.RepositoryPath, Password: panel.repo.RepositoryPassword, ServerUUID: serverID, BackupType: "local"})
	require.NoError(t, err)
	defer repo.Close()
	ctx := t.Context()
	require.NoError(t, repo.Initialize(ctx))
	source := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(source, "world/region"), 0700))
	nested := "world/region/" + uuid.NewString() + ".mca"
	second := uuid.NewString()
	require.NoError(t, os.MkdirAll(filepath.Join(source, second), 0700))
	other := uuid.NewString()
	files := map[string]string{nested: uuid.NewString(), "world/level.dat": uuid.NewString(), other: uuid.NewString(), second + "/level.dat": uuid.NewString()}
	for name, contents := range files {
		require.NoError(t, os.WriteFile(filepath.Join(source, name), []byte(contents), 0600))
	}
	snapshot, err := repo.CreateSnapshot(ctx, source, map[string]string{"server_uuid": serverID, "backup_uuid": backupID, "type": "server_backup"}, "")
	require.NoError(t, err)
	// The source has changed since the snapshot and must stay untouched.
	changed := []byte(uuid.NewString())
	require.NoError(t, os.WriteFile(filepath.Join(source, nested), changed, 0600))

	request := func(scope tokens.JwtScope, selection string, browse bool, more ...string) *httptest.ResponseRecorder {
		t.Helper()
		endpoint := "/download/backup"
		if scope == tokens.BackupFiles {
			endpoint += "/files"
		}
		signed, err := jwt.Sign(tokens.BackupPayload{
			Payload:        jwt.Payload{IssuedAt: jwt.NumericDate(time.Now().Add(2 * time.Second)), ExpirationTime: jwt.NumericDate(time.Now().Add(time.Minute))},
			Scoped:         tokens.Scoped{Scope: string(scope)},
			ServerUuid:     serverID,
			BackupUuid:     backupID,
			UserUuid:       uuid.NewString(),
			UniqueId:       uuid.NewString(),
			SnapshotId:     snapshot.ID,
			BackupDisk:     "rustic_local",
			RepositoryType: "local",
			SnapshotPaths:  append([]string{selection}, more...),
			Browse:         browse,
		}, config.GetJwtAlgorithm())
		require.NoError(t, err)
		if scope == tokens.BackupFiles && !browse {
			form := url.Values{"token": {string(signed)}}
			req := httptest.NewRequest(http.MethodPost, endpoint+"?snapshot_path="+other, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			return sendRequest(engine, req)
		}
		return sendRequest(engine, httptest.NewRequest(http.MethodGet, endpoint+"?token="+url.QueryEscape(string(signed))+"&snapshot_path="+other, nil))
	}
	for dir, child := range map[string]string{"": "world", "world": "region", "world/region": filepath.Base(nested)} {
		res := request(tokens.BackupFiles, dir, true)
		require.Equal(t, 200, res.Code, res.Body.String())
		var entries []backup.SnapshotEntry
		require.NoError(t, json.Unmarshal(res.Body.Bytes(), &entries))
		require.True(t, slices.ContainsFunc(entries, func(entry backup.SnapshotEntry) bool { return entry.Name == child }))
	}
	res := request(tokens.BackupFiles, nested, false)
	require.Equal(t, 200, res.Code, res.Body.String())
	require.Equal(t, files[nested], res.Body.String())
	require.Contains(t, res.Header().Get("Content-Disposition"), filepath.Base(nested))

	archive := func(res *httptest.ResponseRecorder) map[string]string {
		t.Helper()
		require.Equal(t, 200, res.Code)
		gz, err := gzip.NewReader(res.Body)
		require.NoError(t, err)
		tr := tar.NewReader(gz)
		got := map[string]string{}
		for {
			h, err := tr.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			if h.FileInfo().IsDir() {
				continue
			}
			data, err := io.ReadAll(tr)
			require.NoError(t, err)
			require.NotContains(t, got, h.Name)
			got[h.Name] = string(data)
		}
		require.NoError(t, gz.Close())
		return got
	}
	world := map[string]string{nested: files[nested], "world/level.dat": files["world/level.dat"]}
	require.Equal(t, world, archive(request(tokens.BackupFiles, "world", false)))
	require.Equal(t, files, archive(request(tokens.BackupDownload, "", false)))
	// A parent supersedes an already selected child. Both folders have a
	// level.dat and the unrelated root file must stay out of the archive.
	world[second+"/level.dat"] = files[second+"/level.dat"]
	require.Equal(t, world, archive(request(tokens.BackupFiles, nested, false, "world", second)))
	require.Equal(t, map[string]string{nested: files[nested], second + "/level.dat": files[second+"/level.dat"]},
		archive(request(tokens.BackupFiles, nested, false, second)))
	require.Equal(t, 404, request(tokens.BackupFiles, second, false, "../"+other).Code)
	require.Equal(t, 400, request(tokens.BackupFiles, "../", true).Code)
	require.Equal(t, 404, request(tokens.BackupFiles, "world/../"+other, false).Code)
	require.Equal(t, 404, request(tokens.BackupFiles, "/"+other, false).Code)
	require.Equal(t, 400, request(tokens.BackupFiles, "", false).Code)
	backupID = uuid.NewString()
	require.Equal(t, 404, request(tokens.BackupFiles, "world", true).Code)
	current, err := os.ReadFile(filepath.Join(source, nested))
	require.NoError(t, err)
	require.Equal(t, changed, current)
	stages, err := filepath.Glob(filepath.Join(cfg.System.TmpDirectory, "*", "*", "payload"))
	require.NoError(t, err)
	require.Empty(t, stages)
}
