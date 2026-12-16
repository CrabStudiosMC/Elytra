package router

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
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
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/router/tokens"
	"github.com/pyrohost/elytra/src/server/backup"
)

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
	engine, manager, _ := newBackupDownloadScopeTestRouter(t, panel)
	cfg := config.Get()
	cfg.System.TmpDirectory = t.TempDir()
	cfg.System.Backups.Rustic.Local.RepositoryPath = panel.repo.RepositoryPath
	config.Set(cfg)
	serverID, backupID := manager.Keys()[0], uuid.NewString()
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
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, req)
			return recorder
		}
		return performBackupDownloadScopeRequest(engine, endpoint, string(signed), "snapshot_path="+other, "")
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
