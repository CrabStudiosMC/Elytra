package cron

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/apex/log"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server/backup"
)

type failingIntegrityConfigProvider struct{}

func (failingIntegrityConfigProvider) GetServerRusticConfig(context.Context, string, string) (remote.RusticBackupRequest, error) {
	return remote.RusticBackupRequest{}, errors.New("panel unavailable")
}

func TestOpenRusticRepositoriesReportsConfigurationFailures(t *testing.T) {
	repos, failures := backup.OpenIntegrityRepositories(context.Background(), failingIntegrityConfigProvider{}, "server", log.WithField("test", true))
	if len(repos) != 0 {
		t.Fatalf("expected no repositories, got %d", len(repos))
	}
	if len(failures) != 2 {
		t.Fatalf("expected both configuration failures, got %#v", failures)
	}
}

func TestCheckMode(t *testing.T) {
	tests := map[int]string{0: "index", 5: "subset-5", 100: "full", 7: "subset"}
	for subset, expected := range tests {
		if actual := checkMode(subset); actual != expected {
			t.Fatalf("checkMode(%d) = %q, want %q", subset, actual, expected)
		}
	}
}

func TestScheduledIntegrityRepositoryUsesTheConfiguredReadEndpoint(t *testing.T) {
	profileBase := t.TempDir()
	t.Setenv("TMPDIR", profileBase)
	workerPaths := make(chan string, 1)
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerPaths <- r.URL.Path
		_, _ = io.WriteString(w, "read through Worker")
	}))
	defer worker.Close()
	panel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response := remote.RusticBackupRequest{}
		if r.URL.Query().Get("type") == "s3" {
			response = remote.RusticBackupRequest{
				BackupType: "s3", RepositoryPassword: "password",
				S3Credentials: &remote.S3Credentials{
					Bucket: "backups", Region: "us-east-1", Endpoint: "https://origin.invalid",
					ReadEndpoint: worker.URL, AccessKeyID: "key", SecretAccessKey: "secret",
				},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer panel.Close()
	repositories, failures := backup.OpenIntegrityRepositories(context.Background(), remote.New(panel.URL, remote.WithHttpClient(panel.Client())), "server-1", log.WithField("test", true))
	defer closeAll(repositories)
	require.Empty(t, failures)
	require.Len(t, repositories, 1)
	profiles, err := filepath.Glob(filepath.Join(profileBase, backup.TempPrefix+"s3-*", "elytra-configured.toml"))
	require.NoError(t, err)
	require.Len(t, profiles, 1)
	contents, err := os.ReadFile(profiles[0])
	require.NoError(t, err)
	endpoint := ""
	for _, line := range strings.Split(string(contents), "\n") {
		if value, ok := strings.CutPrefix(line, "endpoint = "); ok {
			endpoint, err = strconv.Unquote(value)
			require.NoError(t, err)
		}
	}
	require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"), "scheduled checks must use their read-routing proxy")
	response, err := http.Get(endpoint + "/backups/rustic-repos/server-1/config")
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "read through Worker", string(body))
	require.Equal(t, "/rustic-repos/server-1/config", <-workerPaths)
}
