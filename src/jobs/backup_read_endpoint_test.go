package jobs

import (
	"context"
	"encoding/json"
	"fmt"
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

func TestMaintenanceRepositoryOpenersUseTheConfiguredReadEndpoint(t *testing.T) {
	openers := map[string]func(context.Context, remote.Client) (backup.Repository, error){
		"integrity": func(ctx context.Context, client remote.Client) (backup.Repository, error) {
			repositories, failures := backup.OpenIntegrityRepositories(ctx, client, "server-1", log.WithField("test", true))
			if len(failures) != 0 || len(repositories) != 1 {
				return nil, fmt.Errorf("unexpected integrity repositories: %d, failures: %v", len(repositories), failures)
			}
			return repositories[0].Repo, nil
		},
		"prune": func(ctx context.Context, client remote.Client) (backup.Repository, error) {
			return (&BackupPruneJob{client: client}).openRepository(ctx, "server-1", backup.RusticS3Adapter)
		},
		"bulk and recovery": func(ctx context.Context, client remote.Client) (backup.Repository, error) {
			return openRusticJobRepository(ctx, client, "server-1", string(backup.RusticS3Adapter))
		},
		"delete all": func(ctx context.Context, client remote.Client) (backup.Repository, error) {
			repositories, err := (&BackupDeleteAllJob{client: client}).openDeleteAllRepositories(ctx, "server-1")
			if err != nil {
				return nil, err
			}
			if len(repositories) != 1 {
				return nil, fmt.Errorf("unexpected delete-all repositories: %d", len(repositories))
			}
			return repositories[0].repo, nil
		},
	}
	for name, open := range openers {
		t.Run(name, func(t *testing.T) {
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
			repository, err := open(context.Background(), remote.New(panel.URL, remote.WithHttpClient(panel.Client())))
			require.NoError(t, err)
			defer repository.Close()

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
			require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"), "repository must use its read-routing proxy")
			response, err := http.Get(endpoint + "/backups/rustic-repos/server-1/config")
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode)
			require.Equal(t, "read through Worker", string(body))
			require.Equal(t, "/rustic-repos/server-1/config", <-workerPaths)
		})
	}
}
