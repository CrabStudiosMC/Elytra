package backup

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

// This opt-in test exercises the actual pinned Rustic binary against an
// isolated S3-compatible bucket, including reopening an existing repository.
func TestS3RepositoryReadEndpointMinIOLifecycle(t *testing.T) {
	endpoint := os.Getenv("ELYTRA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("ELYTRA_TEST_S3_ENDPOINT is not set")
	}
	base := t.TempDir()
	nodeConfig := &elytraconfig.Configuration{
		AuthenticationToken: "isolated-read-endpoint-test-token",
		System:              elytraconfig.SystemConfiguration{TmpDirectory: filepath.Join(base, "tmp")},
	}
	nodeConfig.System.Backups.Rustic.Local.RepositoryPath = filepath.Join(base, "local-repos")
	elytraconfig.Set(nodeConfig)
	s3 := &S3Config{
		Bucket:          requireS3TestEnv(t, "ELYTRA_TEST_S3_BUCKET"),
		Region:          "us-east-1",
		Endpoint:        endpoint,
		AccessKeyID:     requireS3TestEnv(t, "ELYTRA_TEST_S3_ACCESS_KEY"),
		SecretAccessKey: requireS3TestEnv(t, "ELYTRA_TEST_S3_SECRET_KEY"),
		ForcePathStyle:  true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	client, err := newRepositoryPurgeClient(s3)
	require.NoError(t, err)
	serverID := uuid.NewString()
	root := "read-endpoint-integration/" + serverID
	legacyRoot := "rustic-repos/" + serverID
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		for _, prefix := range []string{root, legacyRoot} {
			require.NoError(t, purgeExactS3Prefix(cleanupCtx, client, s3.Bucket, prefix))
		}
	})
	source := filepath.Join(base, "source")
	require.NoError(t, os.MkdirAll(source, 0o700))
	proof := make([]byte, 256*1024)
	_, err = rand.Read(proof)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.bin"), proof, 0o600))
	cfg := Config{
		ServerUUID: serverID,
		Password:   "read-endpoint-integration-password",
		BackupType: "s3",
		LocalPath:  s3.Bucket + "/" + root,
		S3Config:   s3,
	}
	initial := createS3TestSnapshot(t, ctx, cfg, source)

	// Model the deployed bucket-scoped Worker: only object GET/HEAD, no
	// incoming origin credentials, and server-side signing of B2/S3 requests.
	originEndpoint, err := rusticS3Endpoint(s3.Endpoint, s3.DisableSSL)
	require.NoError(t, err)
	originURL, err := url.Parse(originEndpoint)
	require.NoError(t, err)
	var workerCalls, workerDataCalls, workerRangeCalls, truncatedWorkerCalls atomic.Int32
	var failWorker, truncateWorker, leakedCredentials, unexpectedRequest atomic.Bool
	workerOrigin := &httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(originURL)
			p.Out.URL.Path = "/" + s3.Bucket + p.Out.URL.Path
			p.Out.URL.RawPath = ""
			p.Out.Host = originURL.Host
			p.Out.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			p.Out = signer.SignV4(*p.Out, s3.AccessKeyID, s3.SecretAccessKey, s3.SessionToken, s3.Region)
		},
		ModifyResponse: func(response *http.Response) error {
			if truncateWorker.Load() && response.Request.Method == http.MethodGet &&
				strings.Contains(response.Request.URL.Path, "/data/") &&
				response.StatusCode >= 200 && response.StatusCode < 300 && response.ContentLength > 3 {
				truncatedWorkerCalls.Add(1)
				// Preserve the successful status, Content-Range and full advertised
				// length, but consistently interrupt every Worker pack response.
				response.Body = struct {
					io.Reader
					io.Closer
				}{io.LimitReader(response.Body, 3), response.Body}
			}
			return nil
		},
	}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		workerCalls.Add(1)
		if r.Method != http.MethodGet && r.Method != http.MethodHead || r.URL.RawQuery != "" {
			unexpectedRequest.Store(true)
			http.Error(w, "Only object reads are supported", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Amz-Security-Token") != "" {
			leakedCredentials.Store(true)
			http.Error(w, "Origin credentials reached the Worker", http.StatusForbidden)
			return
		}
		if strings.Contains(r.URL.Path, "/data/") {
			workerDataCalls.Add(1)
		}
		if r.Header.Get("Range") != "" {
			workerRangeCalls.Add(1)
		}
		if failWorker.Load() {
			http.Error(w, "Worker unavailable", http.StatusServiceUnavailable)
			return
		}
		workerOrigin.ServeHTTP(w, r)
	}))
	defer worker.Close()
	routedS3 := *s3
	routedS3.ReadEndpoint = worker.URL
	routedCfg := cfg
	routedCfg.S3Config = &routedS3
	require.NoError(t, os.RemoveAll(getCacheDir()), "force remote object reads")
	repository, err := NewS3Repository(routedCfg)
	require.NoError(t, err)
	defer repository.Close()
	require.NotNil(t, repository.readProxy)
	snapshots, err := repository.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, initial.ID, snapshots[0].ID)
	require.Equal(t, root, repository.repositoryRoot())
	restore := filepath.Join(base, "restore")
	require.NoError(t, os.MkdirAll(restore, 0o700))
	require.NoError(t, repository.RestoreSnapshot(ctx, initial.ID, restore, source))
	restored, err := os.ReadFile(filepath.Join(restore, "proof.bin"))
	require.NoError(t, err)
	require.Equal(t, proof, restored)
	result, err := repository.Check(ctx, CheckOptions{ReadDataSubsetPercent: 100})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.OK, "%+v", result)
	require.Positive(t, workerDataCalls.Load(), "pack data must be fetched through the Worker")
	require.Positive(t, workerRangeCalls.Load(), "actual Rustic partial reads must reach the Worker")

	secondProof := append(append([]byte(nil), proof...), []byte("second snapshot through split endpoint")...)
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.bin"), secondProof, 0o600))
	appended, err := repository.CreateSnapshot(ctx, source, map[string]string{
		"server_uuid": serverID,
		"backup_uuid": uuid.NewString(),
		"type":        "server_backup",
	}, "")
	require.NoError(t, err, "writes must still reach signed origin S3")
	require.NoError(t, repository.DeleteSnapshot(ctx, initial.ID))
	require.NoError(t, repository.Prune(ctx), "prune reads and native S3 cleanup must coexist")
	snapshots, err = repository.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, appended.ID, snapshots[0].ID)
	localEndpoint := repository.readProxy.endpoint
	require.NoError(t, repository.Close())
	closedResponse, closedErr := http.Get(localEndpoint + "/" + s3.Bucket + "/" + root + "/config")
	if closedResponse != nil {
		closedResponse.Body.Close()
	}
	require.Error(t, closedErr, "repository Close must stop its loopback listener")

	// A Worker that sends valid headers but always truncates pack bodies must
	// not trap Rustic in repeated failed downloads. Real Rustic retries must
	// recover through origin reads, with no useful local pack/index cache.
	require.NoError(t, os.RemoveAll(getCacheDir()))
	truncateWorker.Store(true)
	streamFallback, err := NewS3Repository(routedCfg)
	require.NoError(t, err)
	defer streamFallback.Close()
	streamRestore := filepath.Join(base, "stream-fallback-restore")
	require.NoError(t, os.MkdirAll(streamRestore, 0o700))
	require.NoError(t, streamFallback.RestoreSnapshot(ctx, appended.ID, streamRestore, source))
	restored, err = os.ReadFile(filepath.Join(streamRestore, "proof.bin"))
	require.NoError(t, err)
	require.Equal(t, secondProof, restored, "complete pack data must come from origin after the Worker stream fails")
	require.Positive(t, truncatedWorkerCalls.Load(), "restore must exercise an interrupted Worker pack response")
	require.NoError(t, streamFallback.Close())
	truncateWorker.Store(false)

	// Reopen with a failed Worker and no useful cache, proving the same
	// repository is restored through the automatically signed origin path.
	require.NoError(t, os.RemoveAll(getCacheDir()))
	failWorker.Store(true)
	attemptsBeforeFallback := workerCalls.Load()
	fallback, err := NewS3Repository(routedCfg)
	require.NoError(t, err)
	defer fallback.Close()
	fallbackRestore := filepath.Join(base, "fallback-restore")
	require.NoError(t, os.MkdirAll(fallbackRestore, 0o700))
	require.NoError(t, fallback.RestoreSnapshot(ctx, appended.ID, fallbackRestore, source))
	restored, err = os.ReadFile(filepath.Join(fallbackRestore, "proof.bin"))
	require.NoError(t, err)
	require.Equal(t, secondProof, restored)
	require.Greater(t, workerCalls.Load(), attemptsBeforeFallback)
	require.Equal(t, endpoint, s3.Endpoint)
	require.Equal(t, endpoint, routedS3.Endpoint, "routing must not replace the authoritative origin endpoint")
	require.Empty(t, s3.ReadEndpoint)
	require.False(t, leakedCredentials.Load())
	require.False(t, unexpectedRequest.Load())

	readsBeforeDestroy := workerCalls.Load()
	require.NoError(t, fallback.Destroy(ctx))
	require.Equal(t, readsBeforeDestroy, workerCalls.Load(), "native destruction must use origin directly")
	require.NoError(t, verifyExactS3PrefixEmpty(ctx, client, s3.Bucket, root))
	require.NoError(t, verifyExactS3PrefixEmpty(ctx, client, s3.Bucket, legacyRoot))
}
