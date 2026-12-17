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

	"github.com/minio/minio-go/v7/pkg/signer"
	"github.com/stretchr/testify/require"
)

// This opt-in test exercises the actual pinned Rustic binary against an
// isolated S3-compatible bucket, including reopening an existing repository.
func TestS3RepositoryReadEndpointMinIOLifecycle(t *testing.T) {
	f := newS3Fixture(t)
	cfg := f.cfg
	s3 := cfg.S3Config
	endpoint := s3.Endpoint
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	source := t.TempDir()
	proof := make([]byte, 256*1024)
	_, err := rand.Read(proof)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.bin"), proof, 0600))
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
	repository := openTestS3(t, routedCfg)
	require.NotNil(t, repository.readProxy)
	snapshots, err := repository.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, initial.ID, snapshots[0].ID)
	require.Equal(t, f.root, repository.repositoryRoot())
	restore := t.TempDir()
	require.NoError(t, repository.RestoreSnapshot(ctx, initial.ID, restore, source))
	checkProofFile(t, restore, "proof.bin", proof)
	result, err := repository.Check(ctx, CheckOptions{ReadDataSubsetPercent: 100})
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.OK, "%+v", result)
	require.Positive(t, workerDataCalls.Load(), "pack data must be fetched through the Worker")
	require.Positive(t, workerRangeCalls.Load(), "actual Rustic partial reads must reach the Worker")

	secondProof := append(append([]byte(nil), proof...), []byte("second snapshot through split endpoint")...)
	require.NoError(t, os.WriteFile(filepath.Join(source, "proof.bin"), secondProof, 0o600))
	appended, err := repository.CreateSnapshot(ctx, source, snapshotTags(cfg.ServerUUID), "")
	require.NoError(t, err, "writes must still reach signed origin S3")
	require.NoError(t, repository.DeleteSnapshot(ctx, initial.ID))
	require.NoError(t, repository.Prune(ctx), "prune reads and native S3 cleanup must coexist")
	snapshots, err = repository.ListSnapshots(ctx, nil)
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	require.Equal(t, appended.ID, snapshots[0].ID)
	localEndpoint := repository.readProxy.endpoint
	require.NoError(t, repository.Close())
	closedResponse, closedErr := http.Get(localEndpoint + "/" + s3.Bucket + "/" + f.root + "/config")
	if closedResponse != nil {
		closedResponse.Body.Close()
	}
	require.Error(t, closedErr, "repository Close must stop its loopback listener")

	// Force both fallback paths through S3, bypassing cached pack data.
	restoreFromOrigin := func() *S3Repository {
		t.Helper()
		require.NoError(t, os.RemoveAll(getCacheDir()))
		repo := openTestS3(t, routedCfg)
		target := t.TempDir()
		require.NoError(t, repo.RestoreSnapshot(ctx, appended.ID, target, source))
		checkProofFile(t, target, "proof.bin", secondProof)
		return repo
	}
	truncateWorker.Store(true)
	require.NoError(t, restoreFromOrigin().Close())
	require.Positive(t, truncatedWorkerCalls.Load())
	truncateWorker.Store(false)
	failWorker.Store(true)
	attemptsBeforeFallback := workerCalls.Load()
	fallback := restoreFromOrigin()
	require.Greater(t, workerCalls.Load(), attemptsBeforeFallback)
	require.Equal(t, endpoint, s3.Endpoint)
	require.Equal(t, endpoint, routedS3.Endpoint, "routing must not replace the authoritative origin endpoint")
	require.Empty(t, s3.ReadEndpoint)
	require.False(t, leakedCredentials.Load())
	require.False(t, unexpectedRequest.Load())

	readsBeforeDestroy := workerCalls.Load()
	require.NoError(t, fallback.Destroy(ctx))
	require.Equal(t, readsBeforeDestroy, workerCalls.Load(), "native destruction must use origin directly")
	require.NoError(t, verifyExactS3PrefixEmpty(ctx, f.client, s3.Bucket, f.root))
	require.NoError(t, verifyExactS3PrefixEmpty(ctx, f.client, s3.Bucket, f.legacy))
}
