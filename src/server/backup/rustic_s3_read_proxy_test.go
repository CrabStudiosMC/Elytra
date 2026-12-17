package backup

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	readProxyTestRoot = "rustic-repos/server-one"
	proxyBucketRoot   = "/backups/" + readProxyTestRoot
	proxyObject       = proxyBucketRoot + "/data/ab/abcdef"
)

func readProxyTestConfig(origin, read string) *S3Config {
	return &S3Config{
		Bucket: "backups", Region: "eu-test-1", Endpoint: origin, ReadEndpoint: read,
		AccessKeyID: rand.Text(), SecretAccessKey: rand.Text(), SessionToken: rand.Text(), ForcePathStyle: true,
	}
}

func proxyUpstream(t *testing.T, handle http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handle)
	t.Cleanup(server.Close)
	return server
}

func testReadProxy(t *testing.T, cfg *S3Config) string {
	t.Helper()
	proxy, err := startRusticS3ReadProxy(cfg, readProxyTestRoot)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, proxy.Close()) })
	return proxy.endpoint
}

func readProxyResponse(req *http.Request) (*http.Response, string, error) {
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp, string(body), err
}

func proxyRangeResponse(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Range", "bytes 4-7/16")
	w.Header().Set("Content-Length", "4")
	w.Header().Set("ETag", "encrypted-pack-etag")
	w.WriteHeader(http.StatusPartialContent)
	if r.Method != http.MethodHead {
		io.WriteString(w, "pack")
	}
}

func TestRusticS3ReadProxyStreamsObjectReadsWithoutOriginCredentials(t *testing.T) {
	origin := proxyUpstream(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected origin read") })
	headers := map[string]string{
		"Authorization": "AWS4-HMAC-SHA256 " + rand.Text(), "X-Amz-Security-Token": rand.Text(),
		"X-Amz-Date": "20260101T000000Z", "X-Amz-Content-Sha256": rand.Text(),
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			worker := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, method, r.Method)
				assert.Equal(t, "/cdn/"+readProxyTestRoot+"/data/ab/abcdef", r.URL.Path)
				assert.Equal(t, "bytes=4-7", r.Header.Get("Range"))
				for name := range headers {
					assert.Empty(t, r.Header.Get(name), "%s must not reach the worker", name)
				}
				proxyRangeResponse(w, r)
			})
			endpoint := testReadProxy(t, readProxyTestConfig(origin.URL, worker.URL+"/cdn"))
			req, err := http.NewRequest(method, endpoint+proxyObject, nil)
			require.NoError(t, err)
			for name, value := range headers {
				req.Header.Set(name, value)
			}
			req.Header.Set("Range", "bytes=4-7")
			resp, body, err := readProxyResponse(req)
			require.NoError(t, err)
			require.Equal(t, http.StatusPartialContent, resp.StatusCode)
			require.Equal(t, "bytes 4-7/16", resp.Header.Get("Content-Range"))
			require.Equal(t, "encrypted-pack-etag", resp.Header.Get("ETag"))
			if method == http.MethodHead {
				require.Empty(t, body)
			} else {
				require.Equal(t, "pack", body)
			}
		})
	}
}

func TestRusticS3ReadProxyResignsWritesAndControlRequestsForOrigin(t *testing.T) {
	worker := proxyUpstream(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected request to worker") })
	for _, tc := range []struct{ name, method, path, body string }{
		{"upload", http.MethodPut, proxyBucketRoot + "/snapshots/abcdef", "encrypted-snapshot"},
		{"delete", http.MethodDelete, proxyBucketRoot + "/snapshots/abcdef", ""},
		{"list", http.MethodGet, "/backups?list-type=2&prefix=rustic-repos%2Fserver-one%2F", ""},
		{"multipart", http.MethodPost, proxyObject + "?uploads", ""},
		{"object version", http.MethodGet, proxyBucketRoot + "/config?versionId=old-version", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := readProxyTestConfig("", worker.URL)
			expected, err := url.Parse(tc.path)
			require.NoError(t, err)
			var calls atomic.Int32
			origin := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, tc.body, string(body))
				assert.Equal(t, strings.TrimSuffix(expected.Path, "/"), strings.TrimSuffix(r.URL.Path, "/"))
				assert.Equal(t, expected.Query(), r.URL.Query())
				assert.Equal(t, cfg.Endpoint, "http://"+r.Host)
				auth := r.Header.Get("Authorization")
				assert.Contains(t, auth, "AWS4-HMAC-SHA256 Credential="+cfg.AccessKeyID+"/")
				assert.Contains(t, auth, "/eu-test-1/s3/aws4_request")
				assert.NotContains(t, auth, "old-local-signature")
				assert.Equal(t, cfg.SessionToken, r.Header.Get("X-Amz-Security-Token"))
			})
			cfg.Endpoint = origin.URL
			req, err := http.NewRequest(tc.method, testReadProxy(t, cfg)+tc.path, strings.NewReader(tc.body))
			require.NoError(t, err)
			req.Header.Set("Authorization", "old-local-signature")
			req.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			resp, _, err := readProxyResponse(req)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestRusticS3ReadProxyRejectsRequestsOutsideItsScope(t *testing.T) {
	upstream := proxyUpstream(t, func(http.ResponseWriter, *http.Request) { t.Error("request escaped proxy scope") })
	endpoint := testReadProxy(t, readProxyTestConfig(upstream.URL, upstream.URL))
	tokenless := endpoint[:strings.LastIndex(endpoint, "/")]
	for _, target := range []string{
		endpoint + "/wrong-bucket/" + readProxyTestRoot + "/config",
		endpoint + "/backups/rustic-repos/another-server/config",
		endpoint + proxyBucketRoot + "-other/config",
		endpoint + proxyBucketRoot + "/../another-server/config",
		endpoint + proxyBucketRoot + "/%2e%2e/another-server/config",
		endpoint + "/backups?list-type=2&prefix=rustic-repos%2Fanother-server%2F",
		endpoint + "/backups?list-type=2&prefix=rustic-repos%2Fserver-one-other%2F",
		endpoint + "/backups?list-type=2&prefix=rustic-repos%2Fserver-one",
		endpoint + "/backups?list-type=2",
		tokenless + proxyBucketRoot + "/config",
	} {
		resp, err := http.Get(target)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusForbidden, resp.StatusCode, target)
	}
}

func TestRusticS3ReadProxyFallsBackToSignedOriginReadsOnWorkerFailure(t *testing.T) {
	redirect := proxyUpstream(t, func(http.ResponseWriter, *http.Request) { t.Error("followed worker redirect") })
	// A 200 ignores the range, and a 206 without Content-Range is also unusable.
	for _, status := range []int{403, 404, 429, 500, 503, 200, 206, 302, 0} {
		name := http.StatusText(status)
		if status == 0 {
			name = "connection refused"
		}
		ranged := status != 0 && status != http.StatusFound
		t.Run(name, func(t *testing.T) {
			worker := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				if status == http.StatusFound {
					w.Header().Set("Location", redirect.URL)
				}
				w.WriteHeader(status)
				io.WriteString(w, "unexpected worker data")
			})
			if status == 0 {
				worker.Close()
			}
			cfg := readProxyTestConfig("", worker.URL)
			var calls atomic.Int32
			origin := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, proxyBucketRoot+"/config", r.URL.Path)
				assert.Contains(t, r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="+cfg.AccessKeyID+"/")
				if !ranged {
					io.WriteString(w, "origin-config")
					return
				}
				assert.Equal(t, "bytes=4-7", r.Header.Get("Range"))
				proxyRangeResponse(w, r)
			})
			cfg.Endpoint = origin.URL
			req, err := http.NewRequest(http.MethodGet, testReadProxy(t, cfg)+proxyBucketRoot+"/config", nil)
			require.NoError(t, err)
			wantStatus, wantBody := http.StatusOK, "origin-config"
			if ranged {
				req.Header.Set("Range", "bytes=4-7")
				wantStatus, wantBody = http.StatusPartialContent, "pack"
			}
			resp, body, err := readProxyResponse(req)
			require.NoError(t, err)
			require.Equal(t, wantStatus, resp.StatusCode)
			require.Equal(t, wantBody, body)
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func TestRusticS3ReadProxyRejectsInvalidReadEndpoint(t *testing.T) {
	for _, endpoint := range []string{
		"https://reader.example.test?token=secret",
		"https://reader.example.test#fragment",
		"https://user:secret@reader.example.test",
		"ftp://reader.example.test",
	} {
		t.Run(endpoint, func(t *testing.T) {
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig("https://s3.example.test", endpoint), readProxyTestRoot)
			if proxy != nil {
				defer proxy.Close()
			}
			require.Error(t, err)
		})
	}
}

func TestRusticS3ReadProxyCloseStopsListener(t *testing.T) {
	proxy, err := startRusticS3ReadProxy(readProxyTestConfig("https://s3.example.test", "https://reader.example.test"), readProxyTestRoot)
	require.NoError(t, err)
	require.NoError(t, proxy.Close())
	response, err := http.Get(proxy.endpoint + proxyBucketRoot + "/config")
	if response != nil {
		response.Body.Close()
	}
	require.Error(t, err)
}

// A worker can return 200 and still truncate the body. Only subsequent reads
// of that object may bypass the worker, never the interrupted stream itself.
func TestRusticS3ReadProxyRetriesInterruptedObjectThroughOrigin(t *testing.T) {
	for _, tc := range []struct {
		name, byteRange, body string
		status                int
	}{
		{"full retry", "", "good-data", http.StatusOK},
		{"range retry", "bytes=3-8", "d-data", http.StatusPartialContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var workerCalls, originCalls atomic.Int32
			worker := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				workerCalls.Add(1)
				if "/backups"+r.URL.Path != proxyObject {
					io.WriteString(w, "worker-healthy")
					return
				}
				w.Header().Set("Content-Length", "9")
				io.WriteString(w, "bad")
				w.(http.Flusher).Flush()
			})
			cfg := readProxyTestConfig("", worker.URL)
			origin := proxyUpstream(t, func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				assert.Equal(t, proxyObject, r.URL.Path)
				assert.Equal(t, tc.byteRange, r.Header.Get("Range"))
				assert.Contains(t, r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential="+cfg.AccessKeyID+"/")
				http.ServeContent(w, r, "pack", time.Time{}, strings.NewReader("good-data"))
			})
			cfg.Endpoint = origin.URL
			endpoint := testReadProxy(t, cfg)
			req, err := http.NewRequest(http.MethodGet, endpoint+proxyObject, nil)
			require.NoError(t, err)
			_, _, err = readProxyResponse(req)
			require.Error(t, err)
			require.Equal(t, int32(1), workerCalls.Load())
			require.Zero(t, originCalls.Load(), "must not splice origin bytes into a truncated worker response")

			if tc.byteRange != "" {
				req.Header.Set("Range", tc.byteRange)
			}
			retry := func() {
				resp, body, err := readProxyResponse(req.Clone(t.Context()))
				if assert.NoError(t, err) {
					assert.Equal(t, tc.status, resp.StatusCode)
					assert.Equal(t, tc.body, body)
				}
			}
			retry()
			require.Equal(t, int32(1), workerCalls.Load())
			const concurrentRetries = 8
			var retries sync.WaitGroup
			for range concurrentRetries {
				retries.Go(retry)
			}
			retries.Wait()
			require.Equal(t, int32(concurrentRetries+1), originCalls.Load())
			require.Equal(t, int32(1), workerCalls.Load())

			healthy, err := http.NewRequest(http.MethodGet, endpoint+proxyBucketRoot+"/snapshots/healthy", nil)
			require.NoError(t, err)
			_, body, err := readProxyResponse(healthy)
			require.NoError(t, err)
			require.Equal(t, "worker-healthy", body)
			require.Equal(t, int32(2), workerCalls.Load())
			require.Equal(t, int32(concurrentRetries+1), originCalls.Load())
		})
	}
}

// A local client disconnect must not mark a healthy Worker object as failed.
func TestRusticS3ReadProxyDoesNotRememberDownstreamFailures(t *testing.T) {
	base, err := url.Parse("https://reader.example.test")
	require.NoError(t, err)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		writer http.ResponseWriter
		body   io.Reader
	}{
		{"client write error", t.Context(), readProxyFailingResponseWriter{httptest.NewRecorder()}, strings.NewReader("healthy-body")},
		{"cancelled request", cancelled, httptest.NewRecorder(), iotest.ErrReader(io.ErrUnexpectedEOF)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequestWithContext(tc.ctx, http.MethodGet, "/object", nil)
			remembered := false
			require.PanicsWithValue(t, http.ErrAbortHandler, func() {
				serveRusticS3Read(tc.writer, request, base, "object", readProxyTransport{tc.body}, func() { remembered = true })
			})
			require.False(t, remembered, "a disconnected client must not disable the worker")
		})
	}
}

type readProxyTransport struct{ body io.Reader }

func (rt readProxyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(rt.body)}, nil
}

type readProxyFailingResponseWriter struct{ *httptest.ResponseRecorder }

func (readProxyFailingResponseWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
