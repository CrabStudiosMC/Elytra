package backup

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const readProxyTestRoot = "rustic-repos/server-one"

func readProxyTestConfig(origin, read string) *S3Config {
	return &S3Config{
		Bucket:          "backups",
		Region:          "eu-test-1",
		Endpoint:        origin,
		ReadEndpoint:    read,
		AccessKeyID:     "origin-access-key",
		SecretAccessKey: "origin-secret-key",
		SessionToken:    "origin-session-token",
		ForcePathStyle:  true,
	}
}

func TestRusticS3ReadProxyStreamsObjectReadsWithoutOriginCredentials(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			var originCalls atomic.Int32
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer origin.Close()
			requests := make(chan *http.Request, 1)
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests <- r.Clone(r.Context())
				w.Header().Set("Content-Range", "bytes 4-7/16")
				w.Header().Set("Content-Length", "4")
				w.Header().Set("ETag", "encrypted-pack-etag")
				w.WriteHeader(http.StatusPartialContent)
				if r.Method != http.MethodHead {
					_, _ = io.WriteString(w, "pack")
				}
			}))
			defer worker.Close()
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL+"/cdn"), readProxyTestRoot)
			require.NoError(t, err)
			defer proxy.Close()
			request, err := http.NewRequest(method, proxy.endpoint+"/backups/"+readProxyTestRoot+"/data/ab/abcdef", nil)
			require.NoError(t, err)
			request.Header.Set("Authorization", "AWS4-HMAC-SHA256 secret-origin-signature")
			request.Header.Set("X-Amz-Security-Token", "origin-session-token")
			request.Header.Set("X-Amz-Date", "20260101T000000Z")
			request.Header.Set("X-Amz-Content-Sha256", "origin-payload-hash")
			request.Header.Set("Range", "bytes=4-7")
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusPartialContent, response.StatusCode)
			require.Equal(t, "bytes 4-7/16", response.Header.Get("Content-Range"))
			require.Equal(t, "encrypted-pack-etag", response.Header.Get("ETag"))
			if method == http.MethodGet {
				require.Equal(t, "pack", string(body))
			} else {
				require.Empty(t, body)
			}
			forwarded := <-requests
			require.Equal(t, method, forwarded.Method)
			require.Equal(t, "/cdn/"+readProxyTestRoot+"/data/ab/abcdef", forwarded.URL.Path)
			require.Equal(t, "bytes=4-7", forwarded.Header.Get("Range"))
			for _, header := range []string{"Authorization", "X-Amz-Security-Token", "X-Amz-Date", "X-Amz-Content-Sha256"} {
				require.Empty(t, forwarded.Header.Get(header), header+" must not reach the Worker")
			}
			require.Zero(t, originCalls.Load())
		})
	}
}

func TestRusticS3ReadProxyResignsWritesAndControlRequestsForOrigin(t *testing.T) {
	tests := []struct{ name, method, path, body string }{
		{"upload", http.MethodPut, "/backups/" + readProxyTestRoot + "/snapshots/abcdef", "encrypted-snapshot"},
		{"delete", http.MethodDelete, "/backups/" + readProxyTestRoot + "/snapshots/abcdef", ""},
		{"list", http.MethodGet, "/backups?list-type=2&prefix=rustic-repos%2Fserver-one%2F", ""},
		{"multipart", http.MethodPost, "/backups/" + readProxyTestRoot + "/data/ab/abcdef?uploads", ""},
		{"object version", http.MethodGet, "/backups/" + readProxyTestRoot + "/config?versionId=old-version", ""},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			type received struct {
				request *http.Request
				body    string
			}
			receivedRequests := make(chan received, 1)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				receivedRequests <- received{r.Clone(r.Context()), string(body)}
				w.WriteHeader(http.StatusOK)
			}))
			defer origin.Close()
			var workerCalls atomic.Int32
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				workerCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			}))
			defer worker.Close()
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
			require.NoError(t, err)
			defer proxy.Close()
			request, err := http.NewRequest(test.method, proxy.endpoint+test.path, strings.NewReader(test.body))
			require.NoError(t, err)
			request.Header.Set("Authorization", "old-local-signature")
			request.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			response.Body.Close()
			require.Equal(t, http.StatusOK, response.StatusCode)
			forwarded := <-receivedRequests
			require.Equal(t, test.method, forwarded.request.Method)
			expected, err := http.NewRequest(test.method, origin.URL+test.path, nil)
			require.NoError(t, err)
			require.Equal(t, strings.TrimSuffix(expected.URL.Path, "/"), strings.TrimSuffix(forwarded.request.URL.Path, "/"))
			require.Equal(t, expected.URL.Query(), forwarded.request.URL.Query())
			require.Equal(t, expected.URL.Host, forwarded.request.Host)
			require.Equal(t, test.body, forwarded.body)
			require.Contains(t, forwarded.request.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=origin-access-key/")
			require.Contains(t, forwarded.request.Header.Get("Authorization"), "/eu-test-1/s3/aws4_request")
			require.NotContains(t, forwarded.request.Header.Get("Authorization"), "old-local-signature")
			require.Equal(t, "origin-session-token", forwarded.request.Header.Get("X-Amz-Security-Token"))
			require.Zero(t, workerCalls.Load())
		})
	}
}

func TestRusticS3ReadProxyRejectsRequestsOutsideItsScope(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()
	proxy, err := startRusticS3ReadProxy(readProxyTestConfig(upstream.URL, upstream.URL), readProxyTestRoot)
	require.NoError(t, err)
	defer proxy.Close()
	for _, path := range []string{
		"/wrong-bucket/" + readProxyTestRoot + "/config",
		"/backups/rustic-repos/another-server/config",
		"/backups/" + readProxyTestRoot + "-other/config",
		"/backups/" + readProxyTestRoot + "/../another-server/config",
		"/backups/" + readProxyTestRoot + "/%2e%2e/another-server/config",
		"/backups?list-type=2&prefix=rustic-repos%2Fanother-server%2F",
		"/backups?list-type=2&prefix=rustic-repos%2Fserver-one-other%2F",
		"/backups?list-type=2&prefix=rustic-repos%2Fserver-one",
		"/backups?list-type=2",
	} {
		t.Run(path, func(t *testing.T) {
			response, err := http.Get(proxy.endpoint + path)
			require.NoError(t, err)
			response.Body.Close()
			require.Equal(t, http.StatusForbidden, response.StatusCode)
		})
	}
	tokenless := proxy.endpoint[:strings.LastIndex(proxy.endpoint, "/")] + "/backups/" + readProxyTestRoot + "/config"
	response, err := http.Get(tokenless)
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusForbidden, response.StatusCode)
	require.Zero(t, upstreamCalls.Load())
}

func TestRusticS3ReadProxyFallsBackToSignedOriginReadsOnWorkerFailure(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			originRequests := make(chan *http.Request, 1)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originRequests <- r.Clone(r.Context())
				w.Header().Set("Content-Range", "bytes 4-7/16")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "pack")
			}))
			defer origin.Close()
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "Worker unavailable", status)
			}))
			defer worker.Close()
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
			require.NoError(t, err)
			defer proxy.Close()
			request, err := http.NewRequest(http.MethodGet, proxy.endpoint+"/backups/"+readProxyTestRoot+"/config", nil)
			require.NoError(t, err)
			request.Header.Set("Range", "bytes=4-7")
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusPartialContent, response.StatusCode)
			require.Equal(t, "pack", string(body))
			forwarded := <-originRequests
			require.Equal(t, "/backups/"+readProxyTestRoot+"/config", forwarded.URL.Path)
			require.Equal(t, "bytes=4-7", forwarded.Header.Get("Range"))
			require.Contains(t, forwarded.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=origin-access-key/")
		})
	}
}

func TestRusticS3ReadProxyFallsBackWithoutFollowingWorkerRedirects(t *testing.T) {
	var redirectedCalls, originCalls atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectedCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer origin.Close()
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer worker.Close()
	proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
	require.NoError(t, err)
	defer proxy.Close()
	response, err := http.Get(proxy.endpoint + "/backups/" + readProxyTestRoot + "/config")
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, int32(1), originCalls.Load())
	require.Zero(t, redirectedCalls.Load())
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
	response, err := http.Get(proxy.endpoint + "/backups/" + readProxyTestRoot + "/config")
	if response != nil {
		response.Body.Close()
	}
	require.Error(t, err)
}

func TestRusticS3ReadProxyFallsBackOnWorkerConnectionFailure(t *testing.T) {
	var originCalls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		require.Equal(t, "/backups/"+readProxyTestRoot+"/config", r.URL.Path)
		require.Contains(t, r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=origin-access-key/")
		_, _ = io.WriteString(w, "origin-config")
	}))
	defer origin.Close()
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	worker.Close()
	proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
	require.NoError(t, err)
	defer proxy.Close()
	response, err := http.Get(proxy.endpoint + "/backups/" + readProxyTestRoot + "/config")
	require.NoError(t, err)
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, "origin-config", string(body))
	require.Equal(t, int32(1), originCalls.Load())
}

func TestRusticS3ReadProxyFallsBackWhenWorkerIgnoresRange(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusPartialContent} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var originCalls atomic.Int32
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				require.Equal(t, "bytes=4-7", r.Header.Get("Range"))
				w.Header().Set("Content-Range", "bytes 4-7/16")
				w.WriteHeader(http.StatusPartialContent)
				_, _ = io.WriteString(w, "pack")
			}))
			defer origin.Close()
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(status)
				_, _ = io.WriteString(w, "wrong-whole-object")
			}))
			defer worker.Close()
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
			require.NoError(t, err)
			defer proxy.Close()
			request, err := http.NewRequest(http.MethodGet, proxy.endpoint+"/backups/"+readProxyTestRoot+"/config", nil)
			require.NoError(t, err)
			request.Header.Set("Range", "bytes=4-7")
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusPartialContent, response.StatusCode)
			require.Equal(t, "pack", string(body))
			require.Equal(t, int32(1), originCalls.Load())
		})
	}
}

// A successful status does not guarantee a usable stream: Cloudflare can close
// the body early after sending headers. The next read must reach healthy B2.
func TestRusticS3ReadProxyRetriesInterruptedObjectThroughOrigin(t *testing.T) {
	for _, retryRange := range []string{"", "bytes=3-8"} {
		name := "full retry"
		if retryRange != "" {
			name = "range retry"
		}
		t.Run(name, func(t *testing.T) {
			const concurrentRetries = 8
			const object = readProxyTestRoot + "/data/ab/abcdef"
			var workerCalls, originCalls atomic.Int32
			originRequests := make(chan *http.Request, concurrentRetries+1)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originCalls.Add(1)
				originRequests <- r.Clone(r.Context())
				http.ServeContent(w, r, "pack", time.Time{}, bytes.NewReader([]byte("good-data")))
			}))
			defer origin.Close()
			worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				workerCalls.Add(1)
				if r.URL.Path != "/"+object {
					_, _ = io.WriteString(w, "worker-healthy")
					return
				}
				w.Header().Set("Content-Length", "9")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "bad")
				w.(http.Flusher).Flush()
			}))
			defer worker.Close()
			proxy, err := startRusticS3ReadProxy(readProxyTestConfig(origin.URL, worker.URL), readProxyTestRoot)
			require.NoError(t, err)
			defer proxy.Close()
			objectURL := proxy.endpoint + "/backups/" + object
			response, firstErr := http.Get(objectURL)
			if firstErr == nil {
				_, firstErr = io.ReadAll(response.Body)
				response.Body.Close()
			}
			require.Error(t, firstErr, "the truncated response must not be reported as complete")
			require.Equal(t, int32(1), workerCalls.Load())
			require.Zero(t, originCalls.Load(), "do not join B2 bytes onto a partial Worker response")

			type readResult struct {
				body   string
				status int
				err    error
			}
			read := func() readResult {
				request, err := http.NewRequest(http.MethodGet, objectURL, nil)
				if err != nil {
					return readResult{err: err}
				}
				if retryRange != "" {
					request.Header.Set("Range", retryRange)
				}
				response, err := http.DefaultClient.Do(request)
				if err != nil {
					return readResult{err: err}
				}
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				return readResult{body: string(body), status: response.StatusCode, err: err}
			}
			wantBody, wantStatus := "good-data", http.StatusOK
			if retryRange != "" {
				wantBody, wantStatus = "d-data", http.StatusPartialContent
			}
			firstRetry := read()
			require.NoError(t, firstRetry.err)
			require.Equal(t, wantStatus, firstRetry.status)
			require.Equal(t, wantBody, firstRetry.body)
			require.Equal(t, int32(1), workerCalls.Load(), "the failed object must bypass the Worker")

			results := make(chan readResult, concurrentRetries)
			for range concurrentRetries {
				go func() { results <- read() }()
			}
			for range concurrentRetries {
				result := <-results
				require.NoError(t, result.err)
				require.Equal(t, wantStatus, result.status)
				require.Equal(t, wantBody, result.body)
			}
			require.Equal(t, int32(concurrentRetries+1), originCalls.Load())
			require.Equal(t, int32(1), workerCalls.Load())
			for range concurrentRetries + 1 {
				forwarded := <-originRequests
				require.Equal(t, "/backups/"+object, forwarded.URL.Path)
				require.Equal(t, retryRange, forwarded.Header.Get("Range"))
				require.Contains(t, forwarded.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=origin-access-key/")
			}

			// Failing one pack must not switch unrelated object reads to B2.
			healthy, err := http.Get(proxy.endpoint + "/backups/" + readProxyTestRoot + "/snapshots/healthy")
			require.NoError(t, err)
			defer healthy.Body.Close()
			body, err := io.ReadAll(healthy.Body)
			require.NoError(t, err)
			require.Equal(t, "worker-healthy", string(body))
			require.Equal(t, int32(2), workerCalls.Load())
			require.Equal(t, int32(concurrentRetries+1), originCalls.Load())
		})
	}
}

// A local client disconnect must not mark a healthy Worker object as failed.
func TestRusticS3ReadProxyDoesNotRememberDownstreamFailures(t *testing.T) {
	base, err := url.Parse("https://reader.example.test")
	require.NoError(t, err)
	for _, cancelled := range []bool{false, true} {
		name := "client write error"
		if cancelled {
			name = "cancelled request"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequest(http.MethodGet, "http://localhost/object", nil).WithContext(ctx)
			writer := http.ResponseWriter(&readProxyFailingResponseWriter{httptest.NewRecorder()})
			var body io.ReadCloser = io.NopCloser(strings.NewReader("healthy-body"))
			if cancelled {
				cancel()
				writer = httptest.NewRecorder()
				body = readProxyInterruptedBody{}
			}
			transport := readProxyRoundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: body}, nil
			})
			remembered := false
			require.PanicsWithValue(t, http.ErrAbortHandler, func() {
				serveRusticS3Read(writer, request, base, "object", transport, func() { remembered = true })
			})
			require.False(t, remembered, "only a live request's upstream body failure should trigger later origin reads")
		})
	}
}

type readProxyRoundTripFunc func(*http.Request) (*http.Response, error)

func (roundTrip readProxyRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

type readProxyFailingResponseWriter struct {
	*httptest.ResponseRecorder
}

func (*readProxyFailingResponseWriter) Write([]byte) (int, error) {
	return 0, io.ErrClosedPipe
}

type readProxyInterruptedBody struct{}

func (readProxyInterruptedBody) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (readProxyInterruptedBody) Close() error             { return nil }
