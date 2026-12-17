package remote

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createTestClient(t *testing.T, handler http.HandlerFunc) *client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	c := New(srv.URL, WithHttpClient(srv.Client()), WithCredentials("testid", "testtoken")).(*client)
	c.maxAttempts = 2
	return c
}

func TestGet(t *testing.T) {
	c := createTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/api/remote/test", r.URL.Path)
		assert.Len(t, r.URL.Query(), 1)
		assert.Equal(t, "world", r.URL.Query().Get("hello"))
		assert.Equal(t, "application/vnd.pterodactyl.v1+json", r.Header.Get("Accept"))
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
		assert.Equal(t, "Bearer testid.testtoken", r.Header.Get("Authorization"))
	})
	r, err := c.Get(t.Context(), "/test", q{"hello": "world"})
	require.NoError(t, err)
	r.Body.Close()
}

func TestPostRetriesWithOriginalBody(t *testing.T) {
	var attempts atomic.Int32
	c := createTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.JSONEq(t, `{"hello":"world"}`, string(body))
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	r, err := c.Post(t.Context(), "/test", map[string]string{"hello": "world"})
	require.NoError(t, err)
	r.Body.Close()
	require.Equal(t, http.StatusOK, r.StatusCode)
	require.Equal(t, int32(2), attempts.Load())
}

func TestRequestRetryLimit(t *testing.T) {
	var attempts atomic.Int32
	c := createTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	r, err := c.Get(t.Context(), "/test", nil)
	require.Error(t, err)
	require.Nil(t, r)
	requestErr := AsRequestError(err)
	require.NotNil(t, requestErr)
	require.Equal(t, http.StatusInternalServerError, requestErr.StatusCode())
	require.Equal(t, int32(3), attempts.Load())
}

func TestCredentialsRotateAtomically(t *testing.T) {
	c := createTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, []string{"Bearer old-id.old-token", "Bearer new-id.new-token"}, r.Header.Get("Authorization"))
	})
	c.SetCredentials("old-id", "old-token")
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			c.SetCredentials("new-id", "new-token")
			c.SetCredentials("old-id", "old-token")
		}
	})
	for range 20 {
		res, err := c.requestOnce(t.Context(), http.MethodGet, "/test", nil)
		require.NoError(t, err)
		res.Body.Close()
	}
	wg.Wait()
	c.SetCredentials("new-id", "new-token")
	id, token := c.credentials()
	require.Equal(t, "new-id", id)
	require.Equal(t, "new-token", token)
}
