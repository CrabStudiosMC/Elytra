package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestCredentialsRotateAtomically(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth != "Bearer old-id.old-token" && auth != "Bearer new-id.new-token" {
			t.Errorf("mixed credential pair: %q", auth)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, WithCredentials("old-id", "old-token")).(*client)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			c.SetCredentials("new-id", "new-token")
			c.SetCredentials("old-id", "old-token")
		}
	}()
	for i := 0; i < 20; i++ {
		res, err := c.requestOnce(context.Background(), http.MethodGet, "/test", nil)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
	}
	wg.Wait()
	c.SetCredentials("new-id", "new-token")
	id, token := c.credentials()
	if id != "new-id" || token != "new-token" {
		t.Fatal("credentials did not rotate")
	}
}
