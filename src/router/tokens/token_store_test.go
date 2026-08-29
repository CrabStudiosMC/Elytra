package tokens

import (
	"sync"
	"testing"
)

func TestTokenStoreInitializationIsConcurrentSafe(t *testing.T) {
	const readers = 64
	stores := make(chan *TokenStore, readers)

	var wg sync.WaitGroup
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stores <- getTokenStore()
		}()
	}
	wg.Wait()
	close(stores)

	first := <-stores
	if first == nil {
		t.Fatal("token store is nil")
	}
	for store := range stores {
		if store != first {
			t.Fatal("concurrent callers received different token stores")
		}
	}
}
