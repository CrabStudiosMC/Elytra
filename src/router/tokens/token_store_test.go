package tokens

import (
	"sync"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/patrickmn/go-cache"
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

func TestTokenStoreRetainsRecordThroughExpiry(t *testing.T) {
	store := &TokenStore{cache: cache.New(tokenMinTTL, 0)}
	now := time.Now()

	for _, test := range []struct {
		id       string
		duration time.Duration
	}{
		{"short-lived", 15 * time.Minute},
		{"long-lived", 2 * time.Hour},
	} {
		t.Run(test.id, func(t *testing.T) {
			expires := jwt.NumericDate(now.Add(test.duration))
			if !store.IsValidToken(test.id, expires) {
				t.Fatal("token was rejected on its first use")
			}
			if store.IsValidToken(test.id, expires) {
				t.Fatal("token was accepted more than once")
			}
			_, retained, ok := store.cache.GetWithExpiration(test.id)
			want := expires.Time.Add(tokenExpirySkew)
			if minimum := now.Add(tokenMinTTL); want.Before(minimum) {
				want = minimum
			}
			if !ok || retained.Before(want) {
				t.Errorf("token retained until %v, want at least %v", retained, want)
			}
		})
	}
}

func TestTokenStoreRejectsInvalidReplayClaims(t *testing.T) {
	store := &TokenStore{cache: cache.New(tokenMinTTL, 0)}
	now := time.Now()
	validExpiry := jwt.NumericDate(now.Add(time.Minute))

	for _, test := range []struct {
		id      string
		expires *jwt.Time
	}{
		{"", validExpiry},
		{" ", validExpiry},
		{"missing-expiry", nil},
		{"expired", jwt.NumericDate(now.Add(-time.Minute))},
		{"unrepresentable-expiry", jwt.NumericDate(time.Date(2400, 1, 1, 0, 0, 0, 0, time.UTC))},
	} {
		if store.IsValidToken(test.id, test.expires) {
			t.Errorf("accepted invalid replay claims for %q", test.id)
		}
	}

	if store.cache.ItemCount() != 0 {
		t.Error("recorded a token with invalid replay claims")
	}
}
