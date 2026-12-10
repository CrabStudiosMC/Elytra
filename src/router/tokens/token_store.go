package tokens

import (
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/patrickmn/go-cache"
)

const (
	tokenMinTTL     = time.Hour
	tokenExpirySkew = time.Minute
)

type TokenStore struct {
	sync.Mutex
	cache *cache.Cache
}

var (
	_tokens    *TokenStore
	tokensOnce sync.Once
)

// Returns the global unique token store cache. This is used to validate
// one time token usage by storing any received tokens in a local memory
// cache until they are ready to expire.
func getTokenStore() *TokenStore {
	tokensOnce.Do(func() {
		_tokens = &TokenStore{
			cache: cache.New(tokenMinTTL, 5*time.Minute),
		}
	})

	return _tokens
}

// IsValidToken records a one-time identifier on its first valid use and
// keeps that record until the token has expired, allowing room for clock skew.
func (t *TokenStore) IsValidToken(token string, expires *jwt.Time) bool {
	if strings.TrimSpace(token) == "" || expires == nil {
		return false
	}

	t.Lock()
	defer t.Unlock()

	now := time.Now()
	retainUntil := expires.Time.Add(tokenExpirySkew)
	// The cache represents expiry as Unix nanoseconds.
	if !expires.Time.After(now) || !retainUntil.Before(time.Unix(0, math.MaxInt64).Add(-tokenExpirySkew)) {
		return false
	}

	return t.cache.Add(token, struct{}{}, max(tokenMinTTL, retainUntil.Sub(now))) == nil
}
