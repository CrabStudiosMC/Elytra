package tokens

import (
	"crypto/rand"
	"sync"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestParseTokenValidatesActivationTime(t *testing.T) {
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	config.Set(&config.Configuration{AuthenticationToken: rand.Text()})
	now := time.Now()
	for _, tc := range []struct {
		from *jwt.Time
		want error
	}{
		{nil, nil},
		{jwt.NumericDate(now.Add(-time.Minute)), nil},
		{jwt.NumericDate(now.Add(time.Minute)), jwt.ErrNbfValidation},
	} {
		payload := jwt.Payload{ExpirationTime: jwt.NumericDate(now.Add(time.Hour)), NotBefore: tc.from}
		signed, err := jwt.Sign(payload, config.GetJwtAlgorithm())
		require.NoError(t, err)
		require.ErrorIs(t, ParseToken(signed, &UploadPayload{}), tc.want, "not before %v", tc.from)
	}
}

func TestTokenRevocation(t *testing.T) {
	server, user := rand.Text(), rand.Text()
	cutoff := elytraBootTime.Truncate(time.Second).Add(time.Minute)
	userDenylist.Store(server+":"+user, cutoff)
	t.Cleanup(func() { userDenylist.Delete(server + ":" + user) })

	old := jwt.NumericDate(elytraBootTime.Add(-time.Minute))
	before, after := jwt.NumericDate(cutoff.Add(-time.Second)), jwt.NumericDate(cutoff.Add(time.Second))
	require.True(t, SignedUserTokenDenylisted(server, "", after))
	require.True(t, SignedUserTokenDenylisted(server, user, nil))
	require.True(t, SignedUserTokenDenylisted(server, rand.Text(), old))
	require.True(t, SignedUserTokenDenylisted(server, user, before))
	require.True(t, SignedUserTokenDenylisted(server, user, jwt.NumericDate(cutoff)))
	require.False(t, SignedUserTokenDenylisted(server, user, after))
	require.False(t, SignedUserTokenDenylisted(server, rand.Text(), before))
	require.False(t, SignedUserTokenDenylisted(rand.Text(), user, before))

	var transfer TransferPayload
	require.False(t, transfer.Denylisted())
	transfer.IssuedAt = old
	require.True(t, transfer.Denylisted())
	transfer.IssuedAt = after
	require.False(t, transfer.Denylisted())
}

func TestConcurrentTokenStore(t *testing.T) {
	var stores [64]*TokenStore
	var wg sync.WaitGroup
	for i := range stores {
		wg.Go(func() { stores[i] = getTokenStore() })
	}
	wg.Wait()
	require.NotNil(t, stores[0])
	for _, store := range stores[1:] {
		require.Same(t, stores[0], store)
	}
}

func TestReplayProtection(t *testing.T) {
	store := &TokenStore{cache: cache.New(tokenMinTTL, 0)}
	now := time.Now()
	expiry := jwt.NumericDate(now.Add(time.Minute))
	upload := UploadPayload{Payload: jwt.Payload{ExpirationTime: expiry}}
	require.False(t, upload.IsUniqueRequest())
	require.False(t, store.IsValidToken("", expiry))
	require.False(t, store.IsValidToken(" ", expiry))
	require.False(t, store.IsValidToken(rand.Text(), nil))
	require.False(t, store.IsValidToken(rand.Text(), jwt.NumericDate(now.Add(-time.Minute))))
	require.False(t, store.IsValidToken(rand.Text(), jwt.NumericDate(now.AddDate(400, 0, 0))))
	require.Zero(t, store.cache.ItemCount())

	for _, lifetime := range []time.Duration{15 * time.Minute, 2 * time.Hour} {
		id, expires := rand.Text(), jwt.NumericDate(now.Add(lifetime))
		require.True(t, store.IsValidToken(id, expires))
		require.False(t, store.IsValidToken(id, expires))
		_, retained, ok := store.cache.GetWithExpiration(id)
		require.True(t, ok)
		require.False(t, retained.Before(now.Add(tokenMinTTL)))
		require.False(t, retained.Before(expires.Time.Add(tokenExpirySkew)))
	}
}
