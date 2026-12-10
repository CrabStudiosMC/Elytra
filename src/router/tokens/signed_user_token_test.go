package tokens

import (
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
)

func TestSignedUserTokenDenylisted(t *testing.T) {
	const serverUUID, userUUID = "test-signed-server", "test-signed-user"
	cutoff := elytraBootTime.Truncate(time.Second).Add(time.Minute)
	key := serverUUID + ":" + userUUID
	userDenylist.Store(key, cutoff)
	t.Cleanup(func() { userDenylist.Delete(key) })

	beforeCutoff := jwt.NumericDate(cutoff.Add(-time.Second))
	afterCutoff := jwt.NumericDate(cutoff.Add(time.Second))
	tests := []struct {
		name     string
		server   string
		user     string
		issuedAt *jwt.Time
		denied   bool
	}{
		{"missing user", serverUUID, "", afterCutoff, true},
		{"missing issue time", serverUUID, userUUID, nil, true},
		{"before daemon start", serverUUID, userUUID, jwt.NumericDate(elytraBootTime.Add(-time.Minute)), true},
		{"before revocation", serverUUID, userUUID, beforeCutoff, true},
		{"at revocation", serverUUID, userUUID, jwt.NumericDate(cutoff), true},
		{"after revocation", serverUUID, userUUID, afterCutoff, false},
		{"different user", serverUUID, "other-user", beforeCutoff, false},
		{"different server", "other-server", userUUID, beforeCutoff, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if denied := SignedUserTokenDenylisted(test.server, test.user, test.issuedAt); denied != test.denied {
				t.Errorf("SignedUserTokenDenylisted() = %v, want %v", denied, test.denied)
			}
		})
	}
}
