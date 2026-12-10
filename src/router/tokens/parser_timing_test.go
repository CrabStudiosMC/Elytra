package tokens

import (
	"errors"
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"

	"github.com/pyrohost/elytra/src/config"
)

func TestParseTokenValidatesActivationTime(t *testing.T) {
	if previous := config.GetIfConfigured(); previous != nil {
		t.Cleanup(func() { config.Set(previous) })
	}
	config.Set(&config.Configuration{AuthenticationToken: "local-parser-test-key"})

	now := time.Now()
	for _, tc := range []struct {
		name      string
		notBefore *jwt.Time
		want      error
	}{
		{"omitted", nil, nil},
		{"active", jwt.NumericDate(now.Add(-time.Minute)), nil},
		{"inactive", jwt.NumericDate(now.Add(time.Minute)), jwt.ErrNbfValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := jwt.Payload{
				ExpirationTime: jwt.NumericDate(now.Add(time.Hour)),
				NotBefore:      tc.notBefore,
			}
			signed, err := jwt.Sign(payload, config.GetJwtAlgorithm())
			if err != nil {
				t.Fatal(err)
			}

			var decoded UploadPayload
			if err := ParseToken(signed, &decoded); !errors.Is(err, tc.want) {
				t.Fatalf("token validation returned %v, want %v", err, tc.want)
			}
		})
	}
}
