package tokens

import (
	"testing"
	"time"

	"github.com/gbrlsnchs/jwt/v3"
)

func TestTransferPayloadDenylisted(t *testing.T) {
	tests := []struct {
		name     string
		issuedAt *jwt.Time
		want     bool
	}{
		{"issued before daemon start", jwt.NumericDate(elytraBootTime.Add(-time.Minute)), true},
		{"issued after daemon start", jwt.NumericDate(elytraBootTime.Add(time.Minute)), false},
		{"issued-at not present", nil, false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			payload := TransferPayload{Payload: jwt.Payload{IssuedAt: test.issuedAt}}
			if got := payload.Denylisted(); got != test.want {
				t.Errorf("Denylisted() = %v, want %v", got, test.want)
			}
		})
	}
}
