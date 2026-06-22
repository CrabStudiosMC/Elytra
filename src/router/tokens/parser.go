package tokens

import (
	"time"

	"github.com/gbrlsnchs/jwt/v3"

	"github.com/pyrohost/elytra/src/config"
)

type TokenData interface {
	GetPayload() *jwt.Payload
}

// Validates the provided JWT against the known secret for the Daemon and returns the
// parsed data. This function DOES NOT validate that the token is valid for the connected
// server, nor does it ensure that the user providing the token is able to actually do things.
//
// This simply returns a parsed token.
func ParseToken(token []byte, data TokenData) error {
	// Build the list of payload claim validators. Expiration is always validated.
	validators := []jwt.Validator{
		jwt.ExpirationTimeValidator(time.Now()),
	}

	// A-F2: Optionally validate the "iss" (issuer) and "aud" (audience) claims.
	//
	// This is gated behind an opt-in, default-disabled configuration option because
	// a mismatch between the configured expected values and the values the Panel
	// actually places on the token would reject EVERY request. Operators must
	// confirm their Panel `app.url` and node address match the token claims before
	// enabling this (see config.Configuration.ValidateTokenIssuerAudience).
	cfg := config.Get()
	if cfg.ValidateTokenIssuerAudience {
		// The expected issuer defaults to the daemon's known Panel remote URL, which
		// is what the Panel uses as the token issuer (`app.url`). An explicit override
		// may be configured if needed.
		expectedIssuer := cfg.TokenExpectedIssuer
		if expectedIssuer == "" {
			expectedIssuer = cfg.PanelLocation
		}
		if expectedIssuer != "" {
			validators = append(validators, jwt.IssuerValidator(expectedIssuer))
		}

		// Audience validation is only performed when an expected audience is configured,
		// as the daemon cannot reliably derive its own connection address (the value the
		// Panel sets as `aud`).
		if cfg.TokenExpectedAudience != "" {
			validators = append(validators, jwt.AudienceValidator(jwt.Audience{cfg.TokenExpectedAudience}))
		}
	}

	verifyOptions := jwt.ValidatePayload(
		data.GetPayload(),
		validators...,
	)

	// A-F1: Explicitly validate the token's "alg" header against the expected
	// algorithm (HMAC-SHA256, see config.GetJwtAlgorithm) as a defense against
	// algorithm-confusion attacks. jwt.ValidateHeader is a VerifyOption, so it is
	// passed directly to Verify alongside the payload validators.
	_, err := jwt.Verify(token, config.GetJwtAlgorithm(), &data, verifyOptions, jwt.ValidateHeader)

	return err
}
