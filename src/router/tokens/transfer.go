package tokens

import (
	"github.com/gbrlsnchs/jwt/v3"
)

type TransferPayload struct {
	jwt.Payload
	Scoped
}

// GetPayload returns the JWT payload.
func (p *TransferPayload) GetPayload() *jwt.Payload {
	return &p.Payload
}

// Denylisted reports whether the token was issued before this daemon started.
// Transfer tokens from older Panels may omit the issued-at claim.
func (p *TransferPayload) Denylisted() bool {
	return p.IssuedAt != nil && p.IssuedAt.Time.Before(elytraBootTime)
}

// IsUniqueRequest determines if this JWT is valid for the given request cycle.
// If the unique ID passed in the token has already been seen before this will
// return false. This allows us to use this JWT as a one-time token that
// validates the entire request.
//
// Unlike the file and backup payloads which carry a dedicated "unique_id"
// claim, the panel mints transfer tokens with a standard "jti" (JWT ID) claim
// that is unique per transfer, so we use that as the one-time identifier.
func (p *TransferPayload) IsUniqueRequest() bool {
	return getTokenStore().IsValidToken(p.JWTID, p.ExpirationTime)
}
