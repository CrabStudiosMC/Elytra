package tokens

import (
	"strings"
)

// JwtScope represents a single permission scope that may be granted to a JWT
// issued by the Panel. Scopes restrict a signed token to the specific
// operation it was minted for, preventing a token issued for one action (e.g.
// a file download) from being replayed against an unrelated endpoint.
type JwtScope string

const (
	Websocket      = JwtScope("websocket")
	FileUpload     = JwtScope("file-upload")
	FileDownload   = JwtScope("file-download")
	BackupDownload = JwtScope("backup-download")
	// BackupDownloadStream is deliberately distinct from BackupDownload. A URL
	// minted for the stable, disk-backed path must never be replayable against
	// the experimental direct Rustic stream (or vice versa).
	BackupDownloadStream = JwtScope("backup-download-stream")
	ServerTransfer       = JwtScope("transfer")
)

// Scoped is embedded into JWT payloads that participate in scope validation. The
// Panel encodes the granted scopes as a space-delimited string in the "scope"
// claim.
type Scoped struct {
	Scope string `json:"scope"`
}

// Scopes returns the individual scopes granted to the token.
func (s Scoped) Scopes() []string {
	return strings.Split(s.Scope, " ")
}

// HasScope determines if the token has been granted the provided scope.
func (s Scoped) HasScope(scope JwtScope) bool {
	for _, v := range s.Scopes() {
		if v == string(scope) {
			return true
		}
	}

	return false
}
