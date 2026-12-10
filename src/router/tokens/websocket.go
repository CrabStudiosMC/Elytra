package tokens

import (
	"strings"
	"sync"
	"time"

	"github.com/apex/log"
	"github.com/gbrlsnchs/jwt/v3"
)

// The in-memory revocation list is cleared when Elytra starts. Reject tokens
// issued before this point so a restart cannot restore access to revoked tokens.
var elytraBootTime = time.Now()

// A map that contains any JTI's that have been denied by the Panel and the time at which
// they were marked as denied. Therefore any JWT with the same JTI and an IssuedTime that
// is the same as or before this time should be considered invalid.
//
// This is used to allow the Panel to revoke tokens en-masse for a given user & server
// combination since the JTI for tokens is just MD5(user.id + server.uuid). When a server
// is booted this listing is fetched from the panel and the Websocket is dynamically updated.
//
// deprecated: prefer use of userDenylist
var denylist sync.Map

var userDenylist sync.Map

// DenyForServer adds a user UUID to the denylist marking any existing JWTs issued
// to the user as being invalid. This is associated with the user.
func DenyForServer(s string, u string) {
	log.WithField("user_uuid", u).WithField("server_uuid", s).Debugf("denying all JWTs created at or before current time for user \"%s\"", u)

	userDenylist.Store(strings.Join([]string{s, u}, ":"), time.Now())
}

// SignedUserTokenDenylisted reports whether a signed file or backup request
// must be denied under the daemon restart and user revocation rules.
func SignedUserTokenDenylisted(serverUUID, userUUID string, issuedAt *jwt.Time) bool {
	if userUUID == "" || issuedAt == nil || issuedAt.Time.Before(elytraBootTime) {
		return true
	}

	return userTokenRevoked(serverUUID, userUUID, issuedAt.Time)
}

func userTokenRevoked(serverUUID, userUUID string, issuedAt time.Time) bool {
	cutoff, ok := userDenylist.Load(strings.Join([]string{serverUUID, userUUID}, ":"))

	return ok && !issuedAt.After(cutoff.(time.Time))
}

// Adds a JTI to the denylist by marking any JWTs generated before the current time as
// being invalid if they use the same JTI.
func DenyJTI(jti string) {
	log.WithField("jti", jti).Debugf("adding \"%s\" to JTI denylist", jti)

	denylist.Store(jti, time.Now())
}

// WebsocketPayload defines the JWT payload for a websocket connection. This JWT is passed along to
// the websocket after it has been connected to by sending an "auth" event.
type WebsocketPayload struct {
	jwt.Payload
	sync.RWMutex
	Scoped

	UserUUID    string   `json:"user_uuid"`
	ServerUUID  string   `json:"server_uuid"`
	Permissions []string `json:"permissions"`
}

// Returns the JWT payload.
func (p *WebsocketPayload) GetPayload() *jwt.Payload {
	p.RLock()
	defer p.RUnlock()

	return &p.Payload
}

// Returns the UUID of the server associated with this JWT.
func (p *WebsocketPayload) GetServerUuid() string {
	p.RLock()
	defer p.RUnlock()

	return p.ServerUUID
}

// Check if the JWT has been marked as denied by the instance due to either being issued
// before Wings was booted, or because we have denied all tokens with the same JTI
// occurring before a set time.
func (p *WebsocketPayload) Denylisted() bool {
	// If there is no IssuedAt present for the token, we cannot validate the token so
	// just immediately mark it as not valid.
	if p.IssuedAt == nil {
		return true
	}

	// If the time that the token was issued is before the time at which Wings was booted
	// then the token is invalid for our purposes, even if the token "has permission".
	if p.IssuedAt.Time.Before(elytraBootTime) {
		return true
	}

	// Finally, if the token was issued before a time that is currently denied for this
	// token instance, ignore the permissions response.
	//
	// This list is deprecated, but we maintain the check here so that custom instances
	// are able to continue working. We'll remove it in a future release.
	if t, ok := denylist.Load(p.JWTID); ok {
		if p.IssuedAt.Time.Before(t.(time.Time)) {
			return true
		}
	}

	return userTokenRevoked(p.ServerUUID, p.UserUUID, p.IssuedAt.Time)
}

// Checks if the given token payload has a permission string.
func (p *WebsocketPayload) HasPermission(permission string) bool {
	p.RLock()
	defer p.RUnlock()

	for _, k := range p.Permissions {
		if k == permission || (!strings.HasPrefix(permission, "admin") && k == "*") {
			return !p.Denylisted()
		}
	}

	return false
}
