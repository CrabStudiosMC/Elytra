package config

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"os"
	"strings"
	"sync"

	"emperror.dev/errors"
	"github.com/creasty/defaults"
	"github.com/gbrlsnchs/jwt/v3"
	"gopkg.in/yaml.v2"
)

const DefaultLocation = "/etc/elytra/config.yml"

// DefaultTLSConfig sets sane defaults to use when configuring the internal
// webserver to listen for public connections.
//
// @see https://blog.cloudflare.com/exposing-go-on-the-internet
var DefaultTLSConfig = &tls.Config{
	NextProtos: []string{"h2", "http/1.1"},
	CipherSuites: []uint16{
		tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
	},
	PreferServerCipherSuites: true,
	MinVersion:               tls.VersionTLS12,
	MaxVersion:               tls.VersionTLS13,
	CurvePreferences:         []tls.CurveID{tls.X25519, tls.CurveP256},
}

var (
	mu            sync.RWMutex
	_config       *Configuration
	_jwtAlgo      *jwt.HMACSHA
	_debugViaFlag bool
	defaultUserID = 8888
)

// Locker specific to writing the configuration to the disk, this happens
// in areas that might already be locked, so we don't want to crash the process.
var _writeLock sync.Mutex

// ApiConfiguration defines the configuration for the internal API that is
// exposed by the Elytra webserver.
type ApiConfiguration struct {
	// The interface that the internal webserver should bind to.
	Host string `default:"0.0.0.0" yaml:"host"`

	// The port that the internal webserver should bind to.
	Port int `default:"8080" yaml:"port"`

	// SSL configuration for the daemon.
	Ssl struct {
		Enabled         bool   `json:"enabled" yaml:"enabled"`
		CertificateFile string `json:"cert" yaml:"cert"`
		KeyFile         string `json:"key" yaml:"key"`
	}

	// Determines if functionality for allowing remote download of files into server directories
	// is enabled on this instance. If set to "true" remote downloads will not be possible for
	// servers.
	DisableRemoteDownload bool `json:"-" yaml:"disable_remote_download"`

	// RemoteDownloadAllowlist permits remote downloads from otherwise blocked internal destinations.
	// Entries may be hostnames, IP addresses, or CIDR ranges.
	RemoteDownloadAllowlist []string `json:"-" yaml:"remote_download_allowlist"`

	// The maximum size for files uploaded through the Panel in MB.
	UploadLimit int64 `default:"100" json:"upload_limit" yaml:"upload_limit"`

	// A list of IP address of proxies that may send a X-Forwarded-For header to set the true clients IP
	TrustedProxies []string `json:"trusted_proxies" yaml:"trusted_proxies"`

	// AllowLegacyRequestIDlessMutations temporarily permits mutating legacy job
	// routes to accept requests without an idempotency key. It exists only for a
	// controlled old-Panel/new-Elytra rolling upgrade and is deliberately excluded
	// from API configuration updates so the Panel cannot remotely weaken job
	// admission. Keep this disabled once every Panel submits jobs through the v2
	// request-id-required contract; retries without a request ID can otherwise run
	// the same backup mutation more than once.
	AllowLegacyRequestIDlessMutations bool `default:"false" json:"-" yaml:"allow_legacy_request_idless_mutations"`
}

// RemoteQueryConfiguration defines the configuration settings for remote requests
// from Elytra to the Panel.
type RemoteQueryConfiguration struct {
	// The amount of time in seconds that Elytra should allow for a request to the Panel API
	// to complete. If this time passes the request will be marked as failed. If your requests
	// are taking longer than 30 seconds to complete it is likely a performance issue that
	// should be resolved on the Panel, and not something that should be resolved by upping this
	// number.
	Timeout int `default:"30" yaml:"timeout"`

	// The number of servers to load in a single request to the Panel API when booting the
	// Elytra instance. A single request is initially made to the Panel to get this number
	// of servers, and then the pagination status is checked and additional requests are
	// fired off in parallel to request the remaining pages.
	//
	// It is not recommended to change this from the default as you will likely encounter
	// memory limits on your Panel instance. In the grand scheme of things 4 requests for
	// 50 servers is likely just as quick as two for 100 or one for 400, and will certainly
	// be less likely to cause performance issues on the Panel.
	BootServersPerPage int `default:"50" yaml:"boot_servers_per_page"`
}

type ConsoleThrottles struct {
	// Whether or not the throttler is enabled for this instance.
	Enabled bool `json:"enabled" yaml:"enabled" default:"true"`

	// The total number of lines that can be output in a given Period period before
	// a warning is triggered and counted against the server.
	Lines uint64 `json:"lines" yaml:"lines" default:"2000"`

	// The amount of time after which the number of lines processed is reset to 0. This runs in
	// a constant loop and is not affected by the current console output volumes. By default, this
	// will reset the processed line count back to 0 every 100ms.
	Period uint64 `json:"line_reset_interval" yaml:"line_reset_interval" default:"100"`
}

type Token struct {
	ID    string
	Token string
}

type Configuration struct {
	Token Token `json:"-" yaml:"-"`

	// The location from which this configuration instance was instantiated.
	path string

	// Determines if elytra should be running in debug mode. This value is ignored
	// if the debug flag is passed through the command line arguments.
	Debug bool

	AppName string `default:"Elytra" json:"app_name" yaml:"app_name"`

	// A unique identifier for this node in the Panel.
	Uuid string

	// An identifier for the token which must be included in any requests to the panel
	// so that the token can be looked up correctly.
	AuthenticationTokenId string `json:"token_id" yaml:"token_id"`

	// The token used when performing operations. Requests to this instance must
	// validate against it.
	AuthenticationToken string `json:"token" yaml:"token"`

	// ValidateTokenIssuerAudience controls whether the daemon validates the "iss"
	// (issuer) and "aud" (audience) claims of incoming JWTs in addition to the
	// signature and expiration checks that are always performed.
	//
	// The Panel mints every node token with `iss` set to the Panel's `app.url`
	// and `aud` set to the node's connection address. Validating these claims
	// hardens the daemon against tokens that were issued by, or intended for, a
	// different Panel/node.
	//
	// This option is DEFAULT-DISABLED because a mismatch between the configured
	// expected values and the values the Panel actually puts on the token would
	// reject EVERY request and lock operators out of their node. Operators should
	// only enable this AFTER confirming that their Panel `app.url` exactly matches
	// the daemon's configured remote (`remote`) and that their expected audience
	// matches the node connection address the Panel uses for this node.
	ValidateTokenIssuerAudience bool `default:"false" json:"validate_jwt_iss_aud" yaml:"validate_jwt_iss_aud"`

	// TokenExpectedIssuer optionally overrides the expected "iss" claim used when
	// ValidateTokenIssuerAudience is enabled. When left empty, the daemon falls
	// back to its known Panel remote URL (the `remote` / PanelLocation value),
	// which is what the Panel uses as the token issuer (`app.url`).
	TokenExpectedIssuer string `json:"token_expected_issuer" yaml:"token_expected_issuer"`

	// TokenExpectedAudience optionally sets the expected "aud" claim used when
	// ValidateTokenIssuerAudience is enabled. The Panel sets `aud` to this node's
	// connection address, which the daemon cannot reliably derive on its own, so
	// audience validation is only performed when a non-empty value is configured
	// here. When empty, only the issuer claim is validated.
	TokenExpectedAudience string `json:"token_expected_audience" yaml:"token_expected_audience"`

	// RestrictTransferDestinations controls whether the daemon refuses to push
	// server transfers to loopback, RFC1918 (10/8, 172.16/12, 192.168/16),
	// link-local, or other internal/private addresses. This is a defense against
	// a compromised Panel directing a node to exfiltrate a full server archive to
	// an arbitrary internal address (SSRF).
	//
	// This option is DEFAULT-DISABLED because the transfer destination is the
	// Panel-trusted connection address of another node (`$node->getConnectionAddress()`),
	// and real Pterodactyl/Pelican clusters routinely run their nodes on PRIVATE
	// IP addresses. Enabling this blocking by default would break legitimate
	// node-to-node transfers on the most common deployment topology. Only enable
	// this if your transfer destinations are NOT on private networks.
	RestrictTransferDestinations bool `default:"false" json:"restrict_transfer_destinations" yaml:"restrict_transfer_destinations"`

	Api    ApiConfiguration    `json:"api" yaml:"api"`
	System SystemConfiguration `json:"system" yaml:"system"`
	Docker DockerConfiguration `json:"docker" yaml:"docker"`

	// Defines internal throttling configurations for server processes to prevent
	// someone from running an endless loop that spams data to logs.
	Throttles ConsoleThrottles

	// The location where the panel is running that this daemon should connect to
	// to collect data and send events.
	PanelLocation string                   `json:"-" yaml:"remote"`
	RemoteQuery   RemoteQueryConfiguration `json:"remote_query" yaml:"remote_query"`

	// AllowedMounts is a list of allowed host-system mount points.
	// This is required to have the "Server Mounts" feature work properly.
	AllowedMounts []string `json:"-" yaml:"allowed_mounts"`

	// AllowedOrigins is a list of allowed request origins.
	// The Panel URL is automatically allowed, this is only needed for adding
	// additional origins.
	AllowedOrigins []string `json:"allowed_origins" yaml:"allowed_origins"`

	// AllowCORSPrivateNetwork sets the `Access-Control-Request-Private-Network` header which
	// allows client browsers to make requests to internal IP addresses over HTTP.  This setting
	// is only required by users running Elytra without SSL certificates and using internal IP
	// addresses in order to connect. Most users should NOT enable this setting.
	AllowCORSPrivateNetwork bool `json:"allow_cors_private_network" yaml:"allow_cors_private_network"`

	// IgnorePanelConfigUpdates causes confiuration updates that are sent by the panel to be ignored.
	IgnorePanelConfigUpdates bool `json:"ignore_panel_config_updates" yaml:"ignore_panel_config_updates"`
}

// PanelConfiguration contains the only configuration values the Panel is allowed
// to set on a node. Everything else in the configuration controls how Elytra itself
// runs on the host and must only be changed by the node operator.
type PanelConfiguration struct {
	Debug   bool   `json:"debug"`
	Uuid    string `json:"uuid"`
	TokenId string `json:"token_id"`
	Token   string `json:"token"`
	Api     struct {
		Host string `json:"host"`
		Port int    `json:"port"`
		Ssl  struct {
			Enabled         bool   `json:"enabled"`
			CertificateFile string `json:"cert"`
			KeyFile         string `json:"key"`
		} `json:"ssl"`
		UploadLimit int64 `json:"upload_limit"`
	} `json:"api"`
	System struct {
		Sftp struct {
			Port int `json:"bind_port"`
		} `json:"sftp"`
	} `json:"system"`
}

// PanelConfiguration returns the values in the configuration that the Panel is
// allowed to set.
func (c *Configuration) PanelConfiguration() PanelConfiguration {
	var p PanelConfiguration
	p.Debug = c.Debug
	p.Uuid = c.Uuid
	p.TokenId = c.AuthenticationTokenId
	p.Token = c.AuthenticationToken
	p.Api.Host = c.Api.Host
	p.Api.Port = c.Api.Port
	p.Api.Ssl.Enabled = c.Api.Ssl.Enabled
	p.Api.Ssl.CertificateFile = c.Api.Ssl.CertificateFile
	p.Api.Ssl.KeyFile = c.Api.Ssl.KeyFile
	p.Api.UploadLimit = c.Api.UploadLimit
	p.System.Sftp.Port = c.System.Sftp.Port
	return p
}

// ApplyPanelConfiguration sets the values in the configuration that the Panel is
// allowed to set.
func (c *Configuration) ApplyPanelConfiguration(p PanelConfiguration) {
	c.Debug = p.Debug
	c.Uuid = p.Uuid
	c.AuthenticationTokenId = p.TokenId
	c.AuthenticationToken = p.Token
	c.Api.Host = p.Api.Host
	c.Api.Port = p.Api.Port
	c.Api.Ssl.Enabled = p.Api.Ssl.Enabled
	c.Api.Ssl.CertificateFile = p.Api.Ssl.CertificateFile
	c.Api.Ssl.KeyFile = p.Api.Ssl.KeyFile
	c.Api.UploadLimit = p.Api.UploadLimit
	c.System.Sftp.Port = p.System.Sftp.Port
}

// NewAtPath creates a new struct and set the path where it should be stored.
// This function does not modify the currently stored global configuration.
func NewAtPath(path string) (*Configuration, error) {
	var c Configuration
	// Configures the default values for many of the configuration options present
	// in the structs. Values set in the configuration file take priority over the
	// default values.
	if err := defaults.Set(&c); err != nil {
		return nil, err
	}
	// Track the location where we created this configuration.
	c.path = path
	return &c, nil
}

// Set the global configuration instance. This is a blocking operation such that
// anything trying to set a different configuration value, or read the configuration
// will be paused until it is complete.
func Set(c *Configuration) {
	mu.Lock()
	defer mu.Unlock()
	token := c.Token.Token
	if token == "" {
		c.Token.Token = c.AuthenticationToken
		token = c.Token.Token
	}
	if _config == nil || _config.Token.Token != token {
		_jwtAlgo = jwt.NewHS256([]byte(token))
	}
	_config = c
}

// ResolveToken populates the derived Token field, preferring values pinned
// through the environment over those in the configuration itself.
//
// Set remote when the values came from the Panel. Local values may use
// "file://" or "$VAR" indirection; expanding one sent over the network would
// leak files and environment variables back out through the token we attach to
// every request. Environment overrides must already match remote values so a
// configuration update cannot leave Elytra and the Panel using different keys.
func (c *Configuration) ResolveToken(remote bool) error {
	resolve := func(name, env, local string) (string, error) {
		if remote && (strings.Contains(local, "$") || strings.HasPrefix(local, "file://")) {
			return "", fmt.Errorf("config: remote %s cannot use token indirection", name)
		}
		if env != "" {
			value, err := Expand(env)
			if err != nil {
				return "", err
			}
			if remote && value != local {
				return "", fmt.Errorf("config: remote %s does not match environment override", name)
			}
			return value, nil
		}
		if remote {
			return local, nil
		}
		return Expand(local)
	}

	var err error
	if c.Token.ID, err = resolve("token ID", os.Getenv("ELYTRA_TOKEN_ID"), c.AuthenticationTokenId); err != nil {
		return err
	}
	if c.Token.Token, err = resolve("token", os.Getenv("ELYTRA_TOKEN"), c.AuthenticationToken); err != nil {
		return err
	}
	return nil
}

// SetDebugViaFlag tracks if the application is running in debug mode because of
// a command line flag argument. If so we do not want to store that configuration
// change to the disk.
func SetDebugViaFlag(d bool) {
	mu.Lock()
	defer mu.Unlock()
	_config.Debug = d
	_debugViaFlag = d
}

// Get returns the global configuration instance. This is a thread-safe operation
// that will block if the configuration is presently being modified.
//
// Be aware that you CANNOT make modifications to the currently stored configuration
// by modifying the struct returned by this function. The only way to make
// modifications is by using the Update() function and passing data through in
// the callback.
func Get() *Configuration {
	c := GetIfConfigured()
	if c == nil {
		panic("config: global configuration has not been initialized")
	}
	return c
}

// GetIfConfigured returns a copy of the global configuration, or nil when
// startup has not installed one yet. Most runtime code should use Get so a
// missing configuration remains a programmer error. Narrow pre-startup and
// package-isolated paths can use this method when a conservative unset identity
// is safer than dereferencing a nil global.
func GetIfConfigured() *Configuration {
	mu.RLock()
	defer mu.RUnlock()
	if _config == nil {
		return nil
	}
	// Create a copy of the struct so that all modifications made beyond this
	// point are immutable.
	//goland:noinspection GoVetCopyLock
	c := *_config
	return &c
}

// Update performs an in-situ update of the global configuration object using
// a thread-safe mutex lock. This is the correct way to make modifications to
// the global configuration.
func Update(callback func(c *Configuration)) {
	mu.Lock()
	defer mu.Unlock()
	callback(_config)
}

// GetJwtAlgorithm returns the in-memory JWT algorithm.
func GetJwtAlgorithm() *jwt.HMACSHA {
	mu.RLock()
	defer mu.RUnlock()
	return _jwtAlgo
}

// WriteToDisk writes the configuration to the disk. This is a thread safe operation
// and will only allow one write at a time. Additional calls while writing are
// queued up.
func WriteToDisk(c *Configuration) error {
	_writeLock.Lock()
	defer _writeLock.Unlock()

	//goland:noinspection GoVetCopyLock
	ccopy := *c
	// If debugging is set with the flag, don't save that to the configuration file,
	// otherwise you'll always end up in debug mode.
	if _debugViaFlag {
		ccopy.Debug = false
	}
	if c.path == "" {
		return errors.New("cannot write configuration, no path defined in struct")
	}
	b, err := yaml.Marshal(&ccopy)
	if err != nil {
		return err
	}
	if err := os.WriteFile(c.path, b, 0o600); err != nil {
		return err
	}
	return nil
}

// Load reads the configuration from the provided file without resolving its
// token or storing it in the global singleton.
func Load(path string) (*Configuration, error) {
	b, err := os.ReadFile(path) //nolint:gosec // the configuration file chosen by the operator
	if err != nil {
		return nil, err
	}
	c, err := NewAtPath(path)
	if err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(b, c); err != nil {
		return nil, err
	}
	return c, nil
}

// FromFile reads the configuration from the provided file and stores it in the
// global singleton for this instance.
func FromFile(path string) error {
	c, err := Load(path)
	if err != nil {
		return err
	}

	if err := c.ResolveToken(false); err != nil {
		return err
	}

	// Store this configuration in the global state.
	Set(c)
	return nil
}

// Expand expands an input string by calling [os.ExpandEnv] to expand all
// environment variables, then checks if the value is prefixed with `file://`
// to support reading the value from a file.
//
// NOTE: the order of expanding environment variables first then checking if
// the value references a file is important. This behaviour allows a user to
// pass a value like `file://${CREDENTIALS_DIRECTORY}/token` to allow us to
// work with credentials loaded by systemd's `LoadCredential` (or `LoadCredentialEncrypted`)
// options without the user needing to assume the path of `CREDENTIALS_DIRECTORY`
// or use a preStart script to read the files for us.
func Expand(v string) (string, error) {
	// Expand environment variables within the string.
	//
	// NOTE: this may cause issues if the string contains `$` and doesn't intend
	// on getting expanded, however we are using this for our tokens which are
	// all alphanumeric characters only.
	v = os.ExpandEnv(v)

	// Handle files.
	const filePrefix = "file://"
	if strings.HasPrefix(v, filePrefix) {
		p := v[len(filePrefix):]

		b, err := os.ReadFile(p)
		if err != nil {
			return "", nil
		}
		v = string(bytes.TrimRight(bytes.TrimRight(b, "\r"), "\n"))
	}

	return v, nil
}
