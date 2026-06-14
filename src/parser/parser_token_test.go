package parser

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/buger/jsonparser"
	"github.com/pyrohost/elytra/src/config"
)

// TestNewTemplatableConfigOmitsSecrets is a regression test for
// GHSA-pfvc-3p5h-x7h6 (CVE-2026-52855): the daemon must never expose its secret
// configuration values (node authentication token / JWT signing key, registry
// credentials) to egg configuration-file templating, while still allowing the
// non-secret Docker network interface to be resolved.
func TestNewTemplatableConfigOmitsSecrets(t *testing.T) {
	c := &config.Configuration{}
	c.AuthenticationToken = "super-secret-token-value"
	c.AuthenticationTokenId = "super-secret-token-id"
	c.Docker.Network.Interface = "172.18.0.1"
	c.Docker.Registries = map[string]config.RegistryConfiguration{
		"registry.example": {Username: "registry-admin", Password: "registry-hunter2"},
	}

	mb, err := json.Marshal(newTemplatableConfig(c))
	if err != nil {
		t.Fatalf("failed to marshal templatable config: %v", err)
	}
	rendered := string(mb)

	for _, secret := range []string{
		"super-secret-token-value",
		"super-secret-token-id",
		"registry-admin",
		"registry-hunter2",
	} {
		if strings.Contains(rendered, secret) {
			t.Errorf("templatable config leaked secret %q; rendered=%s", secret, rendered)
		}
	}

	// The non-secret Docker network interface must still be resolvable so that
	// legitimate eggs referencing {{config.docker.interface}} keep working.
	if !strings.Contains(rendered, "172.18.0.1") {
		t.Errorf("templatable config dropped the docker interface; rendered=%s", rendered)
	}
}

// TestLookupConfigurationValueDoesNotResolveToken verifies the end-to-end
// templating lookup: a {{config.token}} placeholder must be left intact (the
// secret must not be substituted), while {{config.docker.interface}} resolves.
func TestLookupConfigurationValueDoesNotResolveToken(t *testing.T) {
	c := &config.Configuration{}
	c.AuthenticationToken = "super-secret-token-value"
	c.Docker.Network.Interface = "172.18.0.1"

	mb, err := json.Marshal(newTemplatableConfig(c))
	if err != nil {
		t.Fatalf("failed to marshal templatable config: %v", err)
	}

	f := &ConfigurationFile{configuration: mb}

	tokenRepl := ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{value: []byte("{{config.token}}"), valueType: jsonparser.String},
	}
	got, err := f.LookupConfigurationValue(tokenRepl)
	if err != nil {
		t.Fatalf("unexpected error looking up token: %v", err)
	}
	// The token key is not present in the templatable allow-list, so it resolves
	// to nothing (the daemon's existing not-found behaviour). The security-
	// critical property is simply that the secret is never substituted in.
	if strings.Contains(got, "super-secret-token-value") {
		t.Errorf("token secret leaked into templated value: %q", got)
	}

	ifaceRepl := ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{value: []byte("{{config.docker.interface}}"), valueType: jsonparser.String},
	}
	got, err = f.LookupConfigurationValue(ifaceRepl)
	if err != nil {
		t.Fatalf("unexpected error looking up docker interface: %v", err)
	}
	if got != "172.18.0.1" {
		t.Errorf("expected docker interface to resolve to 172.18.0.1, got %q", got)
	}
}
