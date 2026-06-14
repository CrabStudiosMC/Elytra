package parser

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/buger/jsonparser"
	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

// TestParseExposesOnlyAllowlistedConfig is the end-to-end regression test for
// GHSA-pfvc-3p5h-x7h6. Unlike the helper-level tests, it drives the actual
// ConfigurationFile.Parse() path — the line that was vulnerable — by letting
// Parse populate f.configuration from the live daemon config, then resolving
// placeholders against the context Parse built. If Parse ever regresses to
// marshalling the full config.Get(), {{config.token}} would resolve to the live
// token and this test fails.
func TestParseExposesOnlyAllowlistedConfig(t *testing.T) {
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatalf("failed to build config: %v", err)
	}
	cfg.AuthenticationToken = "super-secret-token-value"
	cfg.AuthenticationTokenId = "super-secret-token-id"
	cfg.Docker.Network.Interface = "172.18.0.1"
	config.Set(cfg)

	root := t.TempDir()
	fs, err := ufs.NewUnixFS(root, true)
	if err != nil {
		t.Fatalf("failed to create ufs: %v", err)
	}
	defer fs.Close()

	file, err := fs.Touch("test.txt", ufs.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("failed to create file: %v", err)
	}
	defer file.Close()

	cf := ConfigurationFile{FileName: "test.txt", Parser: File}
	if err := cf.Parse(file); err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	// The token must NOT be resolvable through the templating context that Parse
	// built. With the vulnerability present this returns the live token.
	token, err := cf.LookupConfigurationValue(ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{value: []byte("{{config.token}}"), valueType: jsonparser.String},
	})
	if err != nil {
		t.Fatalf("lookup token failed: %v", err)
	}
	if strings.Contains(token, "super-secret-token-value") {
		t.Errorf("Parse() exposed the daemon token to templating: %q", token)
	}

	// The non-secret Docker interface must still resolve for legitimate eggs.
	iface, err := cf.LookupConfigurationValue(ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{value: []byte("{{config.docker.interface}}"), valueType: jsonparser.String},
	})
	if err != nil {
		t.Fatalf("lookup interface failed: %v", err)
	}
	if iface != "172.18.0.1" {
		t.Errorf("expected docker interface to resolve to 172.18.0.1, got %q", iface)
	}
}
