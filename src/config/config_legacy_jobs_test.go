package config

import (
	"encoding/json"
	"testing"

	"gopkg.in/yaml.v2"
)

func TestLegacyMutationCompatibilityIsOffByDefaultAndNodeLocal(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Api.AllowLegacyRequestIDlessMutations {
		t.Fatal("request-ID-less legacy mutations must fail closed by default")
	}

	if err := json.Unmarshal([]byte(`{"api":{"allow_legacy_request_idless_mutations":true}}`), cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Api.AllowLegacyRequestIDlessMutations {
		t.Fatal("Panel-supplied JSON enabled the node-local compatibility mode")
	}

	if err := yaml.Unmarshal([]byte("api:\n  allow_legacy_request_idless_mutations: true\n"), cfg); err != nil {
		t.Fatal(err)
	}
	if !cfg.Api.AllowLegacyRequestIDlessMutations {
		t.Fatal("explicit node-local YAML did not enable compatibility mode")
	}
}
