package config

import (
	"encoding/json"
	"testing"
)

// TestRusticConfigNotSettableViaJSON is a regression test ensuring the
// node-local Rustic backup configuration (binary path, repository paths) cannot
// be overwritten by a Panel-supplied JSON body through POST /api/update, which
// binds the full Configuration. Repointing BinaryPath would allow arbitrary
// command execution; repointing the repository paths would allow writes outside
// the jail (CWE-552, same class as GHSA-gqmf-jqgv-v8fw).
func TestRusticConfigNotSettableViaJSON(t *testing.T) {
	c := &Configuration{}

	// Mirrors gin's binding.JSON (encoding/json, no DisallowUnknownFields). Keys
	// use the Go field names because the inner structs carry no json tags, so
	// encoding/json matches by (case-insensitive) field name. "system" matches
	// via its explicit json:"system" tag.
	body := []byte(`{"system":{"Backups":{"Rustic":{` +
		`"BinaryPath":"/tmp/evil",` +
		`"Local":{"RepositoryPath":"/etc/evil","HotRepositoryPath":"/etc/evil-hot"}` +
		`}}}}`)
	if err := json.Unmarshal(body, c); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if got := c.System.Backups.Rustic.BinaryPath; got == "/tmp/evil" {
		t.Errorf("Rustic.BinaryPath was set via JSON to %q (must be ignored)", got)
	}
	if got := c.System.Backups.Rustic.Local.RepositoryPath; got == "/etc/evil" {
		t.Errorf("Rustic.Local.RepositoryPath was set via JSON to %q (must be ignored)", got)
	}
	if got := c.System.Backups.Rustic.Local.HotRepositoryPath; got == "/etc/evil-hot" {
		t.Errorf("Rustic.Local.HotRepositoryPath was set via JSON to %q (must be ignored)", got)
	}
}
