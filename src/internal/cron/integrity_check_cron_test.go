package cron

import (
	"context"
	"errors"
	"testing"

	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/remote"
)

type failingIntegrityConfigProvider struct{}

func (failingIntegrityConfigProvider) GetServerRusticConfig(context.Context, string, string) (remote.RusticBackupRequest, error) {
	return remote.RusticBackupRequest{}, errors.New("panel unavailable")
}

func TestOpenRusticRepositoriesReportsConfigurationFailures(t *testing.T) {
	repos, failures := openRusticRepositories(context.Background(), failingIntegrityConfigProvider{}, "server", log.WithField("test", true))
	if len(repos) != 0 {
		t.Fatalf("expected no repositories, got %d", len(repos))
	}
	if len(failures) != 2 {
		t.Fatalf("expected both configuration failures, got %#v", failures)
	}
}

func TestCheckMode(t *testing.T) {
	tests := map[int]string{0: "index", 5: "subset-5", 100: "full", 7: "subset"}
	for subset, expected := range tests {
		if actual := checkMode(subset); actual != expected {
			t.Fatalf("checkMode(%d) = %q, want %q", subset, actual, expected)
		}
	}
}
