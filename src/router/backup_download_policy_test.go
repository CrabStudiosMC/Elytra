package router

import (
	"testing"
	"time"

	"github.com/pyrohost/elytra/src/config"
)

func TestBackupDownloadPolicyUsesSafeDefaultsAndBounds(t *testing.T) {
	policy := newBackupDownloadPolicy(config.Backups{})
	if cap(policy.guard.slots) != defaultConcurrentBackupDownloads {
		t.Fatalf("default concurrency = %d", cap(policy.guard.slots))
	}
	if policy.admissionTimeout != defaultBackupDownloadAdmissionTimeout ||
		policy.downloadTimeout != defaultBackupDownloadTimeout ||
		policy.writeIdleTimeout != defaultBackupDownloadWriteIdleTimeout {
		t.Fatal("zero-value configuration did not use safe download defaults")
	}

	policy = newBackupDownloadPolicy(config.Backups{
		DownloadConcurrency:      1000,
		DownloadAdmissionTimeout: 1000,
		DownloadTimeout:          int((60 * 24 * time.Hour) / time.Second),
		DownloadWriteIdleTimeout: 10000,
	})
	if cap(policy.guard.slots) != 64 {
		t.Fatalf("bounded concurrency = %d, want 64", cap(policy.guard.slots))
	}
	if policy.admissionTimeout != 5*time.Minute || policy.downloadTimeout != maxBackupDownloadTimeout || policy.writeIdleTimeout != time.Hour {
		t.Fatal("unsafe download policy values were not bounded")
	}
}
