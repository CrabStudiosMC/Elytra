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
	if cap(policy.streamGuard.slots) != 1 {
		t.Fatalf("stream guard capacity = %d, want 1", cap(policy.streamGuard.slots))
	}
	if policy.admissionTimeout != defaultBackupDownloadAdmissionTimeout ||
		policy.downloadTimeout != defaultBackupDownloadTimeout ||
		policy.writeIdleTimeout != defaultBackupDownloadWriteIdleTimeout {
		t.Fatal("zero-value configuration did not use safe download defaults")
	}

	policy = newBackupDownloadPolicy(config.Backups{
		DownloadConcurrency:           1000,
		ExperimentalStreamConcurrency: 1000,
		DownloadAdmissionTimeout:      1000,
		DownloadTimeout:               int((60 * 24 * time.Hour) / time.Second),
		DownloadWriteIdleTimeout:      10000,
	})
	if cap(policy.guard.slots) != 64 {
		t.Fatalf("bounded concurrency = %d, want 64", cap(policy.guard.slots))
	}
	if cap(policy.streamGuard.slots) != 63 {
		t.Fatalf("bounded stream guard capacity = %d, want 63", cap(policy.streamGuard.slots))
	}
	if policy.admissionTimeout != 5*time.Minute || policy.downloadTimeout != maxBackupDownloadTimeout || policy.writeIdleTimeout != time.Hour {
		t.Fatal("unsafe download policy values were not bounded")
	}
}

func TestBackupDownloadPolicyReservesStableCapacityFromExperimentalStreams(t *testing.T) {
	policy := newBackupDownloadPolicy(config.Backups{
		DownloadConcurrency:           2,
		ExperimentalStreamConcurrency: 2,
	})
	if got := cap(policy.streamGuard.slots); got != 1 {
		t.Fatalf("stream guard capacity = %d, want 1 stable slot reserved", got)
	}

	streamPermit, ok := policy.streamGuard.TryAcquire()
	if !ok {
		t.Fatal("first experimental stream was not admitted")
	}
	defer streamPermit.Release()
	if permit, ok := policy.streamGuard.TryAcquire(); ok {
		permit.Release()
		t.Fatal("experimental streams consumed capacity reserved for stable downloads")
	}
}

func TestBackupDownloadPolicyClampsStreamCapacityWhenGlobalLimitIsOne(t *testing.T) {
	policy := newBackupDownloadPolicy(config.Backups{
		DownloadConcurrency:           1,
		ExperimentalStreamConcurrency: 64,
	})
	if got := cap(policy.streamGuard.slots); got != 1 {
		t.Fatalf("stream guard capacity = %d, want global limit 1", got)
	}
}
