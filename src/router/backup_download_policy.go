package router

import (
	"time"

	"github.com/pyrohost/elytra/src/config"
)

const (
	defaultBackupDownloadAdmissionTimeout = 30 * time.Second
	defaultBackupDownloadTimeout          = 24 * time.Hour
	defaultBackupDownloadWriteIdleTimeout = 2 * time.Minute
	maxBackupDownloadTimeout              = 30 * 24 * time.Hour
)

// backupDownloadPolicy is immutable after router construction. Keeping the
// guard on the router instance avoids a mutable package-global semaphore when
// tests or embedded users construct more than one engine.
type backupDownloadPolicy struct {
	guard            *backupDownloadGuard
	admissionTimeout time.Duration
	downloadTimeout  time.Duration
	writeIdleTimeout time.Duration
}

func newBackupDownloadPolicy(cfg config.Backups) *backupDownloadPolicy {
	concurrency := cfg.DownloadConcurrency
	if concurrency < 1 {
		concurrency = defaultConcurrentBackupDownloads
	}
	// A bad node-local value must not turn one daemon into an unbounded Rustic
	// process launcher. Operators needing more can split workloads across nodes.
	if concurrency > 64 {
		concurrency = 64
	}

	return &backupDownloadPolicy{
		guard: newBackupDownloadGuard(concurrency),
		admissionTimeout: boundedBackupDownloadDuration(
			cfg.DownloadAdmissionTimeout,
			defaultBackupDownloadAdmissionTimeout,
			5*time.Minute,
		),
		downloadTimeout: boundedBackupDownloadDuration(
			cfg.DownloadTimeout,
			defaultBackupDownloadTimeout,
			maxBackupDownloadTimeout,
		),
		writeIdleTimeout: boundedBackupDownloadDuration(
			cfg.DownloadWriteIdleTimeout,
			defaultBackupDownloadWriteIdleTimeout,
			time.Hour,
		),
	}
}

func boundedBackupDownloadDuration(seconds int, fallback, maximum time.Duration) time.Duration {
	if seconds < 1 {
		return fallback
	}
	if int64(seconds) > int64(maximum/time.Second) {
		return maximum
	}
	return time.Duration(seconds) * time.Second
}
