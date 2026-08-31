package config

import "testing"

func TestBackupDownloadConfigurationDefaults(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	backups := cfg.System.Backups
	if backups.DownloadConcurrency != 2 ||
		backups.ExperimentalStreamConcurrency != 1 ||
		backups.DownloadAdmissionTimeout != 30 ||
		backups.DownloadTimeout != 86400 ||
		backups.DownloadWriteIdleTimeout != 120 ||
		backups.Rustic.PruneTimeout != 21600 ||
		backups.Rustic.PruneCleanupTimeout != 3600 ||
		backups.Rustic.DeleteAllTimeout != 86400 ||
		backups.Rustic.IntegrityCheckTimeout != 86400 {
		t.Fatalf("unexpected backup download defaults: %+v", backups)
	}
}

func TestExperimentalBackupStreamConcurrencyEnvironmentOverride(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	// MergeEnv intentionally fills zero values only; clear the default to model
	// an operator-provided environment override in container deployments.
	cfg.System.Backups.ExperimentalStreamConcurrency = 0
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_EXPERIMENTAL_STREAM_CONCURRENCY", "3")
	if err := MergeEnv(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.System.Backups.ExperimentalStreamConcurrency != 3 {
		t.Fatalf("unexpected experimental stream concurrency: %d", cfg.System.Backups.ExperimentalStreamConcurrency)
	}
}

func TestBackupMaintenanceTimeoutEnvironmentOverrides(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_PRUNE_CLEANUP_TIMEOUT", "7200")
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_DELETE_ALL_TIMEOUT", "43200")
	if err := MergeEnv(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.System.Backups.Rustic.PruneCleanupTimeout != 7200 {
		t.Fatalf("unexpected prune cleanup timeout from environment: %d", cfg.System.Backups.Rustic.PruneCleanupTimeout)
	}
	if cfg.System.Backups.Rustic.DeleteAllTimeout != 43200 {
		t.Fatalf("unexpected delete-all timeout from environment: %d", cfg.System.Backups.Rustic.DeleteAllTimeout)
	}
}

func TestBackupIntegrityTimeoutEnvironmentOverride(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ELYTRA_SYSTEM_BACKUPS_RUSTIC_INTEGRITY_CHECK_TIMEOUT", "43200")
	if err := MergeEnv(cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.System.Backups.Rustic.IntegrityCheckTimeout != 43200 {
		t.Fatalf("unexpected integrity timeout from environment: %d", cfg.System.Backups.Rustic.IntegrityCheckTimeout)
	}
}
