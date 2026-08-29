package config

import "testing"

func TestBackupDownloadConfigurationDefaults(t *testing.T) {
	cfg, err := NewAtPath(t.TempDir() + "/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	backups := cfg.System.Backups
	if backups.DownloadConcurrency != 2 ||
		backups.DownloadAdmissionTimeout != 30 ||
		backups.DownloadTimeout != 86400 ||
		backups.DownloadWriteIdleTimeout != 120 {
		t.Fatalf("unexpected backup download defaults: %+v", backups)
	}
}
