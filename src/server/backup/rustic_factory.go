package backup

import (
	"context"

	"emperror.dev/errors"

	"github.com/pyrohost/elytra/src/remote"
)

// NewRustic constructs a legacy backup without a server or repository path.
//
// Deprecated: Use NewRusticBackup to handle configuration errors.
func NewRustic(client remote.Client, uuid string, ignore string, backupType string, s3Creds *remote.S3Credentials, password string) *RusticBackup {
	return NewRusticWithServerPath(client, "", uuid, ignore, backupType, s3Creds, password, "")
}

// NewRusticWithServerPath preserves the original constructor's return type.
//
// Deprecated: Use NewRusticBackup to handle configuration errors.
func NewRusticWithServerPath(client remote.Client, serverUuid string, backupUuid string, ignore string, backupType string, s3Creds *remote.S3Credentials, password string, repoPath string) *RusticBackup {
	cfg := Config{
		BackupUUID:     backupUuid,
		ServerUUID:     serverUuid,
		Password:       password,
		BackupType:     backupType,
		LocalPath:      repoPath,
		IgnorePatterns: ignore,
		S3Config:       S3ConfigFromRemote(s3Creds),
	}

	backup, err := NewRusticBackup(client, cfg)
	if err == nil {
		return backup
	}

	// Legacy callers can still inspect the metadata when no repository opened.
	return &RusticBackup{
		Backup: Backup{
			client:  client,
			Uuid:    backupUuid,
			Ignore:  ignore,
			adapter: AdapterType("rustic_" + backupType),
		},
		config: cfg,
	}
}

// LocateRusticBySnapshotID finds a rustic backup by snapshot ID (preferred method)
func LocateRusticBySnapshotID(client remote.Client, serverUuid string, snapshotID string, backupType string, s3Creds *remote.S3Credentials, password string, repoPath string) (*RusticBackup, error) {
	return LocateRusticBySnapshotIDContext(context.Background(), client, serverUuid, snapshotID, backupType, s3Creds, password, repoPath)
}

// LocateRusticBySnapshotIDContext finds a rustic backup using the caller's
// context for repository access. Restore jobs use this form so cancellation and
// their deadline propagate through snapshot preflight.
func LocateRusticBySnapshotIDContext(ctx context.Context, client remote.Client, serverUuid string, snapshotID string, backupType string, s3Creds *remote.S3Credentials, password string, repoPath string) (*RusticBackup, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config := Config{
		ServerUUID: serverUuid,
		Password:   password,
		BackupType: backupType,
		LocalPath:  repoPath,
		S3Config:   S3ConfigFromRemote(s3Creds),
	}

	backup, err := NewRusticBackup(client, config)
	if err != nil {
		return nil, err
	}

	// For deletion or restore, set the snapshot ID directly
	if snapshotID == "" {
		// NULL snapshot ID means failed backup - nothing to delete
		backup.snapshot = nil
		return backup, nil
	}

	// Get the snapshot details from the repository
	snapshot, err := backup.repository.GetSnapshot(ctx, snapshotID)
	if err != nil {
		_ = backup.Close()
		return nil, errors.Wrap(err, "failed to get snapshot details")
	}
	if !snapshotMatchesIdentifier(snapshot, snapshotID) {
		_ = backup.Close()
		return nil, errors.New("repository returned a different snapshot than requested")
	}

	backup.snapshot = snapshot
	return backup, nil
}

// ConfigFromRemote uses the requested backend, including for panel responses
// that omit the backup type or use the default S3 repository path.
func ConfigFromRemote(serverID, backend string, settings remote.RusticBackupRequest) Config {
	cfg := Config{
		ServerUUID: serverID,
		BackupType: backend,
		Password:   settings.RepositoryPassword,
		LocalPath:  settings.RepositoryPath,
	}
	if backend == "s3" {
		cfg.S3Config = S3ConfigFromRemote(settings.S3Credentials)
	}
	return cfg
}

// S3ConfigFromRemote copies the panel credentials and endpoint options into a repository configuration.
func S3ConfigFromRemote(credentials *remote.S3Credentials) *S3Config {
	if credentials == nil {
		return nil
	}
	return &S3Config{
		Bucket:          credentials.Bucket,
		Region:          credentials.Region,
		Endpoint:        credentials.Endpoint,
		ReadEndpoint:    credentials.ReadEndpoint,
		AccessKeyID:     credentials.AccessKeyID,
		SecretAccessKey: credentials.SecretAccessKey,
		SessionToken:    credentials.SessionToken,
		ForcePathStyle:  credentials.ForcePathStyle,
		DisableSSL:      credentials.DisableSSL,
		CACertPath:      credentials.CACertPath,
	}
}
