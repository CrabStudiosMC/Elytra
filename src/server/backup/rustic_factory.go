package backup

import (
	"context"

	"emperror.dev/errors"

	"github.com/pyrohost/elytra/src/remote"
)

// NewRustic creates a new rustic backup instance (legacy interface)
// somebody please refactor this - ellie
func NewRustic(client remote.Client, uuid string, ignore string, backupType string, s3Creds *remote.S3Credentials, password string) *RusticBackup {
	config := Config{
		BackupUUID:     uuid,
		Password:       password,
		BackupType:     backupType,
		IgnorePatterns: ignore,
	}

	// Convert S3 credentials if provided
	if s3Creds != nil {
		config.S3Config = s3ConfigFromRemote(s3Creds)
	}

	backup, err := NewRusticBackup(client, config)
	if err != nil {
		// Return a broken backup for backward compatibility
		return &RusticBackup{
			Backup: Backup{
				client:  client,
				Uuid:    uuid,
				Ignore:  ignore,
				adapter: AdapterType("rustic_" + backupType),
			},
			config: config,
		}
	}

	return backup
}

// NewRusticWithServerPath creates a new rustic backup instance with server path (legacy interface)
func NewRusticWithServerPath(client remote.Client, serverUuid string, backupUuid string, ignore string, backupType string, s3Creds *remote.S3Credentials, password string, repoPath string) *RusticBackup {
	config := Config{
		BackupUUID:     backupUuid,
		ServerUUID:     serverUuid,
		Password:       password,
		BackupType:     backupType,
		LocalPath:      repoPath,
		IgnorePatterns: ignore,
	}

	// Convert S3 credentials if provided
	if s3Creds != nil {
		config.S3Config = s3ConfigFromRemote(s3Creds)
	}

	backup, err := NewRusticBackup(client, config)
	if err != nil {
		// Return a broken backup for backward compatibility
		return &RusticBackup{
			Backup: Backup{
				client:  client,
				Uuid:    backupUuid,
				Ignore:  ignore,
				adapter: AdapterType("rustic_" + backupType),
			},
			config: config,
		}
	}

	return backup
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
	}

	// Convert S3 credentials if provided
	if s3Creds != nil {
		config.S3Config = s3ConfigFromRemote(s3Creds)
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

func s3ConfigFromRemote(credentials *remote.S3Credentials) *S3Config {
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
