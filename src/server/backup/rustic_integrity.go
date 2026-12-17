package backup

import (
	"context"
	"fmt"

	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/remote"
)

// RusticConfigProvider supplies the panel's repository settings for one backend.
type RusticConfigProvider interface {
	GetServerRusticConfig(context.Context, string, string) (remote.RusticBackupRequest, error)
}

// IntegrityRepository pairs an open repository with its panel backend name.
type IntegrityRepository struct {
	Backend string
	Repo    Repository
}

// OpenIntegrityRepositories tries local storage then S3, even if one backend
// fails. The caller must close each successful repository. The returned
// failures are safe to include in a panel report.
func OpenIntegrityRepositories(ctx context.Context, client RusticConfigProvider, serverID string, l *log.Entry) ([]IntegrityRepository, []string) {
	repositories := make([]IntegrityRepository, 0, 2)
	failures := make([]string, 0, 2)
	for _, backend := range []string{"local", "s3"} {
		failure := fmt.Sprintf("unable to inspect configured %s backup repository", backend)
		settings, err := client.GetServerRusticConfig(ctx, serverID, backend)
		if err != nil {
			l.WithError(err).Errorf("could not load %s rustic repository configuration for integrity check", backend)
			failures = append(failures, failure)
			continue
		}

		cfg := ConfigFromRemote(serverID, backend, settings)
		var repository Repository
		switch backend {
		case "local":
			if cfg.LocalPath == "" {
				continue
			}
			repository, err = NewLocalRepository(cfg)
		case "s3":
			// A blank path selects the legacy S3 layout. Only the bucket
			// determines whether this server has S3 backups configured.
			if cfg.S3Config == nil || cfg.S3Config.Bucket == "" {
				continue
			}
			repository, err = NewS3Repository(cfg)
		}
		if err != nil {
			l.WithError(err).Errorf("could not open %s rustic repository for integrity check", backend)
			failures = append(failures, failure)
			continue
		}
		repositories = append(repositories, IntegrityRepository{Backend: backend, Repo: repository})
	}
	return repositories, failures
}
