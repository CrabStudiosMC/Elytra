package cron

import (
	"context"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
	"github.com/pyrohost/elytra/src/system"
)

const (
	// perCheckTimeout caps how long any single rustic check is allowed to run
	// before it's killed. A subset-5 scan on a busy S3 repo is well under this
	// in normal operation; this is a safety net against a hung subprocess.
	perCheckTimeout = 30 * time.Minute
)

// integrityCheckCron periodically runs `rustic check` against each server's
// configured backup repositories and reports the result to the Panel.
type integrityCheckCron struct {
	mu      *system.AtomicBool
	manager *server.Manager
	// readDataSubsetPercent controls the depth of the check this run performs.
	// 0 = index only (fast, daily). 5 = read 5% of packs (weekly).
	readDataSubsetPercent int
}

func (c *integrityCheckCron) Run(ctx context.Context) error {
	if !c.mu.SwapIf(true) {
		return errors.WithStack(ErrCronRunning)
	}
	defer c.mu.Store(false)

	l := log.WithField("subsystem", "cron").WithField("cron", "backup_integrity")
	servers := c.manager.All()
	client := c.manager.Client()

	for _, s := range servers {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.checkServer(ctx, l, client, s)
	}
	return nil
}

// checkServer runs an integrity check for every rustic repository configured
// for a single server, reporting the worst outcome back to the panel.
//
// "Worst" precedence: error > ok. A check that errored on any repo (local or
// S3) wins over one that succeeded — the panel should surface that something
// needs attention.
func (c *integrityCheckCron) checkServer(ctx context.Context, l *log.Entry, client remote.Client, s *server.Server) {
	sl := l.WithField("server", s.ID())
	lease, err := c.manager.AcquireBackupLeaseContext(ctx, s.ID())
	if err != nil {
		sl.WithError(err).Debug("skipping integrity check because repository access is unavailable")
		return
	}
	defer lease.Release()

	repos, openFailures := openRusticRepositories(ctx, client, s.ID(), sl)
	if len(repos) == 0 && len(openFailures) == 0 {
		return
	}
	defer closeAll(repos)

	mode := checkMode(c.readDataSubsetPercent)
	var worst *backup.CheckResult
	if len(openFailures) > 0 {
		worst = &backup.CheckResult{
			OK:        false,
			Mode:      mode,
			CheckedAt: time.Now().UTC(),
			Error:     openFailures[0],
		}
	}
	for _, r := range repos {
		checkCtx, cancel := context.WithTimeout(ctx, perCheckTimeout)
		result, err := r.repo.Check(checkCtx, backup.CheckOptions{ReadDataSubsetPercent: c.readDataSubsetPercent})
		cancel()
		if err != nil {
			sl.WithField("backend", r.backendType).WithError(err).Error("failed to start integrity check")
			result = &backup.CheckResult{OK: false, Mode: mode, Error: "failed to run rustic check", CheckedAt: time.Now().UTC()}
		}
		if worst == nil || (worst.OK && !result.OK) {
			worst = result
		}
	}
	if worst == nil {
		return
	}

	status := "ok"
	if !worst.OK {
		status = "error"
	}
	reportCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.ReportBackupIntegrityStatus(reportCtx, s.ID(), remote.BackupIntegrityStatusRequest{
		Status:    status,
		Mode:      worst.Mode,
		CheckedAt: worst.CheckedAt.UTC().Format(time.RFC3339),
		Error:     worst.Error,
	}); err != nil {
		sl.WithError(err).Warn("failed to report integrity status to panel")
	}
}

type openRepo struct {
	backendType string
	repo        backup.Repository
}

type rusticConfigProvider interface {
	GetServerRusticConfig(context.Context, string, string) (remote.RusticBackupRequest, error)
}

// openRusticRepositories asks the panel for both possible rustic configs
// (local + s3) and returns Repositories for whichever the panel actually has
// configured. Servers with no rustic backups configured will return [].
func openRusticRepositories(ctx context.Context, client rusticConfigProvider, serverUUID string, l *log.Entry) ([]openRepo, []string) {
	out := make([]openRepo, 0, 2)
	failures := make([]string, 0, 2)

	if localConfig, err := client.GetServerRusticConfig(ctx, serverUUID, "local"); err != nil {
		l.WithError(err).Error("could not load local rustic repository configuration for integrity check")
		failures = append(failures, "unable to inspect configured local backup repository")
	} else if localConfig.RepositoryPath != "" {
		cfg := backup.Config{
			ServerUUID: serverUUID,
			Password:   localConfig.RepositoryPassword,
			BackupType: "local",
			LocalPath:  localConfig.RepositoryPath,
		}
		if repo, err := backup.NewLocalRepository(cfg); err == nil {
			out = append(out, openRepo{backendType: "local", repo: repo})
		} else {
			l.WithError(err).Error("could not build local rustic repository for integrity check")
			failures = append(failures, "unable to inspect configured local backup repository")
		}
	}

	// An empty repository path is the supported legacy S3 layout
	// (rustic-repos/<server UUID>), not evidence that S3 is unconfigured. The
	// bucket is the authoritative configuredness signal for this adapter.
	if s3Config, err := client.GetServerRusticConfig(ctx, serverUUID, "s3"); err != nil {
		l.WithError(err).Error("could not load s3 rustic repository configuration for integrity check")
		failures = append(failures, "unable to inspect configured s3 backup repository")
	} else if s3Config.S3Credentials != nil && s3Config.S3Credentials.Bucket != "" {
		cfg := backup.Config{
			ServerUUID: serverUUID,
			Password:   s3Config.RepositoryPassword,
			BackupType: "s3",
			LocalPath:  s3Config.RepositoryPath,
			S3Config: &backup.S3Config{
				Bucket:          s3Config.S3Credentials.Bucket,
				Region:          s3Config.S3Credentials.Region,
				Endpoint:        s3Config.S3Credentials.Endpoint,
				ReadEndpoint:    s3Config.S3Credentials.ReadEndpoint,
				AccessKeyID:     s3Config.S3Credentials.AccessKeyID,
				SecretAccessKey: s3Config.S3Credentials.SecretAccessKey,
				SessionToken:    s3Config.S3Credentials.SessionToken,
				ForcePathStyle:  s3Config.S3Credentials.ForcePathStyle,
				DisableSSL:      s3Config.S3Credentials.DisableSSL,
				CACertPath:      s3Config.S3Credentials.CACertPath,
			},
		}
		if repo, err := backup.NewS3Repository(cfg); err == nil {
			out = append(out, openRepo{backendType: "s3", repo: repo})
		} else {
			l.WithError(err).Error("could not build s3 rustic repository for integrity check")
			failures = append(failures, "unable to inspect configured s3 backup repository")
		}
	}

	return out, failures
}

func checkMode(subset int) string {
	switch subset {
	case 0:
		return "index"
	case 5:
		return "subset-5"
	case 100:
		return "full"
	default:
		return "subset"
	}
}

func closeAll(repos []openRepo) {
	for _, r := range repos {
		_ = r.repo.Close()
	}
}
