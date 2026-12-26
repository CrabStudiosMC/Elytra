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

// Only scheduled checks should skip repositories without successful backups.
type scheduledRepositories struct{ remote.Client }

func (c scheduledRepositories) GetServerRusticConfig(ctx context.Context, id, backend string) (remote.RusticBackupRequest, error) {
	return c.GetScheduledIntegrityConfig(ctx, id, backend)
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

	repos, openFailures := backup.OpenIntegrityRepositories(ctx, scheduledRepositories{client}, s.ID(), sl)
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
		result, err := r.Repo.Check(checkCtx, backup.CheckOptions{ReadDataSubsetPercent: c.readDataSubsetPercent})
		cancel()
		if err != nil {
			sl.WithField("backend", r.Backend).WithError(err).Error("failed to start integrity check")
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

func closeAll(repos []backup.IntegrityRepository) {
	for _, r := range repos {
		_ = r.Repo.Close()
	}
}
