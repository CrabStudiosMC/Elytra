package jobs

import (
	"context"
	"fmt"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/google/uuid"

	"github.com/pyrohost/elytra/src/remote"
	"github.com/pyrohost/elytra/src/server"
	"github.com/pyrohost/elytra/src/server/backup"
)

const backupIntegrityJobType = "backup_integrity"

const defaultBackupIntegrityTimeout = 24 * time.Hour

// backupIntegrityClient is deliberately narrower than remote.Client so the
// integrity job's Panel interactions can be tested independently from every
// other daemon callback.
type backupIntegrityClient interface {
	backup.RusticConfigProvider
	ReportBackupIntegrityStatus(context.Context, string, remote.BackupIntegrityStatusRequest) error
}

type integrityRepositoryOpener func(context.Context, backup.RusticConfigProvider, string, *log.Entry) ([]backup.IntegrityRepository, []string)

// BackupIntegrityJob runs a potentially long rustic integrity check outside
// the HTTP request lifecycle. It is read-only, so an interrupted execution can
// always be retried safely after restart without a mutation checkpoint.
type BackupIntegrityJob struct {
	id               string
	serverID         string
	mode             string
	subsetPercent    int
	progress         int
	message          string
	executionTimeout time.Duration

	serverManager *server.Manager
	client        backupIntegrityClient
	openRepos     integrityRepositoryOpener
}

// NewBackupIntegrityJob validates and constructs a durable integrity check.
// Supported modes intentionally match Rustic's three operator-facing choices.
func NewBackupIntegrityJob(data map[string]interface{}, serverManager *server.Manager, client backupIntegrityClient, configuredTimeout ...time.Duration) (Job, error) {
	serverID, ok := data["server_id"].(string)
	if !ok || strings.TrimSpace(serverID) == "" {
		return nil, fmt.Errorf("server_id is required")
	}

	mode := ""
	if rawMode, exists := data["mode"]; exists {
		var ok bool
		mode, ok = rawMode.(string)
		if !ok {
			return nil, fmt.Errorf("mode must be a string")
		}
	}
	mode, subset, err := normalizeIntegrityMode(mode)
	if err != nil {
		return nil, err
	}

	executionTimeout := defaultBackupIntegrityTimeout
	if len(configuredTimeout) > 0 && configuredTimeout[0] > 0 {
		executionTimeout = configuredTimeout[0]
	}

	return &BackupIntegrityJob{
		id:               uuid.New().String(),
		serverID:         serverID,
		mode:             mode,
		subsetPercent:    subset,
		message:          "Backup integrity check queued",
		executionTimeout: executionTimeout,
		serverManager:    serverManager,
		client:           client,
		openRepos:        backup.OpenIntegrityRepositories,
	}, nil
}

func normalizeIntegrityMode(mode string) (string, int, error) {
	switch mode {
	case "", "index":
		return "index", 0, nil
	case "subset-5":
		return "subset-5", 5, nil
	case "full":
		return "full", 100, nil
	default:
		return "", 0, fmt.Errorf("unknown integrity check mode: %s", mode)
	}
}

func (j *BackupIntegrityJob) GetID() string      { return j.id }
func (j *BackupIntegrityJob) GetType() string    { return backupIntegrityJobType }
func (j *BackupIntegrityJob) GetProgress() int   { return j.progress }
func (j *BackupIntegrityJob) GetMessage() string { return j.message }

func (j *BackupIntegrityJob) GetServerID() string           { return j.serverID }
func (j *BackupIntegrityJob) GetWebSocketEventType() string { return "backup.status" }
func (j *BackupIntegrityJob) GetWebSocketEventData() map[string]interface{} {
	return map[string]interface{}{"operation": "integrity", "mode": j.mode}
}

func (j *BackupIntegrityJob) Validate() error {
	if strings.TrimSpace(j.serverID) == "" {
		return fmt.Errorf("server_id is required")
	}
	mode, subset, err := normalizeIntegrityMode(j.mode)
	if err != nil {
		return err
	}
	if mode != j.mode || subset != j.subsetPercent {
		return fmt.Errorf("integrity check mode configuration is inconsistent")
	}
	if j.executionTimeout <= 0 {
		return fmt.Errorf("integrity check timeout must be positive")
	}
	return nil
}

func (j *BackupIntegrityJob) Execute(parentCtx context.Context, reporter ProgressReporter) (result interface{}, err error) {
	ctx, cancel := context.WithTimeout(parentCtx, j.executionTimeout)
	defer cancel()
	defer func() {
		if ctx.Err() == context.DeadlineExceeded && parentCtx.Err() == nil {
			err = fmt.Errorf("backup integrity check timed out after %s: %w", j.executionTimeout, context.DeadlineExceeded)
		}
	}()

	if j.serverManager == nil {
		return nil, errors.New("server manager is unavailable")
	}
	if j.client == nil {
		return nil, errors.New("panel client is unavailable")
	}
	if j.openRepos == nil {
		return nil, errors.New("integrity repository opener is unavailable")
	}

	l := log.WithFields(log.Fields{
		"job_id":    j.id,
		"server_id": j.serverID,
		"mode":      j.mode,
	})
	reporter.ReportProgress(5, "Waiting for backup repository access...")
	lease, err := j.serverManager.AcquireBackupLeaseContext(ctx, j.serverID)
	if err != nil {
		return nil, errors.Wrap(err, "failed to acquire backup repository lease")
	}
	defer lease.Release()

	reporter.ReportProgress(10, "Loading backup repository configuration...")
	repositories, failures := j.openRepos(ctx, j.client, j.serverID, l)
	repositoryCount := len(repositories)
	defer func() { closeIntegrityRepositories(repositories, l) }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if len(repositories) == 0 && len(failures) == 0 {
		failures = append(failures, "server has no rustic repositories configured")
	}

	for index, repository := range repositories {
		progress := 20 + (index*60)/repositoryCount
		reporter.ReportProgress(progress, fmt.Sprintf("Checking %s backup repository...", repository.Backend))
		result, checkErr := repository.Repo.Check(ctx, backup.CheckOptions{ReadDataSubsetPercent: j.subsetPercent})
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if checkErr != nil {
			l.WithField("backend", repository.Backend).WithError(checkErr).Error("failed to run backup integrity check")
			failures = append(failures, fmt.Sprintf("failed to run rustic check for %s backup repository", repository.Backend))
			continue
		}
		if result == nil {
			l.WithField("backend", repository.Backend).Error("backup integrity check returned no result")
			failures = append(failures, fmt.Sprintf("rustic check returned no result for %s backup repository", repository.Backend))
			continue
		}
		if !result.OK {
			failure := strings.TrimSpace(result.Error)
			if failure == "" {
				failure = "rustic check reported repository corruption"
			}
			failures = append(failures, fmt.Sprintf("%s: %s", repository.Backend, failure))
		}
	}

	// Repository Close() removes temporary S3 credentials. Treat a cleanup
	// failure as unhealthy and include it in the same durable result rather than
	// silently leaking sensitive temporary files.
	for _, repository := range repositories {
		if err := repository.Repo.Close(); err != nil {
			l.WithField("backend", repository.Backend).WithError(err).Error("failed to close backup repository after integrity check")
			failures = append(failures, fmt.Sprintf("failed to close %s backup repository", repository.Backend))
		}
	}
	repositories = nil

	return j.reportResult(ctx, reporter, repositoryCount, failures)
}

func (j *BackupIntegrityJob) reportResult(ctx context.Context, reporter ProgressReporter, repositoryCount int, failures []string) (map[string]interface{}, error) {
	report := remote.BackupIntegrityStatusRequest{
		Status:    "ok",
		Mode:      j.mode,
		CheckedAt: time.Now().UTC().Format(time.RFC3339),
	}
	if len(failures) > 0 {
		report.Status = "error"
		report.Error = strings.Join(failures, "; ")
	}
	// Job callbacks reserve status and WebSockets reserve error. Keep the
	// integrity fields so both transports can deliver the repository outcome.
	integrityResult := map[string]interface{}{
		"status":               report.Status,
		"integrity_status":     report.Status,
		"mode":                 report.Mode,
		"checked_at":           report.CheckedAt,
		"error":                report.Error,
		"integrity_error":      report.Error,
		"repositories_checked": repositoryCount,
	}

	reporter.ReportProgress(90, "Reporting backup integrity result...")
	if err := j.client.ReportBackupIntegrityStatus(ctx, j.serverID, report); err != nil {
		return integrityResult, errors.Wrap(err, "failed to report backup integrity status to panel")
	}

	return integrityResult, nil
}

// RecoverOperation marks an interrupted check safe to retry. Integrity checks
// are read-only and never have an external mutation checkpoint.
func (j *BackupIntegrityJob) RecoverOperation(_ context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error) {
	if checkpoint != nil {
		return RecoveryDecision{
			Disposition: RecoveryFailed,
			Reason:      "read-only integrity job unexpectedly contains a mutation checkpoint",
		}, nil
	}
	return RecoveryDecision{
		Disposition: RecoveryRetrySafe,
		Reason:      "interrupted integrity check is read-only and safe to retry",
	}, nil
}

func closeIntegrityRepositories(repositories []backup.IntegrityRepository, l *log.Entry) {
	for _, repository := range repositories {
		if err := repository.Repo.Close(); err != nil {
			l.WithField("backend", repository.Backend).WithError(err).Error("failed to close backup repository")
		}
	}
}

var _ RecoverableJob = (*BackupIntegrityJob)(nil)
