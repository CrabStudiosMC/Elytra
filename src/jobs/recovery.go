package jobs

import (
	"context"
	"crypto/sha1" // #nosec G505 -- the Panel's existing backup checksum contract is SHA-1 of the snapshot ID.
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	serverfs "github.com/pyrohost/elytra/src/server/filesystem"
)

const operationCheckpointVersion = 1

// DurableOperationReporter is implemented by the manager-owned reporter. A job
// must persist PrepareOperation before invoking an externally visible mutation.
// CommitOperation persists the exact terminal result immediately after that
// mutation is known to have committed.
type DurableOperationReporter interface {
	ProgressReporter
	PrepareOperation(OperationCheckpoint) error
	CommitOperation(result map[string]interface{}) error
}

// RecoverableJob reconciles a running durable operation after restart.
// checkpoint is nil when the persisted StatusRunning plus immutable job data is
// itself sufficient preparation evidence. Restore jobs require a non-nil
// checkpoint containing the two pre-exchange directory identities.
type RecoverableJob interface {
	RecoverOperation(ctx context.Context, checkpoint *OperationCheckpoint) (RecoveryDecision, error)
}

type CrashRecoverableJob = RecoverableJob

// recoverableJob unwraps the manager's stable-ID adapter without requiring it
// to duplicate every optional job interface.
func recoverableJob(job Job) (RecoverableJob, bool) {
	if managed, ok := job.(*managedJob); ok {
		job = managed.delegate
	}
	recoverable, ok := job.(RecoverableJob)
	return recoverable, ok
}

type OperationPhase string

const (
	OperationPrepared  OperationPhase = "prepared"
	OperationCommitted OperationPhase = "committed"
)

type OperationKind string

const (
	OperationRusticCreate     OperationKind = "rustic_create"
	OperationRusticDelete     OperationKind = "rustic_delete"
	OperationRusticBulkDelete OperationKind = "rustic_bulk_delete"
	OperationRusticDeleteAll  OperationKind = "rustic_delete_all"
	OperationRusticRestore    OperationKind = "rustic_restore"
	OperationRusticPrune      OperationKind = "rustic_prune"
)

// OperationCheckpoint contains stable, non-secret evidence only. In
// particular, repository passwords and S3 credentials must never be copied
// into this structure because it is persisted in jobs.json.
type OperationCheckpoint struct {
	Version    int            `json:"version"`
	Kind       OperationKind  `json:"kind"`
	Phase      OperationPhase `json:"phase"`
	PreparedAt time.Time      `json:"prepared_at"`
	UpdatedAt  time.Time      `json:"updated_at"`

	Create     *RusticCreateEvidence     `json:"create,omitempty"`
	Delete     *RusticDeleteEvidence     `json:"delete,omitempty"`
	BulkDelete *RusticBulkDeleteEvidence `json:"bulk_delete,omitempty"`
	DeleteAll  *RusticDeleteAllEvidence  `json:"delete_all,omitempty"`
	Restore    *RusticRestoreEvidence    `json:"restore,omitempty"`
	Prune      *RusticPruneEvidence      `json:"prune,omitempty"`

	Result map[string]interface{} `json:"result,omitempty"`
}

type RusticCreateEvidence struct {
	ServerID   string `json:"server_id"`
	BackupUUID string `json:"backup_uuid"`
	Adapter    string `json:"adapter"`
	SourcePath string `json:"source_path"`
}

type RusticDeleteEvidence struct {
	ServerID   string `json:"server_id"`
	BackupUUID string `json:"backup_uuid"`
	SnapshotID string `json:"snapshot_id"`
	Adapter    string `json:"adapter"`
}

type RusticBulkDeleteEvidence struct {
	ServerID string                      `json:"server_id"`
	Groups   []RusticDeleteGroupEvidence `json:"groups"`
}

type RusticDeleteGroupEvidence struct {
	Adapter string                       `json:"adapter"`
	Backups []RusticDeleteBackupEvidence `json:"backups"`
}

type RusticDeleteBackupEvidence struct {
	BackupUUID string `json:"backup_uuid"`
	SnapshotID string `json:"snapshot_id,omitempty"`
}

// RusticRepositoryEvidence fingerprints only the non-secret repository
// identity (path/root, or endpoint/bucket/root). Recovery refetches live
// credentials and refuses to continue if this fingerprint changed.
type RusticRepositoryEvidence struct {
	Adapter           string `json:"adapter"`
	ConfigFingerprint string `json:"config_fingerprint"`
}

type RusticDeleteAllEvidence struct {
	ServerID     string                     `json:"server_id"`
	BackupCount  int                        `json:"backup_count"`
	Repositories []RusticRepositoryEvidence `json:"repositories"`
}

type RusticRestoreEvidence struct {
	ServerID          string                     `json:"server_id"`
	BackupUUID        string                     `json:"backup_uuid"`
	SnapshotID        string                     `json:"snapshot_id"`
	Adapter           string                     `json:"adapter"`
	LivePath          string                     `json:"live_path"`
	StagePath         string                     `json:"stage_path"`
	LiveIdentity      serverfs.DirectoryIdentity `json:"live_identity"`
	StageIdentity     serverfs.DirectoryIdentity `json:"stage_identity"`
	WasSuspended      bool                       `json:"was_suspended"`
	TruncateDirectory bool                       `json:"truncate_directory"`
}

type RusticPruneEvidence struct {
	ServerID string `json:"server_id"`
	Adapter  string `json:"adapter"`
}

// Validate rejects malformed or mixed operation evidence before it reaches the
// durable state file.
func (c OperationCheckpoint) Validate() error {
	if c.Version != operationCheckpointVersion {
		return fmt.Errorf("unsupported operation checkpoint version: %d", c.Version)
	}
	if c.Phase != OperationPrepared && c.Phase != OperationCommitted {
		return fmt.Errorf("invalid operation checkpoint phase: %s", c.Phase)
	}
	if c.PreparedAt.IsZero() || c.UpdatedAt.IsZero() || c.UpdatedAt.Before(c.PreparedAt) {
		return fmt.Errorf("operation checkpoint timestamps are invalid")
	}
	if c.Phase == OperationPrepared && c.Result != nil {
		return fmt.Errorf("prepared operation checkpoint cannot contain a result")
	}
	if c.Phase == OperationCommitted && c.Result == nil {
		return fmt.Errorf("committed operation checkpoint requires a result")
	}

	payloads := 0
	for _, present := range []bool{c.Create != nil, c.Delete != nil, c.BulkDelete != nil, c.DeleteAll != nil, c.Restore != nil, c.Prune != nil} {
		if present {
			payloads++
		}
	}
	if payloads != 1 {
		return fmt.Errorf("operation checkpoint requires exactly one evidence payload")
	}

	switch c.Kind {
	case OperationRusticCreate:
		if c.Create == nil {
			return fmt.Errorf("rustic create checkpoint is missing create evidence")
		}
		return c.Create.validate()
	case OperationRusticDelete:
		if c.Delete == nil {
			return fmt.Errorf("rustic delete checkpoint is missing delete evidence")
		}
		return c.Delete.validate()
	case OperationRusticBulkDelete:
		if c.BulkDelete == nil {
			return fmt.Errorf("rustic bulk delete checkpoint is missing bulk evidence")
		}
		return c.BulkDelete.validate()
	case OperationRusticDeleteAll:
		if c.DeleteAll == nil {
			return fmt.Errorf("rustic delete-all checkpoint is missing delete-all evidence")
		}
		return c.DeleteAll.validate()
	case OperationRusticRestore:
		if c.Restore == nil {
			return fmt.Errorf("rustic restore checkpoint is missing restore evidence")
		}
		return c.Restore.validate()
	case OperationRusticPrune:
		if c.Prune == nil {
			return fmt.Errorf("rustic prune checkpoint is missing prune evidence")
		}
		return c.Prune.validate()
	default:
		return fmt.Errorf("unsupported durable operation kind: %s", c.Kind)
	}
}

// WithCommittedResult returns a copy that can be persisted before Execute
// returns to finishExecution.
func (c OperationCheckpoint) WithCommittedResult(result map[string]interface{}, committedAt time.Time) (OperationCheckpoint, error) {
	if err := c.Validate(); err != nil {
		return OperationCheckpoint{}, err
	}
	if c.Phase != OperationPrepared {
		return OperationCheckpoint{}, fmt.Errorf("operation checkpoint is already %s", c.Phase)
	}
	if result == nil {
		return OperationCheckpoint{}, fmt.Errorf("committed operation result is required")
	}
	if committedAt.Before(c.PreparedAt) {
		return OperationCheckpoint{}, fmt.Errorf("operation commit predates preparation")
	}
	cloned, err := cloneRecoveryMap(result)
	if err != nil {
		return OperationCheckpoint{}, fmt.Errorf("clone committed operation result: %w", err)
	}
	c.Phase = OperationCommitted
	c.UpdatedAt = committedAt
	c.Result = cloned
	return c, c.Validate()
}

func (e RusticCreateEvidence) validate() error {
	if e.ServerID == "" || e.BackupUUID == "" || !validRusticAdapter(e.Adapter) {
		return fmt.Errorf("rustic create identity is incomplete")
	}
	if !filepath.IsAbs(e.SourcePath) {
		return fmt.Errorf("rustic create source path must be absolute")
	}
	return nil
}

func (e RusticDeleteEvidence) validate() error {
	if e.ServerID == "" || e.BackupUUID == "" || !validRusticAdapter(e.Adapter) || !validRecoverySnapshotID(e.SnapshotID) {
		return fmt.Errorf("rustic delete identity is incomplete or invalid")
	}
	return nil
}

func (e RusticBulkDeleteEvidence) validate() error {
	if e.ServerID == "" || len(e.Groups) == 0 {
		return fmt.Errorf("rustic bulk delete evidence is empty")
	}
	seenBackups := make(map[string]struct{})
	for _, group := range e.Groups {
		if !validRusticAdapter(group.Adapter) || len(group.Backups) == 0 {
			return fmt.Errorf("rustic bulk delete group is invalid")
		}
		for _, item := range group.Backups {
			if item.BackupUUID == "" || (item.SnapshotID != "" && !validRecoverySnapshotID(item.SnapshotID)) {
				return fmt.Errorf("rustic bulk delete backup identity is invalid")
			}
			if _, exists := seenBackups[item.BackupUUID]; exists {
				return fmt.Errorf("duplicate backup UUID in bulk delete evidence: %s", item.BackupUUID)
			}
			seenBackups[item.BackupUUID] = struct{}{}
		}
	}
	return nil
}

func (e RusticDeleteAllEvidence) validate() error {
	if e.ServerID == "" || e.BackupCount < 0 {
		return fmt.Errorf("rustic delete-all identity is invalid")
	}
	seenAdapters := make(map[string]struct{})
	for _, repository := range e.Repositories {
		if !validRusticAdapter(repository.Adapter) || len(repository.ConfigFingerprint) != 64 {
			return fmt.Errorf("rustic delete-all repository evidence is invalid")
		}
		if _, err := hex.DecodeString(repository.ConfigFingerprint); err != nil {
			return fmt.Errorf("rustic delete-all repository fingerprint is invalid")
		}
		if _, exists := seenAdapters[repository.Adapter]; exists {
			return fmt.Errorf("duplicate repository adapter in delete-all evidence: %s", repository.Adapter)
		}
		seenAdapters[repository.Adapter] = struct{}{}
	}
	return nil
}

func (e RusticRestoreEvidence) validate() error {
	if e.ServerID == "" || e.BackupUUID == "" || !validRusticAdapter(e.Adapter) || !validRecoverySnapshotID(e.SnapshotID) {
		return fmt.Errorf("rustic restore identity is incomplete or invalid")
	}
	live := filepath.Clean(e.LivePath)
	stage := filepath.Clean(e.StagePath)
	if !filepath.IsAbs(live) || !filepath.IsAbs(stage) || live == stage || filepath.Dir(live) != filepath.Dir(stage) {
		return fmt.Errorf("rustic restore paths must be distinct absolute siblings")
	}
	if !strings.HasPrefix(filepath.Base(stage), "."+filepath.Base(live)+".restore-") {
		return fmt.Errorf("rustic restore stage path does not match the live root")
	}
	_, err := serverfs.ClassifyRestoreExchange(e.LiveIdentity, e.StageIdentity, nil, nil)
	return err
}

func (e RusticPruneEvidence) validate() error {
	if e.ServerID == "" || !validRusticAdapter(e.Adapter) {
		return fmt.Errorf("rustic prune identity is incomplete or invalid")
	}
	return nil
}

func validRusticAdapter(adapter string) bool {
	return adapter == "rustic_local" || adapter == "rustic_s3"
}

func validRecoverySnapshotID(id string) bool {
	if validRusticSnapshotHash(id) {
		return true
	}
	if len(id) != 36 {
		return false
	}
	parsed, err := uuid.Parse(id)
	return err == nil && parsed.String() == id
}

func validRusticSnapshotHash(id string) bool {
	if len(id) != 8 && len(id) != 64 {
		return false
	}
	for _, character := range id {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

type RecoveryDisposition string

const (
	RecoveryCompleted  RecoveryDisposition = "completed"
	RecoveryRetrySafe  RecoveryDisposition = "retry_safe"
	RecoveryVerify     RecoveryDisposition = "verify"
	RecoveryFailed     RecoveryDisposition = "failed"
	RecoveryUnresolved RecoveryDisposition = "unresolved"
)

type RecoveryDecision struct {
	Disposition RecoveryDisposition    `json:"disposition"`
	Reason      string                 `json:"reason,omitempty"`
	Result      map[string]interface{} `json:"result,omitempty"`
}

func (d RecoveryDecision) Validate() error {
	switch d.Disposition {
	case RecoveryCompleted:
		if d.Result == nil {
			return fmt.Errorf("completed recovery requires a result")
		}
	case RecoveryRetrySafe, RecoveryVerify, RecoveryFailed, RecoveryUnresolved:
		if d.Result != nil {
			return fmt.Errorf("non-completed recovery cannot contain a terminal result")
		}
		if d.Reason == "" {
			return fmt.Errorf("non-completed recovery requires a reason")
		}
	default:
		return fmt.Errorf("invalid recovery disposition: %s", d.Disposition)
	}
	return nil
}

// ReconcileCommittedOperation requires no external lookup: the exact result was
// fsynced after the mutation and before the daemon stopped.
func ReconcileCommittedOperation(checkpoint OperationCheckpoint) (RecoveryDecision, bool, error) {
	if err := checkpoint.Validate(); err != nil {
		return RecoveryDecision{}, false, err
	}
	if checkpoint.Phase != OperationCommitted {
		return RecoveryDecision{}, false, nil
	}
	result, err := cloneRecoveryMap(checkpoint.Result)
	if err != nil {
		return RecoveryDecision{}, false, err
	}
	return RecoveryDecision{Disposition: RecoveryCompleted, Result: result}, true, nil
}

// RusticSnapshotObservation is a clean repository observation. Callers must not
// invoke reconciliation after an authentication, transport, parse, or integrity
// error; those errors leave the job unresolved and retry reconciliation later.
type RusticSnapshotObservation struct {
	ID         string
	ServerID   string
	BackupUUID string
	Type       string
	Paths      []string
	Size       int64
}

func rusticCreateStableIdentityMatches(evidence RusticCreateEvidence, snapshot RusticSnapshotObservation) bool {
	return snapshot.ServerID == evidence.ServerID && snapshot.BackupUUID == evidence.BackupUUID && snapshot.Type == "server_backup" &&
		len(snapshot.Paths) == 1 && filepath.Clean(snapshot.Paths[0]) == filepath.Clean(evidence.SourcePath)
}

func rusticCreateSnapshotMatches(evidence RusticCreateEvidence, snapshot RusticSnapshotObservation) bool {
	return rusticCreateStableIdentityMatches(evidence, snapshot) && validRusticSnapshotHash(snapshot.ID)
}

func ReconcileRusticCreate(evidence RusticCreateEvidence, snapshots []RusticSnapshotObservation) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	matches := make([]RusticSnapshotObservation, 0, 1)
	malformedMatches := 0
	for _, snapshot := range snapshots {
		if rusticCreateSnapshotMatches(evidence, snapshot) {
			matches = append(matches, snapshot)
		} else if rusticCreateStableIdentityMatches(evidence, snapshot) {
			malformedMatches++
		}
	}

	switch len(matches) {
	case 0:
		if malformedMatches > 0 {
			return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "matching repository observations contain an invalid Rustic snapshot identity"}, nil
		}
		// Callers reach reconciliation only after a complete authenticated
		// repository listing. Rustic/S3 provides read-after-write consistency for
		// new objects, so a clean no-match is proof that the stable create
		// identity did not commit. Execute performs the same exact-tag preflight
		// before retrying, which also prevents a duplicate if a snapshot becomes
		// visible between this observation and the replay.
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "no matching snapshot exists in the authenticated repository observation"}, nil
	case 1:
		snapshot := matches[0]
		size := snapshot.Size
		if size < 1 {
			size = 1024
		}
		checksum := sha1.Sum([]byte(snapshot.ID)) // #nosec G401 -- compatibility checksum, not a security primitive.
		return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
			"checksum": hex.EncodeToString(checksum[:]), "snapshot_id": snapshot.ID, "adapter": evidence.Adapter,
			"successful": true, "size": size,
		}}, nil
	default:
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "multiple snapshots match the stable backup identity"}, nil
	}
}

func ReconcileRusticDelete(evidence RusticDeleteEvidence, snapshotPresent bool) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	if snapshotPresent {
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "the target snapshot is still present"}, nil
	}
	return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
		"deleted": true, "type": evidence.Adapter, "successful": true, "already_deleted": true,
	}}, nil
}

// ReconcileRusticBulkDelete accepts presence sets only from successful,
// complete repository queries, keyed by adapter and the original persisted
// identifier. Any remaining target makes replay safe: repository-level bulk
// deletion resolves the batch from one fresh authenticated listing, skips only
// clean absences, and sends only present canonical IDs to Rustic. This lets a
// partially committed batch converge without treating authentication,
// transport, parse, corruption, or identifier ambiguity errors as absence.
func ReconcileRusticBulkDelete(evidence RusticBulkDeleteEvidence, present map[string]map[string]bool) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	presentCount := 0
	results := make([]map[string]interface{}, 0)
	for _, group := range evidence.Groups {
		needsObservation := false
		for _, item := range group.Backups {
			if item.SnapshotID != "" {
				needsObservation = true
				break
			}
		}
		observed, available := present[group.Adapter]
		if needsObservation && !available {
			return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "repository presence observation is missing for " + group.Adapter}, nil
		}
		for _, item := range group.Backups {
			if item.SnapshotID != "" {
				isPresent, observationExists := observed[item.SnapshotID]
				if !observationExists {
					return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "snapshot presence observation is missing for " + group.Adapter}, nil
				}
				if isPresent {
					presentCount++
				}
			}
			results = append(results, map[string]interface{}{"backup_uuid": item.BackupUUID, "successful": true})
		}
	}
	if presentCount > 0 {
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "one or more target snapshots remain; replay will forget only present targets"}, nil
	}
	return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
		"operation": "bulk_delete", "successful": true, "successful_count": len(results), "failed_count": 0, "backups": results,
	}}, nil
}

type RepositoryRecoveryObservation struct {
	Adapter           string
	ConfigFingerprint string
	Exists            bool
	Empty             bool
}

// ReconcileRusticDeleteAll never accepts a repository observation made with a
// changed path/bucket/root. Credentials are fetched at recovery time and remain
// outside durable job state.
func ReconcileRusticDeleteAll(evidence RusticDeleteAllEvidence, observations map[string]RepositoryRecoveryObservation) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	needsRetry := false
	for _, repository := range evidence.Repositories {
		observation, exists := observations[repository.Adapter]
		if !exists {
			return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "repository observation is missing for " + repository.Adapter}, nil
		}
		if observation.Adapter != repository.Adapter || !strings.EqualFold(observation.ConfigFingerprint, repository.ConfigFingerprint) {
			return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "repository identity changed for " + repository.Adapter}, nil
		}
		if observation.Exists && !observation.Empty {
			needsRetry = true
		}
	}
	if needsRetry {
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "one or more repositories still contain snapshots"}, nil
	}
	return RecoveryDecision{Disposition: RecoveryCompleted, Result: map[string]interface{}{
		"deleted": true, "backup_count": evidence.BackupCount, "repository_count": len(evidence.Repositories),
		"destroyed_repos": len(evidence.Repositories), "successful": true,
	}}, nil
}

// ReconcileRusticRestore classifies only the atomic exchange. A committed
// exchange must still pass filesystem construction, quota recalculation, and
// rollback-on-failure before the manager may persist a completed result.
func ReconcileRusticRestore(evidence RusticRestoreEvidence, actualLive *serverfs.DirectoryIdentity, actualStage *serverfs.DirectoryIdentity) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	state, err := serverfs.ClassifyRestoreExchange(evidence.LiveIdentity, evidence.StageIdentity, actualLive, actualStage)
	if err != nil {
		return RecoveryDecision{}, err
	}
	switch state {
	case serverfs.RestoreExchangeCommitted:
		return RecoveryDecision{Disposition: RecoveryVerify, Reason: "the restored tree is live and requires post-commit verification"}, nil
	case serverfs.RestoreExchangeNotCommitted:
		return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "the atomic exchange did not occur"}, nil
	default:
		return RecoveryDecision{Disposition: RecoveryUnresolved, Reason: "directory identities do not prove either side of the atomic exchange"}, nil
	}
}

// ReconcileRusticPrune is always replay-safe: prune retains every referenced
// snapshot and only reclaims data that is unreachable at the time of each run.
func ReconcileRusticPrune(evidence RusticPruneEvidence) (RecoveryDecision, error) {
	if err := evidence.validate(); err != nil {
		return RecoveryDecision{}, err
	}
	return RecoveryDecision{Disposition: RecoveryRetrySafe, Reason: "repository prune is idempotent and may be replayed"}, nil
}

func cloneRecoveryMap(value map[string]interface{}) (map[string]interface{}, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var cloned map[string]interface{}
	if err := json.Unmarshal(encoded, &cloned); err != nil {
		return nil, err
	}
	return cloned, nil
}
