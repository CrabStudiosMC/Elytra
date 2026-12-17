package backup

import (
	"bufio"
	"context"
	"math"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/google/uuid"
)

const (
	SnapshotIDPattern      = `^[a-f0-9]{8}([a-f0-9]{56})?$`
	SnapshotSavedPattern   = `snapshot\s+([a-f0-9]{8,64})\s+successfully\s+saved`
	rusticSummaryLineLimit = 1024 * 1024
)

// ErrSnapshotNotFound is returned only when the repository was reached
// successfully and the requested snapshot does not exist. Callers must not
// infer this state from a rustic process exit code: authentication, network,
// and repository-corruption failures use the same generic non-zero statuses.
var ErrSnapshotNotFound = errors.New("snapshot not found")

// ErrSnapshotIdentifierAmbiguous means a short hash or historical backup UUID
// identifies more than one snapshot. Destructive and restore operations must
// fail closed rather than choosing one repository object arbitrarily.
var ErrSnapshotIdentifierAmbiguous = errors.New("snapshot identifier is ambiguous")

// ErrInvalidSnapshotIdentifier means the caller supplied neither a full
// Rustic hash, an eight-character hash prefix, nor a canonical backup UUID.
var ErrInvalidSnapshotIdentifier = errors.New("invalid snapshot identifier")

var (
	snapshotIDRegex            = regexp.MustCompile(SnapshotIDPattern)
	snapshotSavedRegex         = regexp.MustCompile(SnapshotSavedPattern)
	rusticSnapshotSummaryRegex = regexp.MustCompile(`^total: ([0-9]+) dirs, ([0-9]+) files, ([0-9]+) bytes$`)
)

// Snapshot represents a backup snapshot
type Snapshot struct {
	ID                   string            `json:"id"`
	BackupUUID           string            `json:"backup_uuid"`
	Size                 int64             `json:"size"`
	CreatedAt            time.Time         `json:"created_at"`
	Tags                 map[string]string `json:"tags"`
	Paths                []string          `json:"paths"`
	RestoreBytes         int64             `json:"-"`
	RestoreEntries       int64             `json:"-"`
	RestoreMetadataKnown bool              `json:"-"`
}

// rusticRestoreMetadataReader is implemented by Rustic repositories that can
// calculate logical restore requirements for historical snapshots whose JSON
// summary is absent or incomplete. Keeping this separate from Repository lets
// test and alternate implementations fail closed without inventing metadata.
type rusticRestoreMetadataReader interface {
	snapshotRestoreMetadata(context.Context, string, string) (int64, int64, error)
}

// SnapshotSummaryInfo is deliberately presence-aware. Historical Rustic
// versions and partially written metadata can omit individual summary fields;
// a missing total must never be confused with a real zero-byte snapshot.
type SnapshotSummaryInfo struct {
	DataAdded           *int64 `json:"data_added"`
	DataAddedPacked     *int64 `json:"data_added_packed"`
	TotalBytesProcessed *int64 `json:"total_bytes_processed"`
	TotalFilesProcessed *int64 `json:"total_files_processed"`
	TotalDirsProcessed  *int64 `json:"total_dirs_processed"`
}

// SnapshotInfo represents detailed snapshot metadata from rustic JSON output
type SnapshotInfo struct {
	ID             string               `json:"id"`
	Time           time.Time            `json:"time"`
	ProgramVersion string               `json:"program_version"`
	Tree           string               `json:"tree"`
	Paths          []string             `json:"paths"`
	Hostname       string               `json:"hostname"`
	Username       string               `json:"username"`
	UID            int                  `json:"uid"`
	GID            int                  `json:"gid"`
	Tags           []string             `json:"tags,omitempty"`
	Summary        *SnapshotSummaryInfo `json:"summary,omitempty"`
}

// isValidSnapshotID validates snapshot ID format
func isValidSnapshotID(id string) bool {
	// Historical Panel rows can hold the backup UUID in snapshot_id. Only its
	// lowercase hyphenated canonical form is accepted so alternate UUID parser
	// representations cannot cross the repository lookup boundary.
	if len(id) == 36 {
		parsed, err := uuid.Parse(id)
		return err == nil && parsed.String() == id
	}
	// Standard Rustic snapshot identifiers are either a full hash or its
	// conventional eight-character prefix.
	return snapshotIDRegex.MatchString(id)
}

// extractSnapshotID extracts snapshot ID from rustic output
func extractSnapshotID(output string) string {
	matches := snapshotSavedRegex.FindStringSubmatch(output)
	if len(matches) >= 2 {
		return matches[1]
	}
	return ""
}

// parseTags converts rustic tag slice to map
func parseTags(tags []string) map[string]string {
	result := make(map[string]string)
	for _, tag := range tags {
		key, value, _ := strings.Cut(tag, ":")
		result[key] = value
	}
	return result
}

// snapshotFromInfo applies one metadata interpretation for local and S3
// repositories. Only a complete, non-negative set of logical restore totals is
// accepted. Incomplete historical summaries are resolved lazily via `rustic
// ls --summary --recursive` immediately before a download is staged.
func snapshotFromInfo(info SnapshotInfo) *Snapshot {
	size := int64(1024)
	if info.Summary != nil && info.Summary.DataAdded != nil && *info.Summary.DataAdded > 0 {
		size = *info.Summary.DataAdded
	}
	restoreBytes, restoreEntries, restoreMetadataKnown := snapshotRestoreMetadataFromSummary(info.Summary)
	tags := parseTags(info.Tags)

	return &Snapshot{
		ID:                   info.ID,
		BackupUUID:           tags["backup_uuid"],
		Size:                 size,
		CreatedAt:            info.Time,
		Tags:                 tags,
		Paths:                info.Paths,
		RestoreBytes:         restoreBytes,
		RestoreEntries:       restoreEntries,
		RestoreMetadataKnown: restoreMetadataKnown,
	}
}

func snapshotRestoreMetadataFromSummary(summary *SnapshotSummaryInfo) (int64, int64, bool) {
	if summary == nil || summary.TotalBytesProcessed == nil || summary.TotalFilesProcessed == nil || summary.TotalDirsProcessed == nil {
		return 0, 0, false
	}
	bytes := *summary.TotalBytesProcessed
	files := *summary.TotalFilesProcessed
	dirs := *summary.TotalDirsProcessed
	if bytes < 0 || files < 0 || dirs < 0 || files > math.MaxInt64-dirs {
		return 0, 0, false
	}
	return bytes, files + dirs, true
}

func rusticSnapshotSummaryArgs(target string) []string {
	return []string{"--no-progress", "ls", "--summary", "--recursive", target}
}

// runRusticSnapshotSummary consumes Rustic's listing as a stream and retains
// only its final summary line. `rustic ls` emits one path per entry, so using
// Output or CombinedOutput here would let a large repository exhaust daemon
// memory. A per-line cap also prevents an adversarial historical filename from
// forcing unbounded allocation.
func runRusticSnapshotSummary(ctx context.Context, cmd *exec.Cmd) (int64, int64, error) {
	if ctx == nil {
		return 0, 0, errors.New("snapshot metadata context is required")
	}
	if cmd == nil {
		return 0, 0, errors.New("rustic snapshot metadata command is required")
	}

	var stderr boundedStderr
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return 0, 0, errors.Wrap(err, "failed to open Rustic snapshot metadata stream")
	}
	if err := cmd.Start(); err != nil {
		return 0, 0, errors.Wrap(err, "failed to start Rustic snapshot metadata scan")
	}

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 64*1024), rusticSummaryLineLimit)
	lastLine := ""
	for scanner.Scan() {
		lastLine = scanner.Text()
	}
	scanErr := scanner.Err()
	waitErr := waitForRusticStream(cmd, scanErr)

	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if scanErr != nil {
		return 0, 0, errors.Wrap(scanErr, "Rustic snapshot metadata output exceeded the safe line limit")
	}
	if waitErr != nil {
		return 0, 0, errors.Wrap(waitErr, summarizeRusticFailure("snapshot metadata scan", string(stderr.data), waitErr))
	}

	return parseRusticSnapshotSummary(lastLine)
}

func parseRusticSnapshotSummary(lastLine string) (int64, int64, error) {
	matches := rusticSnapshotSummaryRegex.FindStringSubmatch(lastLine)
	if len(matches) != 4 {
		return 0, 0, errors.New("Rustic snapshot metadata scan did not return a valid final summary")
	}
	dirs, err := parseRusticSummaryCount(matches[1], "directory")
	if err != nil {
		return 0, 0, err
	}
	files, err := parseRusticSummaryCount(matches[2], "file")
	if err != nil {
		return 0, 0, err
	}
	bytes, err := parseRusticSummaryCount(matches[3], "byte")
	if err != nil {
		return 0, 0, err
	}
	if files > math.MaxInt64-dirs {
		return 0, 0, errors.New("Rustic snapshot entry total exceeds safe host-space accounting")
	}
	return bytes, files + dirs, nil
}

func parseRusticSummaryCount(value, field string) (int64, error) {
	parsed, err := strconv.ParseUint(value, 10, 64)
	if err != nil || parsed > math.MaxInt64 {
		return 0, errors.Errorf("Rustic snapshot %s total exceeds safe host-space accounting", field)
	}
	return int64(parsed), nil
}
