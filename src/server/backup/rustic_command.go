package backup

import (
	"fmt"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/rustic"
)

const (
	defaultPruneTimeout        = 6 * time.Hour
	defaultPruneCleanupTimeout = time.Hour
	s3PrunePreflightTimeout    = 30 * time.Second
)

// pruneTimeout returns the node-local maintenance ceiling. Tests and legacy
// configurations may construct Configuration directly instead of applying
// struct defaults, so zero retains the production default rather than causing
// an immediate cancellation.
func pruneTimeout() time.Duration {
	seconds := config.Get().System.Backups.Rustic.PruneTimeout
	if seconds <= 0 {
		return defaultPruneTimeout
	}

	return time.Duration(seconds) * time.Second
}

// pruneCleanupTimeout gives native S3 reclamation a fresh, bounded budget
// after Rustic finishes. It is intentionally separate from pruneTimeout:
// otherwise a successful long-running Rustic pass can leave only milliseconds
// for version/delete-marker cleanup and turn success into a replay loop.
func pruneCleanupTimeout() time.Duration {
	seconds := config.Get().System.Backups.Rustic.PruneCleanupTimeout
	if seconds <= 0 {
		return defaultPruneCleanupTimeout
	}

	return time.Duration(seconds) * time.Second
}

// CheckOptions controls the depth of an integrity check.
// ReadDataSubsetPercent: 0 = index-only (fast), 5 = read 5% of packs, 100 = read everything.
type CheckOptions struct {
	ReadDataSubsetPercent int
}

// CheckResult is the outcome of a Check run.
type CheckResult struct {
	OK        bool
	Mode      string // "index" | "subset-5" | "full" etc.
	Error     string // sanitised error description when OK is false
	CheckedAt time.Time
}

// buildCheckArgs returns the rustic argv and a short mode label for the given options.
func buildCheckArgs(opts CheckOptions) ([]string, string) {
	args := []string{"check"}
	pct := opts.ReadDataSubsetPercent
	switch {
	case pct <= 0:
		return args, "index"
	case pct >= 100:
		args = append(args, "--read-data")
		return args, "full"
	default:
		// rustic v0.10+ requires --read-data when narrowing with --read-data-subset.
		args = append(args, "--read-data", "--read-data-subset", fmt.Sprintf("%d%%", pct))
		return args, fmt.Sprintf("subset-%d", pct)
	}
}

// runCheckCommand executes a rustic check command and returns a CheckResult.
// Failure modes are surfaced via CheckResult.OK=false rather than a Go error so
// the caller can persist the result regardless of outcome.
func runCheckCommand(cmd *exec.Cmd, mode string, logger *log.Entry) *CheckResult {
	started := time.Now()
	output, err := runRusticWithBoundedDiagnostics(cmd)
	if err == nil {
		return &CheckResult{OK: true, Mode: mode, CheckedAt: started}
	}
	msg := summarizeCheckFailure(output, err)
	logger.WithFields(log.Fields{"mode": mode, "summary": msg}).Error("rustic check failed")
	return &CheckResult{OK: false, Mode: mode, Error: msg, CheckedAt: started}
}

// formatTags converts tag map to rustic tag slice
func formatTags(tags map[string]string) []string {
	result := make([]string, 0, len(tags))
	for k, v := range tags {
		if v == "" {
			result = append(result, k)
		} else {
			result = append(result, fmt.Sprintf("%s:%s", k, v))
		}
	}
	sort.Strings(result)
	return result
}

// buildBackupArgs keeps the documented rustic backup option ordering shared by
// every repository implementation. --custom-ignorefile is a backup option and
// therefore must be placed before the positional source path.
func buildBackupArgs(sourcePath string, tags map[string]string, ignoreFile string) []string {
	args := []string{"backup"}
	for _, tag := range formatTags(tags) {
		args = append(args, "--tag", tag)
	}
	if ignoreFile != "" {
		args = append(args, "--custom-ignorefile", ignoreFile)
	}
	return append(args, sourcePath)
}

// appendSnapshotTagFilter adds one comma-separated tag group. rustic treats
// repeated --filter-tags flags as alternatives (OR), while tags within one
// comma-separated group must all match (AND). Backup reconciliation relies on
// the latter: a matching server_uuid or type must never make a snapshot with a
// different backup_uuid look like the requested Panel backup.
func appendSnapshotTagFilter(args []string, filter map[string]string) []string {
	tags := formatTags(filter)
	if len(tags) == 0 {
		return args
	}
	return append(args, "--filter-tags", strings.Join(tags, ","))
}

// getRusticBinary returns the path to the rustic binary
func getRusticBinary() (string, error) {
	cfg := config.Get().System.Backups.Rustic
	return rustic.ResolveBinaryPath(cfg.BinaryPath)
}

// getCacheDir returns the cache directory for rustic
func getCacheDir() string {
	cfg := config.Get().System.Backups.Rustic
	if cfg.Local.RepositoryPath != "" {
		repoBasePath := filepath.Dir(cfg.Local.RepositoryPath)
		return filepath.Join(repoBasePath, "rustic-cache")
	}
	// Always use a dedicated rustic-cache directory for S3 backups
	return "/var/lib/elytra/rustic-cache"
}

// rusticDumpTarget validates repository metadata before it is included in a
// rustic snapshot:path argument. exec.Cmd does not invoke a shell, but strict
// validation prevents malformed or cross-snapshot metadata from changing what
// the user downloads.
func rusticDumpTarget(snapshotID, sourcePath string) (string, error) {
	if !snapshotIDRegex.MatchString(snapshotID) {
		return "", errors.New("a valid rustic snapshot ID is required for download")
	}
	if sourcePath == "" || strings.IndexByte(sourcePath, 0) >= 0 {
		return "", errors.New("snapshot source path is invalid")
	}
	if !filepath.IsAbs(sourcePath) {
		return "", errors.New("snapshot source path must be absolute")
	}
	for _, component := range strings.Split(filepath.ToSlash(sourcePath), "/") {
		if component == ".." {
			return "", errors.New("snapshot source path contains parent traversal")
		}
	}

	return fmt.Sprintf("%s:%s", snapshotID, filepath.Clean(sourcePath)), nil
}

func rusticDumpArgs(target string) []string {
	return []string{"--no-progress", "dump", "--archive", "targz", target}
}

// A failed reader can leave Rustic blocked on stdout. Stop the producer
// before waiting so we always reap the process and release its pipes.
func waitForRusticStream(cmd *exec.Cmd, readErr error) error {
	if readErr != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	return cmd.Wait()
}
