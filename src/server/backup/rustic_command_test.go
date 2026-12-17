package backup

import (
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/apex/log"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func TestRusticTagArguments(t *testing.T) {
	tags := map[string]string{"type": "server_backup", "server_uuid": "server-1", "backup_uuid": "backup-2"}
	const path, ignore = "/srv/servers/server-1", "/tmp/elytra-ignore"
	require.Equal(t, []string{
		"backup", "--tag", "backup_uuid:backup-2", "--tag", "server_uuid:server-1",
		"--tag", "type:server_backup", "--custom-ignorefile", ignore, path,
	}, buildBackupArgs(path, tags, ignore))
	require.Equal(t, []string{"backup", "--tag", "server_uuid:server-1", path},
		buildBackupArgs(path, map[string]string{"server_uuid": "server-1"}, ""))

	// One filter group requires all three tags to match.
	base := []string{"snapshots", "--json"}
	require.Equal(t, []string{"snapshots", "--json", "--filter-tags",
		"backup_uuid:backup-2,server_uuid:server-1,type:server_backup"}, appendSnapshotTagFilter(base, tags))
	require.Equal(t, base, appendSnapshotTagFilter(base, nil))
}

func TestPruneTimeouts(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		prune, cleanup         int
		wantPrune, wantCleanup time.Duration
	}{
		{"defaults", 0, 0, 6 * time.Hour, time.Hour},
		{"negative", -1, -1, 6 * time.Hour, time.Hour},
		{"independent seconds", 90, 17, 90 * time.Second, 17 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := repositoryTestConfig(t)
			cfg.System.Backups.Rustic.PruneTimeout = tc.prune
			cfg.System.Backups.Rustic.PruneCleanupTimeout = tc.cleanup
			config.Set(cfg)
			require.Equal(t, tc.wantPrune, pruneTimeout())
			require.Equal(t, tc.wantCleanup, pruneCleanupTimeout())
		})
	}
}

func TestRusticFailureSummaries(t *testing.T) {
	exit := errors.New("exit status 1")
	for output, want := range map[string]string{
		"Fatal: MAC check failed":                          "decryption failed (wrong password or rustic version drift)",
		"S3 request failed: AccessDenied status code: 403": "repository authentication or authorization failed",
		"request dispatch failure: connection refused":     "repository transport failed or timed out",
		"pack abcdef01 not found":                          "missing pack file referenced by index",
		"tree abcdef01 not found":                          "missing tree referenced by snapshot or index",
		"Fatal: LoadIndex returned errors: invalid data":   "repository index is corrupt or unreadable",
		"pack abcdef01 verification failed":                "repository data pack failed integrity verification",
		"No repository config file found":                  "repository does not exist or is unreachable",
		"deliberately-sensitive-provider-detail":           "rustic check exit error: exit status 1",
	} {
		require.Equal(t, want, summarizeCheckFailure(output, exit), output)
	}
	require.Equal(t, "rustic restore exit error: exit status 7",
		summarizeRusticFailure("restore", "https://access:secret@example.invalid/private", errors.New("exit status 7")))
}

func TestBoundedDiagnosticCaptureRetainsPrefixAndTail(t *testing.T) {
	var capture boundedDiagnosticCapture
	const prefix, tail = "operation=check\n", "AccessDenied: terminal diagnostic\n"
	_, err := capture.Write([]byte(prefix + strings.Repeat("x", rusticDiagnosticOutputLimit*2) + tail))
	require.NoError(t, err)
	require.LessOrEqual(t, capture.Len(), rusticDiagnosticOutputLimit)
	require.True(t, capture.truncated)
	contents := capture.String()
	require.True(t, strings.HasPrefix(contents, prefix))
	require.True(t, strings.HasSuffix(contents, tail))
}

func TestRusticDiagnosticsBoundAndSanitiseCommandOutput(t *testing.T) {
	noisyCommand := func(failure string) *exec.Cmd {
		script := fmt.Sprintf("head -c %d /dev/zero; echo \"$1\" >&2; exit 1", rusticDiagnosticOutputLimit*4)
		return exec.CommandContext(t.Context(), "/bin/sh", "-c", script, "sh", failure)
	}
	output, err := runRusticWithBoundedDiagnostics(noisyCommand("AccessDenied secret-token-value"))
	require.Error(t, err)
	require.LessOrEqual(t, len(output), rusticDiagnosticOutputLimit)
	require.Contains(t, output, "AccessDenied")
	require.Equal(t, "repository authentication or authorization failed", summarizeRusticFailure("check", output, err))

	result := runCheckCommand(noisyCommand("MAC check failed password=do-not-return"), "full", log.WithField("test", t.Name()))
	require.False(t, result.OK)
	require.Equal(t, "decryption failed (wrong password or rustic version drift)", result.Error)
}
