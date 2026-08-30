package backup

import (
	"context"
	"encoding/json"
	"math"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSnapshotInfoRestoreMetadataPresence(t *testing.T) {
	tests := []struct {
		name            string
		json            string
		wantKnown       bool
		wantBytes       int64
		wantEntries     int64
		wantDisplaySize int64
	}{
		{
			name:            "complete",
			json:            `{"summary":{"data_added":123,"total_bytes_processed":456,"total_files_processed":7,"total_dirs_processed":8}}`,
			wantKnown:       true,
			wantBytes:       456,
			wantEntries:     15,
			wantDisplaySize: 123,
		},
		{
			name:            "partial summary",
			json:            `{"summary":{"data_added":99,"total_bytes_processed":0,"total_files_processed":0}}`,
			wantKnown:       false,
			wantDisplaySize: 99,
		},
		{
			name:            "nil summary",
			json:            `{}`,
			wantKnown:       false,
			wantDisplaySize: 1024,
		},
		{
			name:            "zero byte totals are present",
			json:            `{"summary":{"data_added":0,"total_bytes_processed":0,"total_files_processed":2,"total_dirs_processed":1}}`,
			wantKnown:       true,
			wantBytes:       0,
			wantEntries:     3,
			wantDisplaySize: 1024,
		},
		{
			name:            "empty snapshot totals are present",
			json:            `{"summary":{"total_bytes_processed":0,"total_files_processed":0,"total_dirs_processed":0}}`,
			wantKnown:       true,
			wantBytes:       0,
			wantEntries:     0,
			wantDisplaySize: 1024,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var info SnapshotInfo
			require.NoError(t, json.Unmarshal([]byte(tt.json), &info))
			snapshot := snapshotFromInfo(info)
			require.Equal(t, tt.wantKnown, snapshot.RestoreMetadataKnown)
			require.Equal(t, tt.wantBytes, snapshot.RestoreBytes)
			require.Equal(t, tt.wantEntries, snapshot.RestoreEntries)
			require.Equal(t, tt.wantDisplaySize, snapshot.Size)
		})
	}
}

func TestSnapshotRestoreMetadataRejectsInvalidOrOverflowingTotals(t *testing.T) {
	negative := int64(-1)
	zero := int64(0)
	max := int64(math.MaxInt64)
	one := int64(1)

	_, _, known := snapshotRestoreMetadataFromSummary(&SnapshotSummaryInfo{
		TotalBytesProcessed: &negative,
		TotalFilesProcessed: &zero,
		TotalDirsProcessed:  &zero,
	})
	require.False(t, known)

	_, _, known = snapshotRestoreMetadataFromSummary(&SnapshotSummaryInfo{
		TotalBytesProcessed: &zero,
		TotalFilesProcessed: &max,
		TotalDirsProcessed:  &one,
	})
	require.False(t, known)
}

func TestRunRusticSnapshotSummaryStreamsListingAndUsesFinalLine(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `printf '%s\n' 'total: 999 dirs, 999 files, 999 bytes' 'nested' 'nested/file' 'total: 1 dirs, 2 files, 3 bytes'`)
	bytes, entries, err := runRusticSnapshotSummary(context.Background(), cmd)
	require.NoError(t, err)
	require.Equal(t, int64(3), bytes)
	require.Equal(t, int64(3), entries)
}

func TestRunRusticSnapshotSummaryRejectsMissingSummary(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `printf '%s\n' 'one/file' 'another/file'`)
	_, _, err := runRusticSnapshotSummary(context.Background(), cmd)
	require.ErrorContains(t, err, "valid final summary")
}

func TestRunRusticSnapshotSummaryBoundsIndividualListingLines(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", `awk 'BEGIN { for (i = 0; i < 1048577; i++) printf "x"; print ""; print "total: 0 dirs, 0 files, 0 bytes" }'`)
	_, _, err := runRusticSnapshotSummary(context.Background(), cmd)
	require.ErrorContains(t, err, "safe line limit")
}

func TestRunRusticSnapshotSummaryHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `exec sleep 30`)
	_, _, err := runRusticSnapshotSummary(ctx, cmd)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestRusticSnapshotSummaryArgsAreReadOnlyAndRecursive(t *testing.T) {
	target := strings.Repeat("a", 64) + ":/srv/server"
	require.Equal(t, []string{"--no-progress", "ls", "--summary", "--recursive", target}, rusticSnapshotSummaryArgs(target))
}
