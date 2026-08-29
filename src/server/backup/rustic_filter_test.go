package backup

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAppendSnapshotTagFilterUsesSingleDeterministicAndGroup(t *testing.T) {
	args := appendSnapshotTagFilter([]string{"snapshots", "--json"}, map[string]string{
		"type":        "server_backup",
		"server_uuid": "server-1",
		"backup_uuid": "backup-2",
	})

	require.Equal(t, []string{
		"snapshots", "--json", "--filter-tags",
		"backup_uuid:backup-2,server_uuid:server-1,type:server_backup",
	}, args)
}

func TestAppendSnapshotTagFilterOmitsEmptyFilter(t *testing.T) {
	require.Equal(t, []string{"snapshots", "--json"}, appendSnapshotTagFilter([]string{"snapshots", "--json"}, nil))
}
