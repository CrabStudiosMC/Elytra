package backup

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildBackupArgsPlacesCustomIgnoreFileBeforeSourcePath(t *testing.T) {
	require.Equal(t, []string{
		"backup",
		"--tag", "backup_uuid:backup-2",
		"--tag", "server_uuid:server-1",
		"--tag", "type:server_backup",
		"--custom-ignorefile", "/tmp/elytra-ignore",
		"/srv/servers/server-1",
	}, buildBackupArgs("/srv/servers/server-1", map[string]string{
		"type":        "server_backup",
		"server_uuid": "server-1",
		"backup_uuid": "backup-2",
	}, "/tmp/elytra-ignore"))
}

func TestBuildBackupArgsOmitsEmptyCustomIgnoreFile(t *testing.T) {
	require.Equal(t, []string{
		"backup", "--tag", "server_uuid:server-1", "/srv/servers/server-1",
	}, buildBackupArgs("/srv/servers/server-1", map[string]string{
		"server_uuid": "server-1",
	}, ""))
}
