package filesystem

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func identity(device, inode uint64) *DirectoryIdentity {
	return &DirectoryIdentity{Device: device, Inode: inode}
}

func TestClassifyRestoreExchange(t *testing.T) {
	oldLive := DirectoryIdentity{Device: 1, Inode: 10}
	staged := DirectoryIdentity{Device: 1, Inode: 20}

	tests := []struct {
		name        string
		actualLive  *DirectoryIdentity
		actualStage *DirectoryIdentity
		expected    RestoreExchangeState
	}{
		{name: "before exchange", actualLive: identity(1, 10), actualStage: identity(1, 20), expected: RestoreExchangeNotCommitted},
		{name: "after exchange", actualLive: identity(1, 20), actualStage: identity(1, 10), expected: RestoreExchangeCommitted},
		{name: "after old root cleanup", actualLive: identity(1, 20), actualStage: nil, expected: RestoreExchangeCommitted},
		{name: "missing staged tree before exchange", actualLive: identity(1, 10), actualStage: nil, expected: RestoreExchangeUnresolved},
		{name: "foreign live tree", actualLive: identity(1, 30), actualStage: identity(1, 10), expected: RestoreExchangeUnresolved},
		{name: "unexpected stage after exchange", actualLive: identity(1, 20), actualStage: identity(1, 30), expected: RestoreExchangeUnresolved},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			state, err := ClassifyRestoreExchange(oldLive, staged, tc.actualLive, tc.actualStage)
			require.NoError(t, err)
			require.Equal(t, tc.expected, state)
		})
	}
}

func TestClassifyRestoreExchangeRejectsInvalidJournalEvidence(t *testing.T) {
	_, err := ClassifyRestoreExchange(DirectoryIdentity{}, DirectoryIdentity{Device: 1, Inode: 2}, nil, nil)
	require.Error(t, err)

	_, err = ClassifyRestoreExchange(DirectoryIdentity{Device: 1, Inode: 2}, DirectoryIdentity{Device: 2, Inode: 3}, nil, nil)
	require.Error(t, err)
}

func TestReadDirectoryIdentityTracksAtomicExchange(t *testing.T) {
	parent := t.TempDir()
	live := filepath.Join(parent, "live")
	stage := filepath.Join(parent, "stage")
	require.NoError(t, os.Mkdir(live, 0o755))
	require.NoError(t, os.Mkdir(stage, 0o755))

	oldLive, err := ReadDirectoryIdentity(live)
	if err == ErrAtomicExchangeUnsupported {
		t.Skip("atomic exchange recovery identities are unavailable")
	}
	require.NoError(t, err)
	oldStage, err := ReadDirectoryIdentity(stage)
	require.NoError(t, err)
	require.NoError(t, AtomicExchangeDirectories(live, stage))
	require.NoError(t, FsyncDirectory(parent))

	newLive, err := ReadDirectoryIdentity(live)
	require.NoError(t, err)
	newStage, err := ReadDirectoryIdentity(stage)
	require.NoError(t, err)

	state, err := ClassifyRestoreExchange(oldLive, oldStage, &newLive, &newStage)
	require.NoError(t, err)
	require.Equal(t, RestoreExchangeCommitted, state)
}
