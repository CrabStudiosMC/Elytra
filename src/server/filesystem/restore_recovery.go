package filesystem

import "fmt"

// DirectoryIdentity is the stable kernel identity of a directory on a mounted
// filesystem. renameat2(RENAME_EXCHANGE) moves directory names but preserves
// these values, which lets restore recovery distinguish the two possible sides
// of an atomic exchange without inspecting user-controlled file contents.
type DirectoryIdentity struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func (i DirectoryIdentity) Valid() bool {
	// Device zero is valid on some pseudo and container filesystems; inode zero
	// is the only portable sentinel used for an identity that was not captured.
	return i.Inode != 0
}

func (i DirectoryIdentity) Equal(other DirectoryIdentity) bool {
	return i.Device == other.Device && i.Inode == other.Inode
}

// RestoreExchangeState is a conservative classification of an interrupted
// atomic restore. Unknown combinations must never be guessed: the old root may
// be the only recoverable copy of the server at that point.
type RestoreExchangeState string

const (
	RestoreExchangeCommitted    RestoreExchangeState = "committed"
	RestoreExchangeNotCommitted RestoreExchangeState = "not_committed"
	RestoreExchangeUnresolved   RestoreExchangeState = "unresolved"
)

// ClassifyRestoreExchange compares identities recorded immediately before the
// exchange with identities observed during recovery. actualStage may be nil
// only after the old live root was successfully removed following a commit.
func ClassifyRestoreExchange(expectedLive, expectedStage DirectoryIdentity, actualLive *DirectoryIdentity, actualStage *DirectoryIdentity) (RestoreExchangeState, error) {
	if !expectedLive.Valid() || !expectedStage.Valid() {
		return RestoreExchangeUnresolved, fmt.Errorf("restore recovery identities must be non-zero")
	}
	if expectedLive.Equal(expectedStage) {
		return RestoreExchangeUnresolved, fmt.Errorf("live and staged restore identities must differ")
	}
	if expectedLive.Device != expectedStage.Device {
		return RestoreExchangeUnresolved, fmt.Errorf("atomic restore identities must be on the same device")
	}
	if actualLive == nil || !actualLive.Valid() {
		return RestoreExchangeUnresolved, nil
	}

	if actualLive.Equal(expectedStage) {
		// After an exchange the stage name refers to the original live root. It is
		// also valid for that name to be absent because successful cleanup removes
		// it before the job's terminal state is persisted.
		if actualStage == nil || actualStage.Equal(expectedLive) {
			return RestoreExchangeCommitted, nil
		}
		return RestoreExchangeUnresolved, nil
	}

	if actualLive.Equal(expectedLive) {
		// The pre-exchange state is proven only while both names still resolve to
		// their recorded identities. A missing or replaced stage is not safe to
		// clean up automatically.
		if actualStage != nil && actualStage.Equal(expectedStage) {
			return RestoreExchangeNotCommitted, nil
		}
		return RestoreExchangeUnresolved, nil
	}

	return RestoreExchangeUnresolved, nil
}
