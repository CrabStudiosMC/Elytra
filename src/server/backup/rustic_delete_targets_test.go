package backup

import (
	"context"
	stderrors "errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type failingSnapshotLister struct{ err error }

func (l failingSnapshotLister) ListSnapshots(context.Context, map[string]string) ([]*Snapshot, error) {
	return nil, l.err
}

func TestResolveExistingSnapshotIDsSupportsLegacyBackupUUIDs(t *testing.T) {
	firstID := strings.Repeat("a", 64)
	secondID := strings.Repeat("b", 64)
	legacyUUID := "11111111-2222-3333-4444-555555555555"
	snapshots := []*Snapshot{
		{ID: firstID, BackupUUID: legacyUUID, Tags: map[string]string{"backup_uuid": legacyUUID}},
		{ID: secondID, BackupUUID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
	}

	resolved, err := resolveExistingSnapshotIDs([]string{legacyUUID, secondID, legacyUUID}, snapshots)
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved) != 2 || resolved[0] != firstID || resolved[1] != secondID {
		t.Fatalf("unexpected canonical delete targets: %#v", resolved)
	}
}

func TestResolveExistingSnapshotIDsRejectsAmbiguousBackupUUID(t *testing.T) {
	legacyUUID := "11111111-2222-3333-4444-555555555555"
	_, err := resolveExistingSnapshotIDs([]string{legacyUUID}, []*Snapshot{
		{ID: strings.Repeat("a", 64), BackupUUID: legacyUUID},
		{ID: strings.Repeat("b", 64), BackupUUID: legacyUUID},
	})
	if err == nil {
		t.Fatal("ambiguous backup UUID unexpectedly resolved")
	}
	require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)
}

func TestResolveSnapshotIdentifierAcceptsFullHashAndUniquePrefix(t *testing.T) {
	first := &Snapshot{ID: "12345678" + strings.Repeat("a", 56)}
	second := &Snapshot{ID: "87654321" + strings.Repeat("b", 56)}
	snapshots := []*Snapshot{first, second}

	resolved, err := ResolveSnapshotIdentifier(first.ID, snapshots)
	require.NoError(t, err)
	require.Same(t, first, resolved)

	resolved, err = ResolveSnapshotIdentifier("87654321", snapshots)
	require.NoError(t, err)
	require.Same(t, second, resolved)
}

func TestResolveSnapshotIdentifierRejectsAmbiguousPrefix(t *testing.T) {
	prefix := "12345678"
	snapshots := []*Snapshot{
		{ID: prefix + strings.Repeat("a", 56)},
		{ID: prefix + strings.Repeat("b", 56)},
	}

	_, err := ResolveSnapshotIdentifier(prefix, snapshots)
	require.ErrorIs(t, err, ErrSnapshotIdentifierAmbiguous)
}

func TestResolveSnapshotIdentifierReturnsTypedNoMatch(t *testing.T) {
	_, err := ResolveSnapshotIdentifier(strings.Repeat("f", 64), []*Snapshot{{ID: strings.Repeat("a", 64)}})
	require.ErrorIs(t, err, ErrSnapshotNotFound)
}

func TestResolveSnapshotIdentifierRequiresCanonicalUUID(t *testing.T) {
	canonical := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	snapshot := &Snapshot{ID: strings.Repeat("a", 64), Tags: map[string]string{"backup_uuid": canonical}}

	resolved, err := ResolveSnapshotIdentifier(canonical, []*Snapshot{snapshot})
	require.NoError(t, err)
	require.Same(t, snapshot, resolved)

	_, err = ResolveSnapshotIdentifier(strings.ToUpper(canonical), []*Snapshot{snapshot})
	require.ErrorIs(t, err, ErrInvalidSnapshotIdentifier)
}

func TestResolveExistingSnapshotIDsSkipsCleanlyMissingTargets(t *testing.T) {
	first := strings.Repeat("a", 64)
	resolved, err := resolveExistingSnapshotIDs([]string{first, strings.Repeat("b", 64)}, []*Snapshot{{ID: first}})
	require.NoError(t, err)
	require.Equal(t, []string{first}, resolved)
}

func TestResolveRepositorySnapshotIDsDoesNotHideListingFailureAsAbsence(t *testing.T) {
	authErr := stderrors.New("authenticated repository listing failed")
	resolved, err := resolveRepositorySnapshotIDs(
		context.Background(),
		failingSnapshotLister{err: authErr},
		[]string{strings.Repeat("a", 64)},
	)
	require.Nil(t, resolved)
	require.ErrorIs(t, err, authErr)
}

func TestResolveExistingSnapshotIDsDeduplicatesCanonicalTargets(t *testing.T) {
	identifier := "11111111-2222-3333-4444-555555555555"
	id := "12345678" + strings.Repeat("a", 56)
	resolved, err := resolveExistingSnapshotIDs([]string{id, "12345678", identifier}, []*Snapshot{{
		ID: id, Tags: map[string]string{"backup_uuid": identifier},
	}})
	require.NoError(t, err)
	require.Equal(t, []string{id}, resolved)
}
