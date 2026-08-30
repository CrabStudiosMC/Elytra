package backup

import (
	"context"
	stderrors "errors"
	"fmt"
	"strings"
)

// snapshotLister is the narrow repository capability required to resolve a
// Panel-side snapshot reference. Both local and S3 repositories use this same
// boundary so historical identifiers cannot behave differently by adapter.
type snapshotLister interface {
	ListSnapshots(context.Context, map[string]string) ([]*Snapshot, error)
}

// resolveRepositorySnapshot resolves every supported Panel representation to
// one canonical Rustic snapshot. Full hashes must match exactly, short hashes
// must be unique, and historical backup UUIDs must identify exactly one
// backup_uuid tag.
func resolveRepositorySnapshot(ctx context.Context, repository snapshotLister, requested string) (*Snapshot, error) {
	if !isValidSnapshotID(requested) {
		return nil, errorsInvalidSnapshotIdentifier(requested)
	}
	if repository == nil {
		return nil, fmt.Errorf("snapshot repository is required")
	}
	snapshots, err := repository.ListSnapshots(ctx, nil)
	if err != nil {
		return nil, err
	}
	return ResolveSnapshotIdentifier(requested, snapshots)
}

// resolveRepositorySnapshotIDs resolves a destructive batch using one
// authenticated repository listing. Invalid or ambiguous identifiers fail
// before Rustic receives any forget targets. Cleanly missing identifiers are
// skipped so an interrupted batch can be replayed idempotently; only canonical
// snapshots that are still present are returned to Rustic.
func resolveRepositorySnapshotIDs(ctx context.Context, repository snapshotLister, requested []string) ([]string, error) {
	if repository == nil {
		return nil, fmt.Errorf("snapshot repository is required")
	}
	for _, identifier := range requested {
		if !isValidSnapshotID(identifier) {
			return nil, errorsInvalidSnapshotIdentifier(identifier)
		}
	}
	if len(requested) == 0 {
		return []string{}, nil
	}
	snapshots, err := repository.ListSnapshots(ctx, nil)
	if err != nil {
		return nil, err
	}
	return resolveExistingSnapshotIDs(requested, snapshots)
}

// resolveExistingSnapshotIDs maps every accepted identifier to the canonical
// Rustic snapshot ID that is currently present. A no-match against the complete
// listing is idempotent success. Ambiguity remains fatal because choosing one
// of multiple historical snapshots could leave data behind while falsely
// reporting the Panel backup deleted.
func resolveExistingSnapshotIDs(requested []string, snapshots []*Snapshot) ([]string, error) {
	resolved := make([]string, 0, len(requested))
	seen := make(map[string]struct{}, len(requested))
	for _, identifier := range requested {
		snapshot, err := ResolveSnapshotIdentifier(identifier, snapshots)
		if err != nil && !stderrors.Is(err, ErrSnapshotNotFound) {
			return nil, err
		}
		if stderrors.Is(err, ErrSnapshotNotFound) {
			continue
		}
		if _, duplicate := seen[snapshot.ID]; duplicate {
			continue
		}
		seen[snapshot.ID] = struct{}{}
		resolved = append(resolved, snapshot.ID)
	}
	return resolved, nil
}

// ResolveSnapshotIdentifier resolves a Panel-side identifier against one
// complete, authenticated repository listing. It performs no repository I/O,
// allowing recovery code to resolve several historical identifiers against the
// same immutable observation without weakening ambiguity handling.
func ResolveSnapshotIdentifier(requested string, snapshots []*Snapshot) (*Snapshot, error) {
	if !isValidSnapshotID(requested) {
		return nil, errorsInvalidSnapshotIdentifier(requested)
	}

	matches := make(map[string]*Snapshot)
	for _, snapshot := range snapshots {
		if snapshot == nil || !snapshotIDRegex.MatchString(snapshot.ID) || len(snapshot.ID) != 64 {
			continue
		}

		matched := false
		switch {
		case len(requested) == 64:
			matched = snapshot.ID == requested
		case len(requested) == 8:
			matched = strings.HasPrefix(snapshot.ID, requested)
		default:
			matched = snapshotBackupUUID(snapshot) == requested
		}
		if matched {
			matches[snapshot.ID] = snapshot
		}
	}

	if len(matches) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotNotFound, requested)
	}
	if len(matches) > 1 {
		return nil, fmt.Errorf("%w: %q", ErrSnapshotIdentifierAmbiguous, requested)
	}
	for _, snapshot := range matches {
		return snapshot, nil
	}
	panic("unreachable snapshot resolution state")
}

func snapshotBackupUUID(snapshot *Snapshot) string {
	if snapshot == nil {
		return ""
	}
	if snapshot.Tags != nil && snapshot.Tags["backup_uuid"] != "" {
		return snapshot.Tags["backup_uuid"]
	}
	// BackupUUID is populated from the backup_uuid tag by both repository
	// adapters. Retaining it as a fallback keeps test and legacy callers that
	// construct Snapshot values directly compatible with the same semantics.
	return snapshot.BackupUUID
}

func snapshotMatchesIdentifier(snapshot *Snapshot, requested string) bool {
	if snapshot == nil || !isValidSnapshotID(requested) {
		return false
	}
	switch {
	case len(requested) == 64:
		return snapshot.ID == requested
	case len(requested) == 8:
		return strings.HasPrefix(snapshot.ID, requested)
	default:
		return snapshotBackupUUID(snapshot) == requested
	}
}

func errorsInvalidSnapshotIdentifier(requested string) error {
	return fmt.Errorf("%w: %q", ErrInvalidSnapshotIdentifier, requested)
}
