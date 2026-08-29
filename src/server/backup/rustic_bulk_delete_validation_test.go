package backup

import (
	"context"
	"testing"
)

func TestBulkDeleteRejectsInvalidSnapshotIDBeforeRepositoryAccess(t *testing.T) {
	if _, err := (&S3Repository{}).filterExistingSnapshots(context.Background(), []string{"not-a-snapshot"}); err == nil {
		t.Fatal("S3 bulk delete accepted an invalid snapshot ID")
	}
	if _, err := (&LocalRepository{}).filterExistingSnapshots(context.Background(), []string{"not-a-snapshot"}); err == nil {
		t.Fatal("local bulk delete accepted an invalid snapshot ID")
	}
}
