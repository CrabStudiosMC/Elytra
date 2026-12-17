package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"time"

	"emperror.dev/errors"
	"github.com/apex/log"
)

// The local and S3 adapters configure credentials and storage independently.
// Both expose the same Rustic commands and authenticated snapshot listing.
type rusticSnapshotRepository interface {
	snapshotLister
	GetSnapshot(context.Context, string) (*Snapshot, error)
	buildCommand(context.Context, ...string) (*exec.Cmd, error)
}

func readRepositoryInfo(ctx context.Context, r rusticSnapshotRepository) (*RepositoryInfo, error) {
	cmd, err := r.buildCommand(ctx, "repoinfo", "--json")
	if err != nil {
		return nil, err
	}

	output, err := cmd.Output()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get repository info")
	}

	var info struct {
		Index struct {
			Blobs []struct {
				BlobType string `json:"blob_type"`
				Count    int    `json:"count"`
				Size     int64  `json:"size"`
				DataSize int64  `json:"data_size"`
			} `json:"blobs"`
		} `json:"index"`
	}

	if err := json.Unmarshal(output, &info); err != nil {
		return nil, errors.Wrap(err, "failed to parse repository info")
	}

	var totalSize int64
	for _, blob := range info.Index.Blobs {
		totalSize += blob.DataSize
	}

	return &RepositoryInfo{
		TotalSize:     totalSize,
		SnapshotCount: len(info.Index.Blobs),
		LastUpdate:    time.Now(),
	}, nil
}

func snapshotFromBackupOutput(ctx context.Context, r rusticSnapshotRepository, output []byte) (*Snapshot, error) {
	id := extractSnapshotID(string(output))
	if id == "" {
		return nil, errors.New("failed to extract snapshot ID from output")
	}
	return r.GetSnapshot(ctx, id)
}

func listRepositorySnapshots(ctx context.Context, r rusticSnapshotRepository, filter map[string]string) ([]*Snapshot, error) {
	args := appendSnapshotTagFilter([]string{"snapshots", "--json"}, filter)

	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, err
	}

	output, err := cmd.Output()
	if err != nil {
		return nil, errors.Wrap(err, "failed to list snapshots")
	}

	var results []struct {
		GroupKey  json.RawMessage `json:"group_key"`
		Snapshots []SnapshotInfo  `json:"snapshots"`
	}

	if err := json.Unmarshal(output, &results); err != nil {
		return nil, errors.Wrap(err, "failed to parse snapshot list")
	}

	var snapshots []*Snapshot
	for _, result := range results {
		for _, info := range result.Snapshots {
			snapshots = append(snapshots, snapshotFromInfo(info))
		}
	}

	return snapshots, nil
}

// Size queries count all repository files. Info reports only indexed blob data.
func readRepositorySize(ctx context.Context, r rusticSnapshotRepository) (int64, error) {
	sizeCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	cmd, err := r.buildCommand(sizeCtx, "repoinfo", "--json")
	if err != nil {
		return 0, errors.Wrap(err, "failed to build size query command")
	}

	// Rustic writes log messages to stderr. Only stdout contains JSON.
	output, err := cmd.Output()
	if err != nil {
		if sizeCtx.Err() == context.DeadlineExceeded {
			return 0, errors.New("repository size query timed out after 30 seconds")
		}
		return 0, errors.New("failed to get repository size")
	}

	var repoInfo struct {
		Files struct {
			Repo []struct {
				Type  string `json:"tpe"`
				Count int    `json:"count"`
				Size  int64  `json:"size"`
			} `json:"repo"`
		} `json:"files"`
	}

	if err := json.Unmarshal(output, &repoInfo); err != nil {
		return 0, errors.New("failed to parse repository info")
	}

	var totalSize int64
	for _, file := range repoInfo.Files.Repo {
		totalSize += file.Size
	}

	return totalSize, nil
}

func readSnapshotSizes(ctx context.Context, r snapshotLister) (map[string]int64, error) {
	sizeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	snapshots, err := r.ListSnapshots(sizeCtx, nil)
	if err != nil {
		if sizeCtx.Err() == context.DeadlineExceeded {
			return nil, errors.New("snapshot list query timed out after 60 seconds")
		}
		return nil, errors.Wrap(err, "failed to get snapshot list")
	}

	snapshotSizes := make(map[string]int64, len(snapshots))
	for _, snapshot := range snapshots {
		snapshotSizes[snapshot.ID] = snapshot.Size
	}

	return snapshotSizes, nil
}

func restoreRepositorySnapshot(ctx context.Context, r rusticSnapshotRepository, logger *log.Entry, provider, snapshotID, targetPath, sourcePath string) error {
	snapshot, err := resolveRepositorySnapshot(ctx, r, snapshotID)
	if err != nil {
		return errors.Wrap(err, "failed to resolve snapshot before restore")
	}

	// Build restore target (snapshot:path format)
	restoreTarget := fmt.Sprintf("%s:%s", snapshot.ID, sourcePath)

	cmd, err := r.buildCommand(ctx, "restore", restoreTarget, targetPath)
	if err != nil {
		return errors.Wrap(err, "failed to build restore command")
	}

	output, err := runRusticWithBoundedDiagnostics(cmd)
	if err != nil {
		summary := summarizeRusticFailure("restore", output, err)
		logger.WithFields(log.Fields{
			"snapshot_id": snapshot.ID,
			"summary":     summary,
		}).Error("rustic restore command failed")
		return errors.Errorf("%s restore failed: %s", provider, summary)
	}

	return nil
}

func streamRepositoryArchive(ctx context.Context, r rusticSnapshotRepository, target string, writer io.Writer) error {
	cmd, err := r.buildCommand(ctx, rusticDumpArgs(target)...)
	if err != nil {
		return errors.Wrap(err, "failed to build rustic archive command")
	}
	return streamRusticCommand(ctx, cmd, writer)
}

func readSnapshotRestoreMetadata(ctx context.Context, r rusticSnapshotRepository, snapshotID, sourcePath string) (int64, int64, error) {
	target, err := rusticDumpTarget(snapshotID, sourcePath)
	if err != nil {
		return 0, 0, err
	}
	cmd, err := r.buildCommand(ctx, rusticSnapshotSummaryArgs(target)...)
	if err != nil {
		return 0, 0, errors.Wrap(err, "failed to build Rustic snapshot metadata command")
	}
	return runRusticSnapshotSummary(ctx, cmd)
}

func checkRepository(ctx context.Context, r rusticSnapshotRepository, logger *log.Entry, opts CheckOptions) (*CheckResult, error) {
	args, mode := buildCheckArgs(opts)
	cmd, err := r.buildCommand(ctx, args...)
	if err != nil {
		return nil, errors.Wrap(err, "failed to build check command")
	}
	return runCheckCommand(cmd, mode, logger), nil
}
