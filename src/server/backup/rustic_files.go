package backup

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
)

// SnapshotEntry exposes only the fields needed by the browser. In particular,
// Rustic's tree blobs, chunk IDs and ownership metadata stay on the node.
type SnapshotEntry struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Size int64  `json:"size"`
}

func validSnapshotPath(name string) bool {
	return name != "." && fs.ValidPath(name) && !strings.ContainsAny(name, "\x00\\\r\n")
}

// ListDirectory reads one tree from the resolved snapshot, never the live volume.
func (r *RusticBackup) ListDirectory(ctx context.Context, dir string) ([]SnapshotEntry, error) {
	if !r.CanDownload() || len(r.snapshot.Paths) != 1 || (dir != "" && !validSnapshotPath(dir)) {
		return nil, errors.New("invalid snapshot directory")
	}
	target, err := rusticDumpTarget(r.snapshot.ID, r.snapshot.Paths[0])
	if err != nil {
		return nil, err
	}
	repo, ok := r.repository.(interface {
		buildCommand(context.Context, ...string) (*exec.Cmd, error)
	})
	if !ok {
		return nil, errors.New("snapshot browsing is unavailable")
	}
	if dir != "" {
		target = strings.TrimSuffix(target, "/") + "/" + dir
	}
	cmd, err := repo.buildCommand(ctx, "--no-progress", "cat", "tree", target)
	if err != nil {
		return nil, err
	}
	// Bound the metadata for a single directory independently of archive size.
	const limit = 32 << 20
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(stdout, limit+1))
	if err != nil || len(data) > limit {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, errors.New("cannot read snapshot directory within the metadata limit")
	}
	if err := cmd.Wait(); err != nil {
		return nil, errors.New("could not list snapshot directory")
	}
	var tree struct {
		Nodes []SnapshotEntry `json:"nodes"`
	}
	if err := json.Unmarshal(data, &tree); err != nil {
		return nil, err
	}
	entries := make([]SnapshotEntry, 0, len(tree.Nodes))
	for _, node := range tree.Nodes {
		if (node.Type == "dir" || node.Type == "file") && validSnapshotPath(node.Name) && !strings.Contains(node.Name, "/") {
			entries = append(entries, node)
		}
	}
	return entries, nil
}

type downloadSource struct {
	entry    SnapshotEntry
	source   string
	relative string
}

// Resolve each parent tree once. A selected directory owns its entire subtree,
// so no later restore can write through a link inside an earlier one.
func (r *RusticBackup) downloadSources(ctx context.Context, paths []string) ([]downloadSource, error) {
	root := r.snapshot.Paths[0]
	if len(paths) == 0 {
		return []downloadSource{{source: root}}, nil
	}
	selected := make(map[string]bool, len(paths))
	for _, name := range paths {
		if !validSnapshotPath(name) {
			return nil, fs.ErrInvalid
		}
		selected[name] = true
	}
	parents := make(map[string][]string)
	for name := range selected {
		dir := path.Dir(name)
		ancestor := dir
		for ancestor != "." && !selected[ancestor] {
			ancestor = path.Dir(ancestor)
		}
		if ancestor == "." {
			parents[dir] = append(parents[dir], name)
		}
	}
	sources := make([]downloadSource, 0, len(paths))
	for dir, names := range parents {
		if dir == "." {
			dir = ""
		}
		entries, err := r.ListDirectory(ctx, dir)
		if err != nil {
			return nil, err
		}
		byName := make(map[string]SnapshotEntry, len(entries))
		for _, entry := range entries {
			byName[entry.Name] = entry
		}
		for _, name := range names {
			entry, ok := byName[path.Base(name)]
			if !ok {
				return nil, fs.ErrNotExist
			}
			relative := name
			if len(paths) == 1 {
				relative = entry.Name
			}
			sources = append(sources, downloadSource{entry: entry, source: filepath.Join(root, name), relative: relative})
		}
	}
	return sources, nil
}

func (r *RusticBackup) stageDownload(ctx context.Context, dir string, item downloadSource) error {
	target := filepath.Join(dir, item.relative)
	if item.relative != "" {
		if err := os.MkdirAll(filepath.Dir(target), SecureDirMode); err != nil {
			return err
		}
	}
	if err := r.repository.RestoreSnapshot(ctx, r.snapshot.ID, target, item.source); err != nil {
		return err
	}
	if item.relative != "" {
		info, err := os.Lstat(target)
		if err != nil || (item.entry.Type == "dir" && !info.IsDir()) ||
			(item.entry.Type == "file" && (!info.Mode().IsRegular() || info.Size() != item.entry.Size)) {
			return errors.New("restored entry does not match the selected snapshot entry")
		}
	}
	return ctx.Err()
}
