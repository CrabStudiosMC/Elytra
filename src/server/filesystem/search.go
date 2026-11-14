package filesystem

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

var (
	ErrSearchBusy    = errors.New("a file search is already running for this server")
	ErrInvalidSearch = errors.New("invalid file search")
)

type SearchOptions struct {
	Directory     string
	Query         string
	Mode          string
	CaseSensitive bool
}

type SearchResult struct {
	Path    string `json:"path"`
	Name    string `json:"name"`
	IsFile  bool   `json:"is_file"`
	Line    int    `json:"line,omitempty"`
	Preview string `json:"preview,omitempty"`
}

// Skipped entries include symlinks, unsupported/large files, denied paths,
// unreadable entries and directories beyond the descriptor depth limit.
// A truncated response contains partial results and must not imply no matches.
type SearchResponse struct {
	Results            []SearchResult `json:"results"`
	Truncated          bool           `json:"truncated"`
	Reason             *string        `json:"reason"`
	ScannedEntries     int            `json:"scanned_entries"`
	ScannedFiles       int            `json:"scanned_files"`
	SkippedFiles       int            `json:"skipped_files"`
	SkippedDirectories int            `json:"skipped_directories"`
	BytesRead          int64          `json:"bytes_read"`
}

type searchLimits struct {
	results, entries, depth int
	fileBytes, totalBytes   int64
	duration                time.Duration
}

var defaultSearchLimits = searchLimits{200, 100000, 128, 1 << 20, 64 << 20, 8 * time.Second}

// Search runs on the node so file contents and directory listings never need
// to leave it. Only one scan may use this filesystem generation at a time.
func (fs *Filesystem) Search(ctx context.Context, options SearchOptions) (SearchResponse, error) {
	return fs.search(ctx, options, defaultSearchLimits)
}

func (fs *Filesystem) search(parent context.Context, options SearchOptions, limits searchLimits) (SearchResponse, error) {
	out := SearchResponse{Results: make([]SearchResult, 0)}
	if options.Mode == "" {
		options.Mode = "name"
	}
	if options.Directory == "" {
		options.Directory = "/"
	}
	if !utf8.ValidString(options.Query) || utf8.RuneCountInString(options.Query) < 1 || utf8.RuneCountInString(options.Query) > 256 || strings.ContainsAny(options.Query, "\r\n\x00") || (options.Mode != "name" && options.Mode != "content") {
		return out, ErrInvalidSearch
	}
	if !fs.searchRunning.CompareAndSwap(false, true) {
		return out, ErrSearchBusy
	}
	defer fs.searchRunning.Store(false)
	ctx, cancel := context.WithTimeout(parent, limits.duration)
	defer cancel()
	if err := parent.Err(); err != nil {
		return out, err
	}

	root, err := fs.canonicalRelativePath(options.Directory)
	if err != nil || len(root) > 4096 || strings.ContainsRune(root, 0) {
		return out, ErrInvalidSearch
	}
	dir, err := fs.openSearchDirectory(ctx, root)
	if err != nil {
		if parent.Err() != nil {
			return out, parent.Err()
		}
		if ctx.Err() != nil {
			reason := "time"
			out.Truncated, out.Reason = true, &reason
			return out, nil
		}
		return out, fmt.Errorf("%w: cannot open search directory", ErrInvalidSearch)
	}
	defer dir.Close()

	query := options.Query
	if !options.CaseSensitive {
		query = strings.ToLower(query)
	}
	var buffer []byte
	if options.Mode == "content" {
		buffer = make([]byte, limits.fileBytes)
	}
	stop := func(reason string) bool {
		out.Truncated, out.Reason = true, &reason
		return false
	}
	check := func() bool {
		if ctx.Err() != nil {
			return stop("time")
		}
		return true
	}
	var walk func(ufs.File, string, int) bool
	walk = func(dir ufs.File, relative string, depth int) bool {
		for {
			if !check() {
				return false
			}
			names, readErr := dir.Readdirnames(128)
			for _, name := range names {
				if !check() {
					return false
				}
				if out.ScannedEntries >= limits.entries {
					return stop("entries")
				}
				out.ScannedEntries++
				entry, err := fs.unixFS.Lstatat(int(dir.Fd()), name)
				if err != nil {
					out.SkippedFiles++
					continue
				}
				entryPath := path.Join(relative, name)
				isDirectory := entry.IsDir()
				deniedPath := entryPath
				if isDirectory {
					deniedPath += "/"
				}
				if fs.IsIgnored(deniedPath) != nil || entry.Mode()&ufs.ModeSymlink != 0 || (!isDirectory && !entry.Mode().IsRegular()) {
					if isDirectory {
						out.SkippedDirectories++
					} else {
						out.SkippedFiles++
					}
					continue
				}
				if options.Mode == "name" {
					candidate := name
					if !options.CaseSensitive {
						candidate = strings.ToLower(candidate)
					}
					if strings.Contains(candidate, query) {
						out.Results = append(out.Results, SearchResult{Path: "/" + entryPath, Name: name, IsFile: !isDirectory})
						if len(out.Results) >= limits.results {
							return stop("results")
						}
					}
				}
				if isDirectory {
					if depth >= limits.depth {
						out.SkippedDirectories++
						continue
					}
					child, err := fs.unixFS.OpenFileat(int(dir.Fd()), name, ufs.O_RDONLY|ufs.O_DIRECTORY, 0)
					if err != nil {
						out.SkippedDirectories++
						continue
					}
					keepGoing := walk(child, entryPath, depth+1)
					child.Close()
					if !keepGoing {
						return false
					}
				} else if options.Mode == "content" {
					if !searchableTextFile(name) {
						out.SkippedFiles++
						continue
					}
					// Open relative to the pinned parent descriptor, with O_NOFOLLOW
					// enforced by UnixFS. Nonblocking mode also prevents a concurrent FIFO swap
					// from blocking the open before the descriptor type can be checked.
					file, err := fs.openSearchFile(dir, name)
					if err != nil {
						out.SkippedFiles++
						continue
					}
					info, err := file.Stat()
					if err != nil || !info.Mode().IsRegular() || info.Size() > limits.fileBytes {
						file.Close()
						out.SkippedFiles++
						continue
					}
					if info.Size() > limits.totalBytes-out.BytesRead {
						file.Close()
						return stop("bytes")
					}
					n := 0
					// Read the size observed on the pinned descriptor; concurrent appends
					// belong to the next search, as with the file contents endpoint.
					expected := int(info.Size())
					for n < expected {
						if !check() {
							file.Close()
							return false
						}
						remaining := limits.totalBytes - out.BytesRead
						if remaining <= 0 {
							file.Close()
							return stop("bytes")
						}
						end := min(n+32768, expected, n+int(remaining))
						count, err := file.Read(buffer[n:end])
						n += count
						out.BytesRead += int64(count)
						if err != nil {
							if err != io.EOF {
								n = -1
							}
							break
						}
						if count == 0 {
							n = -1
							break
						}
					}
					file.Close()
					if n != expected || !searchableText(buffer[:max(n, 0)]) {
						out.SkippedFiles++
						continue
					}
					out.ScannedFiles++
					line, preview, found := firstSearchLine(buffer[:n], query, options.CaseSensitive)
					if found {
						out.Results = append(out.Results, SearchResult{Path: "/" + entryPath, Name: name, IsFile: true, Line: line, Preview: preview})
						if len(out.Results) >= limits.results {
							return stop("results")
						}
					}
				}
			}
			if readErr != nil {
				if readErr != io.EOF {
					out.SkippedDirectories++
				}
				return true
			}
		}
	}
	walk(dir, root, 0)
	if parent.Err() != nil {
		return out, parent.Err()
	}
	return out, nil
}

// Open without waiting for a writer if a regular file was replaced by a FIFO.
func (fs *Filesystem) openSearchFile(dir ufs.File, name string) (ufs.File, error) {
	return fs.unixFS.OpenFileat(int(dir.Fd()), name, ufs.O_RDONLY|unix.O_NONBLOCK, 0)
}

// Open each directory component separately so neither a selected root nor an
// intermediate component may be a symlink. Keep only the current descriptor.
func (fs *Filesystem) openSearchDirectory(ctx context.Context, relative string) (ufs.File, error) {
	dir, err := fs.unixFS.OpenFile(".", ufs.O_RDONLY|ufs.O_DIRECTORY, 0)
	if err != nil {
		return nil, err
	}
	current := "."
	for _, component := range strings.Split(relative, "/") {
		if err := ctx.Err(); err != nil {
			dir.Close()
			return nil, err
		}
		if component == "." || component == "" {
			continue
		}
		current = path.Join(current, component)
		if err := fs.IsIgnored(current + "/"); err != nil {
			dir.Close()
			return nil, err
		}
		child, err := fs.unixFS.OpenFileat(int(dir.Fd()), component, ufs.O_RDONLY|ufs.O_DIRECTORY, 0)
		dir.Close()
		if err != nil {
			return nil, err
		}
		dir = child
	}
	return dir, nil
}

func searchableTextFile(name string) bool {
	name = strings.ToLower(name)
	if strings.HasPrefix(name, ".env.") {
		return true
	}
	switch name {
	case ".env", ".gitignore", ".gitattributes", ".dockerignore", ".npmrc", ".yarnrc", "dockerfile", "makefile", "licence", "license", "readme":
		return true
	}
	switch path.Ext(name) {
	case ".txt", ".log", ".cfg", ".conf", ".config", ".cnf", ".ini", ".properties", ".json", ".jsonc", ".json5", ".yaml", ".yml", ".toml", ".xml", ".csv", ".tsv", ".md", ".markdown", ".rst", ".html", ".htm", ".css", ".js", ".mjs", ".cjs", ".jsx", ".ts", ".tsx", ".sh", ".bash", ".zsh", ".fish", ".env", ".sql", ".lua", ".py", ".rb", ".php", ".pl", ".java", ".kt", ".kts", ".c", ".h", ".cpp", ".hpp", ".go", ".rs", ".sk", ".mcmeta", ".lang", ".mcfunction", ".snbt":
		return true
	}
	return false
}

func searchableText(content []byte) bool {
	if !utf8.Valid(content) {
		return false
	}
	for _, b := range content {
		if b < 32 && b != '\t' && b != '\n' && b != '\r' && b != '\f' && b != '\v' && b != 27 {
			return false
		}
	}
	return true
}

func firstSearchLine(content []byte, query string, caseSensitive bool) (int, string, bool) {
	for line := 1; ; line++ {
		end := bytes.IndexByte(content, '\n')
		if end < 0 {
			end = len(content)
		}
		original := strings.TrimSuffix(string(content[:end]), "\r")
		candidate := original
		if !caseSensitive {
			candidate = strings.ToLower(candidate)
		}
		if index := strings.Index(candidate, query); index >= 0 {
			startRune := max(0, utf8.RuneCountInString(candidate[:index])-80)
			var preview strings.Builder
			if startRune > 0 {
				preview.WriteRune('…')
			}
			i := 0
			for _, r := range original {
				if i >= startRune+240 {
					preview.WriteRune('…')
					break
				}
				if i >= startRune {
					preview.WriteRune(r)
				}
				i++
			}
			return line, preview.String(), true
		}
		if end == len(content) {
			break
		}
		content = content[end+1:]
	}
	return 0, "", false
}
