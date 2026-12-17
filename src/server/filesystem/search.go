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

func (out *SearchResponse) truncate(reason string) {
	out.Truncated, out.Reason = true, &reason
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
	if options.Mode != "name" && options.Mode != "content" {
		return out, ErrInvalidSearch
	}
	if options.Query == "" || !utf8.ValidString(options.Query) ||
		utf8.RuneCountInString(options.Query) > 256 || strings.ContainsAny(options.Query, "\r\n\x00") {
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
		if err := parent.Err(); err != nil {
			return out, err
		}
		if ctx.Err() != nil {
			out.truncate("time")
			return out, nil
		}
		return out, fmt.Errorf("%w: cannot open search directory", ErrInvalidSearch)
	}
	defer dir.Close()

	if !options.CaseSensitive {
		options.Query = strings.ToLower(options.Query)
	}
	scan := fileSearch{fs: fs, options: options, limits: limits, out: &out}
	if options.Mode == "content" {
		scan.buffer = make([]byte, limits.fileBytes)
	}
	scan.walk(ctx, dir, root, 0)
	return out, parent.Err()
}

// One depth-first walk shares a byte budget and a single file buffer.
type fileSearch struct {
	fs      *Filesystem
	options SearchOptions
	limits  searchLimits
	out     *SearchResponse
	buffer  []byte
}

func (s *fileSearch) add(result SearchResult) {
	s.out.Results = append(s.out.Results, result)
	if len(s.out.Results) >= s.limits.results {
		s.out.truncate("results")
	}
}

func (s *fileSearch) walk(ctx context.Context, dir ufs.File, relative string, depth int) {
	for {
		if ctx.Err() != nil {
			s.out.truncate("time")
			return
		}
		names, err := dir.Readdirnames(128)
		for _, name := range names {
			if ctx.Err() != nil {
				s.out.truncate("time")
				return
			}
			if s.out.ScannedEntries >= s.limits.entries {
				s.out.truncate("entries")
				return
			}
			s.out.ScannedEntries++
			s.visit(ctx, dir, relative, name, depth)
			if s.out.Truncated {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				s.out.SkippedDirectories++
			}
			return
		}
	}
}

func (s *fileSearch) visit(ctx context.Context, dir ufs.File, relative, name string, depth int) {
	entry, err := s.fs.unixFS.Lstatat(int(dir.Fd()), name)
	if err != nil {
		s.out.SkippedFiles++
		return
	}
	entryPath := path.Join(relative, name)
	isDirectory := entry.IsDir()
	deniedPath := entryPath
	if isDirectory {
		deniedPath += "/"
	}
	if s.fs.IsIgnored(deniedPath) != nil || entry.Mode()&ufs.ModeSymlink != 0 || (!isDirectory && !entry.Mode().IsRegular()) {
		if isDirectory {
			s.out.SkippedDirectories++
		} else {
			s.out.SkippedFiles++
		}
		return
	}

	// A directory can match by name even if we cannot descend into it.
	if s.options.Mode == "name" {
		candidate := name
		if !s.options.CaseSensitive {
			candidate = strings.ToLower(candidate)
		}
		if strings.Contains(candidate, s.options.Query) {
			s.add(SearchResult{Path: "/" + entryPath, Name: name, IsFile: !isDirectory})
			if s.out.Truncated {
				return
			}
		}
	}

	if isDirectory {
		if depth >= s.limits.depth {
			s.out.SkippedDirectories++
			return
		}
		child, err := s.fs.unixFS.OpenFileat(int(dir.Fd()), name, ufs.O_RDONLY|ufs.O_DIRECTORY, 0)
		if err != nil {
			s.out.SkippedDirectories++
			return
		}
		defer child.Close()
		s.walk(ctx, child, entryPath, depth+1)
	} else if s.options.Mode == "content" {
		s.searchContent(ctx, dir, entryPath, name)
	}
}

func (s *fileSearch) searchContent(ctx context.Context, dir ufs.File, entryPath, name string) {
	content := s.readContent(ctx, dir, name)
	if s.out.Truncated {
		return
	}
	if content == nil || !searchableText(content) {
		s.out.SkippedFiles++
		return
	}
	s.out.ScannedFiles++
	line, preview, found := firstSearchLine(content, s.options.Query, s.options.CaseSensitive)
	if found {
		s.add(SearchResult{Path: "/" + entryPath, Name: name, IsFile: true, Line: line, Preview: preview})
	}
}

// readContent returns a view of the shared buffer, or nil for an unreadable or
// unsupported file. Empty files return a non-nil, zero-length view.
func (s *fileSearch) readContent(ctx context.Context, dir ufs.File, name string) []byte {
	if !searchableTextFile(name) {
		return nil
	}
	file, err := s.fs.openSearchFile(dir, name)
	if err != nil {
		return nil
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > s.limits.fileBytes {
		return nil
	}
	if info.Size() > s.limits.totalBytes-s.out.BytesRead {
		s.out.truncate("bytes")
		return nil
	}

	// Read only the size observed on the pinned descriptor. Concurrent appends
	// belong to the next search and cannot take us over the byte budget.
	content := s.buffer[:info.Size()]
	for n := 0; n < len(content); {
		if ctx.Err() != nil {
			s.out.truncate("time")
			return nil
		}
		count, err := file.Read(content[n:min(n+32768, len(content))])
		n += count
		s.out.BytesRead += int64(count)
		if err == io.EOF && n == len(content) {
			break
		}
		if err != nil || count == 0 {
			return nil
		}
	}
	return content
}

// UnixFS enforces O_NOFOLLOW relative to the pinned parent. O_NONBLOCK
// prevents waiting for a writer if a regular file was replaced by a FIFO.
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
