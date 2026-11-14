package filesystem

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
	"github.com/stretchr/testify/require"
)

func searchFixture(t testing.TB, denylist ...string) (*Filesystem, string) {
	t.Helper()
	config.Set(&config.Configuration{AuthenticationToken: "file-search-test", System: config.SystemConfiguration{DiskCheckInterval: 150}})
	root := t.TempDir()
	fs, err := New(root, 0, denylist)
	require.NoError(t, err)
	t.Cleanup(func() { fs.UnixFS().Close() })
	return fs, root
}

func searchWrite(t testing.TB, root, name, content string) {
	t.Helper()
	full := filepath.Join(root, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, []byte(content), 0o644))
}

func searchPaths(out SearchResponse) map[string]SearchResult {
	paths := make(map[string]SearchResult)
	for _, result := range out.Results {
		paths[result.Path] = result
	}
	return paths
}

func TestFileSearchNamesAreRecursiveScopedAndLiteral(t *testing.T) {
	fs, root := searchFixture(t)
	searchWrite(t, root, "plugins/Config[1]/CONFIG[1].yaml", "nothing")
	searchWrite(t, root, "outside/config[1].txt", "nothing")
	out, err := fs.Search(context.Background(), SearchOptions{Directory: "/plugins", Query: "config[1]"})
	require.NoError(t, err)
	require.False(t, out.Truncated)
	paths := searchPaths(out)
	require.Len(t, paths, 2)
	require.False(t, paths["/plugins/Config[1]"].IsFile)
	require.True(t, paths["/plugins/Config[1]/CONFIG[1].yaml"].IsFile)
	require.Zero(t, out.BytesRead, "name search must never read file contents")
	out, err = fs.Search(context.Background(), SearchOptions{Directory: "/plugins", Query: "config[1]", CaseSensitive: true})
	require.NoError(t, err)
	require.Empty(t, out.Results)
}

func TestFileSearchContentsSkipUnsafeUnsupportedAndLargeEntries(t *testing.T) {
	fs, root := searchFixture(t, "private/", "secret.yml")
	searchWrite(t, root, "plugins/settings.yml", "first\r\nCrème NEEDLE value\r\nneedle again\n")
	searchWrite(t, root, "server.properties", "motd=needle\n")
	searchWrite(t, root, ".env.production", "KEY=needle")
	searchWrite(t, root, "world/region/r.0.0.mca", "needle")
	searchWrite(t, root, "invalid.txt", "needle\xff")
	searchWrite(t, root, "binary.yml", "needle\x00")
	searchWrite(t, root, "control.txt", "needle\x01")
	searchWrite(t, root, "secret.yml", "needle")
	searchWrite(t, root, "private/config.yml", "needle")
	searchWrite(t, root, "large.log", strings.Repeat("n", (1<<20)+1))
	require.NoError(t, os.Symlink(filepath.Join(root, "plugins/settings.yml"), filepath.Join(root, "linked.yml")))
	require.NoError(t, os.Symlink(filepath.Join(root, "plugins"), filepath.Join(root, "linked-dir")))
	out, err := fs.Search(context.Background(), SearchOptions{Query: "needle", Mode: "content"})
	require.NoError(t, err)
	require.False(t, out.Truncated)
	paths := searchPaths(out)
	require.Len(t, paths, 3)
	require.Equal(t, 2, paths["/plugins/settings.yml"].Line)
	require.Equal(t, "Crème NEEDLE value", paths["/plugins/settings.yml"].Preview)
	require.Equal(t, 3, out.ScannedFiles)
	require.Equal(t, 8, out.SkippedFiles)
	require.Equal(t, 1, out.SkippedDirectories)
	require.Less(t, out.BytesRead, int64(1024))
}

func TestFileSearchContentOpenDoesNotBlockOnFifoSwap(t *testing.T) {
	fs, root := searchFixture(t)
	searchWrite(t, root, "config.txt", "needle")
	dir, err := fs.openSearchDirectory(context.Background(), ".")
	require.NoError(t, err)
	defer dir.Close()

	info, err := fs.unixFS.Lstatat(int(dir.Fd()), "config.txt")
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular())
	// Reproduce the path swap between the traversal's metadata check and open.
	fifo := filepath.Join(root, "replacement")
	require.NoError(t, unix.Mkfifo(fifo, 0o600))
	require.NoError(t, os.Rename(fifo, filepath.Join(root, "config.txt")))
	type openResult struct {
		file ufs.File
		err  error
	}
	opened := make(chan openResult, 1)
	go func() {
		file, err := fs.openSearchFile(dir, "config.txt")
		opened <- openResult{file, err}
	}()
	select {
	case result := <-opened:
		require.NoError(t, result.err)
		defer result.file.Close()
		info, err := result.file.Stat()
		require.NoError(t, err)
		require.False(t, info.Mode().IsRegular(), "the post-open type check must reject the swapped FIFO")
	case <-time.After(2 * time.Second):
		// Unblock a regressed blocking open so the test can fail cleanly.
		writer, err := os.OpenFile(filepath.Join(root, "config.txt"), os.O_WRONLY|unix.O_NONBLOCK, 0o600)
		if err == nil {
			_ = writer.Close()
		}
		select {
		case result := <-opened:
			if result.file != nil {
				_ = result.file.Close()
			}
		case <-time.After(2 * time.Second):
		}
		t.Fatal("a FIFO swap must not block the search's descriptor open")
	}
}

func TestFileSearchRejectsSymlinkRootsAndDeniedAncestors(t *testing.T) {
	fs, root := searchFixture(t, "private/")
	searchWrite(t, root, "real/child/file.txt", "needle")
	searchWrite(t, root, "private/child/file.txt", "needle")
	require.NoError(t, os.Symlink(filepath.Join(root, "real"), filepath.Join(root, "link")))
	for _, directory := range []string{"/link", "/link/child", "/private/child", "/missing", "../../outside"} {
		_, err := fs.Search(context.Background(), SearchOptions{Directory: directory, Query: "needle", Mode: "content"})
		require.ErrorIs(t, err, ErrInvalidSearch, directory)
	}
}

func TestFileSearchValidationBusyAndCancellation(t *testing.T) {
	fs, _ := searchFixture(t)
	for _, options := range []SearchOptions{{Query: ""}, {Query: "x", Mode: "regex"}, {Query: "a\nb"}, {Query: "a\x00b"}, {Query: strings.Repeat("a", 257)}, {Query: "\xff"}} {
		_, err := fs.Search(context.Background(), options)
		require.ErrorIs(t, err, ErrInvalidSearch)
	}
	fs.searchRunning.Store(true)
	_, err := fs.Search(context.Background(), SearchOptions{Query: "needle"})
	require.ErrorIs(t, err, ErrSearchBusy)
	fs.searchRunning.Store(false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = fs.Search(ctx, SearchOptions{Query: "needle"})
	require.True(t, errors.Is(err, context.Canceled))
	require.False(t, fs.searchRunning.Load(), "cancelled search must release admission")
}

func TestFileSearchLimitsReturnTruthfulPartialResults(t *testing.T) {
	for _, reason := range []string{"results", "entries", "bytes", "time"} {
		t.Run(reason, func(t *testing.T) {
			fs, root := searchFixture(t)
			searchWrite(t, root, "needle-a.txt", "needle")
			searchWrite(t, root, "needle-b.txt", "needle")
			limits := defaultSearchLimits
			options := SearchOptions{Query: "needle"}
			switch reason {
			case "results":
				limits.results = 1
			case "entries":
				limits.entries = 1
			case "bytes":
				limits.totalBytes = 6
				options.Mode = "content"
			case "time":
				limits.duration = time.Nanosecond
			}
			out, err := fs.search(context.Background(), options, limits)
			require.NoError(t, err)
			require.True(t, out.Truncated)
			require.NotNil(t, out.Reason)
			require.Equal(t, reason, *out.Reason)
			if reason == "bytes" {
				require.Equal(t, int64(6), out.BytesRead)
				require.Len(t, out.Results, 1, "a full file ending exactly at the budget is still searched")
			}
		})
	}
}

func TestFileSearchDepthLimitAndBoundedUnicodePreview(t *testing.T) {
	fs, root := searchFixture(t)
	searchWrite(t, root, "deep/nested/config.yml", "needle")
	searchWrite(t, root, "unicode.txt", strings.Repeat("日", 400)+"İNEEDLE"+strings.Repeat("本", 400))
	limits := defaultSearchLimits
	limits.depth = 1
	out, err := fs.search(context.Background(), SearchOptions{Query: "ineedle", Mode: "content"}, limits)
	require.NoError(t, err)
	require.Equal(t, 1, out.SkippedDirectories)
	require.Len(t, out.Results, 1)
	require.True(t, utf8.ValidString(out.Results[0].Preview))
	require.LessOrEqual(t, utf8.RuneCountInString(out.Results[0].Preview), 242)
	require.Contains(t, out.Results[0].Preview, "İNEEDLE")
}

func TestFileSearchAcceptsExactFileSizeLimit(t *testing.T) {
	fs, root := searchFixture(t)
	searchWrite(t, root, "exact.log", strings.Repeat("x", (1<<20)-6)+"needle")
	out, err := fs.Search(context.Background(), SearchOptions{Query: "needle", Mode: "content"})
	require.NoError(t, err)
	require.False(t, out.Truncated)
	require.Len(t, out.Results, 1)
	require.Equal(t, int64(1<<20), out.BytesRead)
	require.Contains(t, out.Results[0].Preview, "needle")
}

func BenchmarkFileSearchMinecraftTree(b *testing.B) {
	fs, root := searchFixture(b)
	for i := 0; i < 4000; i++ {
		searchWrite(b, root, fmt.Sprintf("world/region/r.%d.mca", i), "binary world data")
	}
	configContent := strings.Repeat("enabled: true\n", (128*1024)/len("enabled: true\n")+1)[:128*1024]
	for i := 0; i < 500; i++ {
		searchWrite(b, root, fmt.Sprintf("plugins/plugin-%d/config.yml", i), configContent)
	}
	for _, mode := range []string{"name", "content"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			if mode == "content" {
				b.SetBytes(500 * 128 * 1024)
			}
			b.ResetTimer()
			for b.Loop() {
				out, err := fs.Search(context.Background(), SearchOptions{Query: "missing-value", Mode: mode})
				if err != nil || out.Truncated {
					b.Fatalf("incomplete scan: %+v, %v", out, err)
				}
			}
		})
	}
}
