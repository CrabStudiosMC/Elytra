package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	elytraconfig "github.com/pyrohost/elytra/src/config"
)

type backupArchiveWriterFunc func([]byte) (int, error)

func (f backupArchiveWriterFunc) Write(p []byte) (int, error) { return f(p) }

// Count only pgzip's result consumers: unrelated background goroutines must not
// make the disconnect regression flaky.
func backupArchiveCompressorCount() int {
	stack := make([]byte, 64*1024)
	for {
		n := runtime.Stack(stack, true)
		if n < len(stack) {
			return bytes.Count(stack[:n], []byte("github.com/klauspost/pgzip.(*Writer).Write.func1"))
		}
		stack = make([]byte, 2*len(stack))
	}
}

func assertArchiveInterruptedWithoutCompressorLeak(t *testing.T, cancelDownload bool) {
	t.Helper()
	setDownloadTempDirectory(t)
	source := t.TempDir()
	// Exceed several parallel compression blocks so failure occurs after the
	// gzip header has been written and the compressor has started.
	require.NoError(t, os.WriteFile(filepath.Join(source, "large.bin"), make([]byte, 16<<20), 0o600))
	initialCompressors := backupArchiveCompressorCount()
	defer func() {
		require.Eventually(t, func() bool {
			return backupArchiveCompressorCount() <= initialCompressors
		}, 3*time.Second, 10*time.Millisecond, "interrupted archive retained a compression goroutine")
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writeErr := io.ErrClosedPipe
	if cancelDownload {
		writeErr = context.Canceled
	}
	var writes atomic.Int32
	writer := backupArchiveWriterFunc(func(p []byte) (int, error) {
		if writes.Add(1) == 1 {
			return len(p), nil
		}
		if cancelDownload {
			cancel()
		}
		return 0, writeErr
	})
	result := make(chan error, 1)
	go func() { result <- createTarGzArchive(ctx, source, writer) }()
	select {
	case err := <-result:
		require.ErrorIs(t, err, writeErr)
	case <-time.After(5 * time.Second):
		t.Fatal("interrupted backup archive did not return")
	}
	require.GreaterOrEqual(t, writes.Load(), int32(2))
}

func TestCreateTarGzArchiveDisconnectReleasesCompressors(t *testing.T) {
	assertArchiveInterruptedWithoutCompressorLeak(t, false)
}

func TestCreateTarGzArchiveCancellationReleasesCompressors(t *testing.T) {
	assertArchiveInterruptedWithoutCompressorLeak(t, true)
}

func TestCreateTarGzArchivePreservesCompressionLevels(t *testing.T) {
	for _, level := range []string{"none", "best_speed", "best_compression", ""} {
		t.Run(level, func(t *testing.T) {
			setDownloadTempDirectory(t)
			configuration := elytraconfig.Get()
			configuration.System.Backups.CompressionLevel = level
			elytraconfig.Set(configuration)
			source := t.TempDir()
			content := bytes.Repeat([]byte("backup content\x00\xfe\xff"), 1<<17)
			require.NoError(t, os.WriteFile(filepath.Join(source, "data.bin"), content, 0o600))
			var archive bytes.Buffer
			require.NoError(t, createTarGzArchive(context.Background(), source, &archive))
			reader, err := gzip.NewReader(&archive)
			require.NoError(t, err)
			defer reader.Close()
			tarReader := tar.NewReader(reader)
			header, err := tarReader.Next()
			require.NoError(t, err)
			require.Equal(t, "data.bin", header.Name)
			got, err := io.ReadAll(tarReader)
			require.NoError(t, err)
			require.Equal(t, content, got)
			_, err = tarReader.Next()
			require.ErrorIs(t, err, io.EOF)
			_, err = io.Copy(io.Discard, reader)
			require.NoError(t, err, "gzip checksum must remain valid")
		})
	}
}
