package filesystem

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"os"
	"testing"

	. "github.com/franela/goblin"
)

// Given an archive named test.{ext}, with the following file structure:
//
//	test/
//	|──inside/
//	|────finside.txt
//	|──outside.txt
//
// this test will ensure that it's being decompressed as expected
func TestFilesystem_DecompressFile(t *testing.T) {
	g := Goblin(t)
	fs, rfs := NewFs()

	g.Describe("Decompress", func() {
		for _, ext := range []string{"zip", "rar", "tar", "tar.gz"} {
			g.It("can decompress a "+ext, func() {
				// copy the file to the new FS
				c, err := os.ReadFile("./testdata/test." + ext)
				g.Assert(err).IsNil()
				err = rfs.CreateServerFile("./test."+ext, c)
				g.Assert(err).IsNil()

				// decompress
				err = fs.DecompressFile(context.Background(), "/", "test."+ext)
				g.Assert(err).IsNil()

				// make sure everything is where it is supposed to be
				_, err = rfs.StatServerFile("test/outside.txt")
				g.Assert(err).IsNil()

				st, err := rfs.StatServerFile("test/inside")
				g.Assert(err).IsNil()
				g.Assert(st.IsDir()).IsTrue()

				_, err = rfs.StatServerFile("test/inside/finside.txt")
				g.Assert(err).IsNil()
				g.Assert(st.IsDir()).IsTrue()
			})
		}

		g.AfterEach(func() {
			_ = fs.TruncateRootDirectory()
		})
	})
}

// tarGzWithEmptyDir builds an in-memory .tar.gz containing a regular file as
// well as a directory that has no entries beneath it.
func tarGzWithEmptyDir() []byte {
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)

	// A directory with no children. Without explicit handling this entry is the
	// one that previously got dropped during extraction.
	_ = tw.WriteHeader(&tar.Header{
		Name:     "emptydir/",
		Typeflag: tar.TypeDir,
		Mode:     0o755,
	})

	// A regular file so the archive isn't trivially empty.
	contents := []byte("hello")
	_ = tw.WriteHeader(&tar.Header{
		Name:     "withfile/keep.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(contents)),
	})
	_, _ = tw.Write(contents)

	_ = tw.Close()
	_ = gz.Close()
	return buf.Bytes()
}

// Ensures that an empty directory inside an archive is preserved when the
// archive is decompressed, rather than being silently dropped.
//
// @see https://github.com/pterodactyl/wings/pull/325
func TestFilesystem_DecompressFileEmptyDirectory(t *testing.T) {
	g := Goblin(t)
	fs, rfs := NewFs()

	g.Describe("Decompress", func() {
		g.It("preserves empty directories", func() {
			err := rfs.CreateServerFile("./empty.tar.gz", tarGzWithEmptyDir())
			g.Assert(err).IsNil()

			err = fs.DecompressFile(context.Background(), "/", "empty.tar.gz")
			g.Assert(err).IsNil()

			// The empty directory must survive extraction.
			st, err := rfs.StatServerFile("emptydir")
			g.Assert(err).IsNil()
			g.Assert(st.IsDir()).IsTrue()

			// Sanity check that the regular file came through too.
			_, err = rfs.StatServerFile("withfile/keep.txt")
			g.Assert(err).IsNil()
		})

		g.AfterEach(func() {
			_ = fs.TruncateRootDirectory()
		})
	})
}
