package parser

import (
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/buger/jsonparser"
	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

// xmlReplacement builds a ConfigurationFileReplacement whose replace_with is a
// plain string value, used to drive parseXmlFile in these tests.
func xmlReplacement(match, replaceWith string) ConfigurationFileReplacement {
	return ConfigurationFileReplacement{
		Match: match,
		ReplaceWith: ReplaceValue{
			value:     []byte(replaceWith),
			valueType: jsonparser.String,
		},
	}
}

// TestParseXmlFileMalformedPathDoesNotPanic is the regression test for the F2
// crash bug. The match path is supplied by the (attacker-influenced) Panel egg
// configuration. etree's string-based FindElement/FindElements helpers compile
// the path with MustCompilePath, which panics on a malformed filter. Parsing
// such a configuration must not crash the daemon: malformed replacements are
// skipped while well-formed ones in the same set are still applied.
func TestParseXmlFileMalformedPathDoesNotPanic(t *testing.T) {
	// Parse() reads the global daemon configuration; config.Get() panics if no
	// configuration has been set, so make this test self-contained.
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	if err != nil {
		t.Fatalf("failed to build config: %v", err)
	}
	// A non-empty token is required: config.Set builds an HMAC JWT algorithm and
	// panics on an empty key.
	cfg.AuthenticationToken = "test-token"
	config.Set(cfg)

	malformedMatches := []string{
		"Root.Property[",          // unterminated filter
		"Foo[@x=]",                // empty attribute value
		"Root.Property['mismatch", // mismatched quotes
		"Root.Property[@a='b'",    // unterminated predicate with quotes
		// A dot inside a quoted predicate. The slash-joined full path
		// ("./Root/Property['a/b']") compiles cleanly and so passes the
		// joined-path CompilePath guard, but the structure-creation loop splits
		// Match on "." and calls FindElement("Property['a"), which previously
		// panicked the daemon via MustCompilePath.
		"Root.Property['a.b']",
	}

	for _, m := range malformedMatches {
		t.Run(m, func(t *testing.T) {
			root := t.TempDir()
			fs, err := ufs.NewUnixFS(root, true)
			if err != nil {
				t.Fatalf("failed to create ufs: %v", err)
			}
			defer fs.Close()

			file, err := fs.Touch("config.xml", ufs.O_RDWR|ufs.O_CREATE, 0o644)
			if err != nil {
				t.Fatalf("failed to create file: %v", err)
			}
			defer file.Close()

			if _, err := file.Write([]byte("<Root><Good>old</Good></Root>")); err != nil {
				t.Fatalf("failed to seed xml: %v", err)
			}
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				t.Fatalf("failed to seek: %v", err)
			}

			cf := ConfigurationFile{
				FileName: "config.xml",
				Parser:   Xml,
				Replace: []ConfigurationFileReplacement{
					// A malformed, attacker-influenced match path that previously
					// panicked the daemon via MustCompilePath.
					xmlReplacement(m, "boom"),
					// A well-formed replacement that must still be applied.
					xmlReplacement("Root.Good", "new"),
				},
			}

			// This call must not panic. Before the fix it crashed the daemon.
			if err := cf.Parse(file); err != nil {
				t.Fatalf("Parse returned error: %v", err)
			}

			if _, err := file.Seek(0, io.SeekStart); err != nil {
				t.Fatalf("failed to seek after parse: %v", err)
			}
			out, err := io.ReadAll(file)
			if err != nil {
				t.Fatalf("failed to read result: %v", err)
			}

			// The valid replacement in the same set must still have taken effect,
			// proving the malformed one was skipped (not aborting the whole run).
			if !strings.Contains(string(out), "<Good>new</Good>") {
				t.Errorf("expected the well-formed replacement to be applied, got: %s", out)
			}
		})
	}
}
