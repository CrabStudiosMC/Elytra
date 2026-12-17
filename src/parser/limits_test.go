package parser

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/pyrohost/elytra/src/internal/ufs"
	"github.com/stretchr/testify/require"
)

func configurationTestFile(t *testing.T, contents string) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func configurationContents(t *testing.T, f *os.File) string {
	t.Helper()
	data, err := os.ReadFile(f.Name())
	require.NoError(t, err)
	return string(data)
}

func TestConfigurationFileRequiresNonNullFields(t *testing.T) {
	for _, key := range []string{"file", "parser", "replace"} {
		for _, absent := range []bool{true, false} {
			fields := map[string]interface{}{"file": "config", "parser": "file", "replace": []interface{}{}}
			if absent {
				delete(fields, key)
			} else {
				fields[key] = nil
			}
			data, err := json.Marshal(fields)
			require.NoError(t, err)
			var cf ConfigurationFile
			require.Error(t, json.Unmarshal(data, &cf), string(data))
		}
	}
	var cf ConfigurationFile
	require.NoError(t, json.Unmarshal([]byte(`{"file":"config","parser":"file","replace":[]}`), &cf))
	require.Error(t, json.Unmarshal([]byte(`{"file":"config","parser":"file","replace":[{"match":"k","replace_with":"\z"}]}`), &cf))
}

func TestParseRefusesOversizedFileBeforeReading(t *testing.T) {
	f := configurationTestFile(t, "original")
	require.NoError(t, f.Truncate(maxConfigFileSize+1))
	cf := ConfigurationFile{Parser: File}
	require.Error(t, cf.Parse(f))
	info, err := f.Stat()
	require.NoError(t, err)
	require.EqualValues(t, maxConfigFileSize+1, info.Size())
	var prefix [8]byte
	_, err = f.ReadAt(prefix[:], 0)
	require.NoError(t, err)
	require.Equal(t, "original", string(prefix[:]))
}

type growingConfigurationFile struct {
	ufs.File
	reader io.Reader
}

func (f growingConfigurationFile) Read(p []byte) (int, error) { return f.reader.Read(p) }

type repeatedByteReader byte

func (r repeatedByteReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(r)
	}
	return len(p), nil
}

func TestReadLimitRejectsFileGrowthWithoutRewritingPrefix(t *testing.T) {
	f := configurationTestFile(t, "original")
	growing := growingConfigurationFile{File: f, reader: io.LimitReader(repeatedByteReader('x'), maxConfigFileSize+1)}
	cf := ConfigurationFile{}
	require.Error(t, cf.parseTextFile(growing))
	require.Equal(t, "original", configurationContents(t, f))
}

func TestTextParserPreservesLongLines(t *testing.T) {
	content := strings.Repeat("a", 128*1024) + "\nkey=old\n"
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement("key=", "", "key=new")}}
	require.NoError(t, cf.parseTextFile(f))
	require.Equal(t, strings.Replace(content, "key=old", "key=new", 1), configurationContents(t, f))
}

func TestTextOutputLimitPreservesOriginal(t *testing.T) {
	content := strings.Repeat("key\n", 1025)
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement("key", "", strings.Repeat("x", 64*1024))}}
	require.Error(t, cf.parseTextFile(f))
	require.Equal(t, content, configurationContents(t, f))
}

func TestRegexpExpansionBudgetRejectsBeforeRewriting(t *testing.T) {
	content := `{"key":"` + strings.Repeat("a", 1024*1024) + `"}`
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement("key", "regex:a", strings.Repeat("x", 128))}}
	require.Error(t, cf.parseJsonFile(f))
	require.Equal(t, content, configurationContents(t, f))

	// A capture repeated by a single replacement must also be checked before
	// its bytes are appended, rather than only counting replacement literals.
	_, err := replaceRegexpBounded(regexp.MustCompile(`(a+)`), strings.Repeat("a", 1024*1024), strings.Repeat("$1", 65))
	require.Error(t, err)
}

func TestXMLLimitsPreserveOriginal(t *testing.T) {
	for name, content := range map[string]string{
		"depth":       strings.Repeat("<a>", 10000) + strings.Repeat("</a>", 10000),
		"indentation": strings.Repeat("<a>", 500) + strings.Repeat("<b/>", 70000) + strings.Repeat("</a>", 500),
		"second root": "<first/>" + strings.Repeat("<a>", 500) + strings.Repeat("<b/>", 70000) + strings.Repeat("</a>", 500),
	} {
		t.Run(name, func(t *testing.T) {
			f := configurationTestFile(t, content)
			cf := ConfigurationFile{}
			require.Error(t, cf.parseXmlFile(f))
			require.Equal(t, content, configurationContents(t, f))
		})
	}
	t.Run("replacement depth", func(t *testing.T) {
		f := configurationTestFile(t, "<a/>")
		cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement(strings.Repeat("a.", maxXMLDepth)+"a", "", "value")}}
		require.Error(t, cf.parseXmlFile(f))
		require.Equal(t, "<a/>", configurationContents(t, f))
	})
}

func TestJSONOutputBudgetIncludesEscapingAndIndentation(t *testing.T) {
	value := map[string]interface{}{
		"escaped<key>": []interface{}{nil, true, 1.25, "<>&\x00\n\u2028\u2029\xff\"\\"},
	}
	size := 0
	require.NoError(t, checkJSONOutputBudget(value, 0, &size))
	encoded, err := json.MarshalIndent(value, "", "    ")
	require.NoError(t, err)
	require.GreaterOrEqual(t, size, len(encoded))

	// Shared values from a wildcard replacement cost little in the tree but
	// must be counted separately in the serialised output.
	large := strings.Repeat("x", 1024*1024)
	values := make([]interface{}, 65)
	for i := range values {
		values[i] = large
	}
	size = 0
	require.Error(t, checkJSONOutputBudget(values, 0, &size))
}

func TestJSONIndentationLimitPreservesOriginal(t *testing.T) {
	content := strings.Repeat(`{"a":`, 5000) + `null` + strings.Repeat("}", 5000)
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{}
	require.Error(t, cf.parseJsonFile(f))
	require.Equal(t, content, configurationContents(t, f))
}

func TestYAMLAliasExpansionLimitPreservesOriginal(t *testing.T) {
	content := "seed: &seed " + strings.Repeat("x", 1024*1024) + "\nitems: [" + strings.Repeat("*seed, ", 128) + "]\n"
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{}
	require.Error(t, cf.parseYamlFile(f))
	require.Equal(t, content, configurationContents(t, f))

	f = configurationTestFile(t, "seed: &seed value\nitems: [*seed, *seed]\n")
	require.NoError(t, cf.parseYamlFile(f))
	require.Contains(t, configurationContents(t, f), "- value")
}

func TestXMLLegacyEncodingDeclarationStillParses(t *testing.T) {
	f := configurationTestFile(t, `<?xml version="1.0" encoding="ISO-8859-1"?><root><key>old</key></root>`)
	cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement("root.key", "", "new")}}
	require.NoError(t, cf.parseXmlFile(f))
	require.Contains(t, configurationContents(t, f), "<key>new</key>")
}

type quotaConfigurationFile struct {
	*os.File
	denied bool
	called bool
}

func (f *quotaConfigurationFile) Rewrite(data []byte) error {
	f.called = true
	if f.denied {
		return errors.New("quota exceeded")
	}
	return rewrite(f.File, data)
}

func TestEveryParserUsesQuotaAwareRewrite(t *testing.T) {
	for _, test := range []struct {
		name, content, match, expected string
		parse                          func(*ConfigurationFile, ufs.File) error
	}{
		{"text", "key=old\n", "key", "new\n", (*ConfigurationFile).parseTextFile},
		{"properties", "key=old\n", "key", "key=new", (*ConfigurationFile).parsePropertiesFile},
		{"json", `{"key":"old"}`, "key", `"key": "new"`, (*ConfigurationFile).parseJsonFile},
		{"yaml", "key: old\n", "key", "key: new", (*ConfigurationFile).parseYamlFile},
		{"ini", "key=old\n", "key", "new", (*ConfigurationFile).parseIniFile},
		{"xml", "<root><key>old</key></root>", "root.key", "<key>new</key>", (*ConfigurationFile).parseXmlFile},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, denied := range []bool{true, false} {
				f := &quotaConfigurationFile{File: configurationTestFile(t, test.content), denied: denied}
				cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{stringReplacement(test.match, "", "new")}}
				err := test.parse(&cf, f)
				require.True(t, f.called)
				if denied {
					require.Error(t, err)
					require.Equal(t, test.content, configurationContents(t, f.File))
				} else {
					require.NoError(t, err)
					require.Contains(t, configurationContents(t, f.File), test.expected)
				}
			}
		})
	}
}
