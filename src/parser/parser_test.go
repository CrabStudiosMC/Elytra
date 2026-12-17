package parser

import (
	"crypto/rand"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/Jeffail/gabs/v2"
	"github.com/buger/jsonparser"
	"github.com/stretchr/testify/require"

	"github.com/pyrohost/elytra/src/config"
)

func stringReplacement(match, ifValue, value string) ConfigurationFileReplacement {
	return ConfigurationFileReplacement{
		Match: match, IfValue: ifValue,
		ReplaceWith: ReplaceValue{value: []byte(value), valueType: jsonparser.String},
	}
}

func TestConditionalReplacement(t *testing.T) {
	for _, tt := range []struct {
		name, input, condition, replacement, want string
		wantErr                                   error
	}{
		{"matching value", `{"server":{"mode":"old"}}`, "old", "new", "new", nil},
		{"different value", `{"server":{"mode":"current"}}`, "old", "new", "current", nil},
		{"missing path", `{"server":{}}`, "old", "new", "new", nil},
		{"missing regex path", `{"server":{}}`, "regex:^(.+)$", "prefixed-$1", "", gabs.ErrNotFound},
		{"matching regex", `{"server":{"mode":"127.0.0.1"}}`, `regex:^127\.0\.0\.1$`, "0.0.0.0", "0.0.0.0", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			doc, err := gabs.ParseJSON([]byte(tt.input))
			require.NoError(t, err)
			r := stringReplacement("server.mode", tt.condition, tt.replacement)
			err = r.SetAtPathway(doc, r.Match, tt.replacement)
			require.ErrorIs(t, err, tt.wantErr)
			if err == nil {
				require.Equal(t, tt.want, doc.Path(r.Match).Data())
			}
		})
	}
}

func TestGetKeyValueCoercion(t *testing.T) {
	for _, tt := range []struct {
		kind  jsonparser.ValueType
		input string
		want  any
	}{
		{jsonparser.Number, "9223372036854775807", int64(9223372036854775807)},
		{jsonparser.Number, "3.14159", 3.14159},
		{jsonparser.Number, "Infinity", "Infinity"},
		{jsonparser.String, "1.0", "1.0"},
		{jsonparser.String, "Infinity", "Infinity"},
		{jsonparser.String, "1_000", "1_000"},
		{jsonparser.String, "hello", "hello"},
		{jsonparser.Boolean, "true", true},
	} {
		r := ConfigurationFileReplacement{ReplaceWith: ReplaceValue{valueType: tt.kind}}
		require.Equal(t, tt.want, r.getKeyValue(tt.input), "%v %q", tt.kind, tt.input)
	}
}

func TestPlaceholdersResolveIndependently(t *testing.T) {
	cf := ConfigurationFile{configuration: []byte(`{"docker":{"interface":"172.18.0.1"},"allocations":{"default":{"port":25565}}}`)}
	for input, want := range map[string]string{
		"{{config.docker.interface}}:{{config.allocations.default.port}}": "172.18.0.1:25565",
		"{{config.docker.interface}}:{{config.missing.key}}":              "172.18.0.1:{{config.missing.key}}",
	} {
		got, err := cf.LookupConfigurationValue(stringReplacement("", "", input))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func setParserConfig(t *testing.T) {
	t.Helper()
	cfg, err := config.NewAtPath(filepath.Join(t.TempDir(), "config.yml"))
	require.NoError(t, err)
	cfg.AuthenticationToken = rand.Text()
	cfg.AuthenticationTokenId = rand.Text()
	cfg.Docker.Network.Interface = "172.18.0.1"
	cfg.Docker.Registries = map[string]config.RegistryConfiguration{
		"registry.example": {Username: rand.Text(), Password: rand.Text()},
	}
	config.Set(cfg)
}

// GHSA-pfvc-3p5h-x7h6. Inspect the context Parse actually makes available to eggs.
func TestParseExposesOnlyAllowlistedConfig(t *testing.T) {
	setParserConfig(t)
	cf := ConfigurationFile{Parser: File}
	require.NoError(t, cf.Parse(configurationTestFile(t, "")))
	require.JSONEq(t, `{"docker":{"interface":"172.18.0.1","network":{"interface":"172.18.0.1"}}}`, string(cf.configuration))
	for input, want := range map[string]string{
		"{{config.token}}":            "{{config.token}}",
		"{{config.docker.interface}}": "172.18.0.1",
	} {
		got, err := cf.LookupConfigurationValue(stringReplacement("", "", input))
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestParseXmlFileMalformedPathDoesNotPanic(t *testing.T) {
	setParserConfig(t)
	for _, path := range []string{
		"Root.Property[",
		"Foo[@x=]",
		"Root.Property['mismatch",
		"Root.Property[@a='b'",
		// The full path compiles, but splitting on the quoted dot used to panic.
		"Root.Property['a.b']",
	} {
		t.Run(path, func(t *testing.T) {
			file := configurationTestFile(t, "<Root><Good>old</Good></Root>")
			cf := ConfigurationFile{Parser: Xml, Replace: []ConfigurationFileReplacement{
				stringReplacement(path, "", "boom"),
				stringReplacement("Root.Good", "", "new"),
			}}
			require.NoError(t, cf.Parse(file))
			require.Contains(t, configurationContents(t, file), "<Good>new</Good>")
		})
	}
}

func TestBoundedRegexpPreservesExpansionSyntax(t *testing.T) {
	for _, pattern := range []string{`a`, `(a)(b?)`, `(?P<word>a+)|(?P<word>b+)`, `^|$`, ``, `\ba|a(b?)`, `(?P<01>a)`} {
		re := regexp.MustCompile(pattern)
		for _, source := range []string{"", "a", "ab ca bb aa", "§a中"} {
			for _, template := range []string{"literal", "$0", "$1-$2", "${word}/$word", "$01", "${01}", "$$${word}", "$-x", "${broken", "$999999999999", "$1suffix", "$"} {
				got, err := replaceRegexpBounded(re, source, template)
				require.NoError(t, err)
				require.Equal(t, re.ReplaceAllString(source, template), got, "%s / %q / %q", pattern, source, template)
			}
		}
	}
}

func TestPropertiesReferencesRemainLiteral(t *testing.T) {
	t.Setenv("ELYTRA_PARSER_TEST_SECRET", "private-daemon-value")
	content := "base=" + strings.Repeat("x", 1024*1024) + "\nexpanded=" + strings.Repeat("${base}", 65) + "\nsecret=${ELYTRA_PARSER_TEST_SECRET}\n"
	f := configurationTestFile(t, content)
	cf := ConfigurationFile{Replace: []ConfigurationFileReplacement{
		stringReplacement("normal", "", "new"),
		stringReplacement("replacement", "", "${ELYTRA_PARSER_TEST_SECRET}"),
	}}
	require.NoError(t, cf.parsePropertiesFile(f))
	got := configurationContents(t, f)
	require.Contains(t, got, "expanded="+strings.Repeat("${base}", 65))
	require.Contains(t, got, "secret=${ELYTRA_PARSER_TEST_SECRET}")
	require.Contains(t, got, "replacement=${ELYTRA_PARSER_TEST_SECRET}")
	require.NotContains(t, got, "private-daemon-value")
	require.Contains(t, got, "normal=new")
}
