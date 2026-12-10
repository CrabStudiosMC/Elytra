package parser

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBoundedRegexpPreservesExpansionSyntax(t *testing.T) {
	for _, pattern := range []string{`a`, `(a)(b?)`, `(?P<word>a+)|(?P<word>b+)`, `^|$`, ``, `\ba|a(b?)`, `(?P<01>a)`} {
		for _, source := range []string{"", "a", "ab ca bb aa", "§a中"} {
			for _, template := range []string{"literal", "$0", "$1-$2", "${word}/$word", "$01", "${01}", "$$${word}", "$-x", "${broken", "$999999999999", "$1suffix", "$"} {
				re := regexp.MustCompile(pattern)
				got, err := replaceRegexpBounded(re, source, template)
				require.NoError(t, err)
				require.Equal(t, re.ReplaceAllString(source, template), got, "%s / %q / %q", pattern, source, template)
			}
		}
	}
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
