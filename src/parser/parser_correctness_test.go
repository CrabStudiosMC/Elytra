package parser

import (
	"encoding/json"
	"testing"

	"github.com/Jeffail/gabs/v2"
	"github.com/buger/jsonparser"
)

// stringReplacement builds a ConfigurationFileReplacement whose replace_with is a
// plain string value (the common case for these tests).
func stringReplacement(match, ifValue, replaceWith string) ConfigurationFileReplacement {
	return ConfigurationFileReplacement{
		Match:   match,
		IfValue: ifValue,
		ReplaceWith: ReplaceValue{
			value:     []byte(replaceWith),
			valueType: jsonparser.String,
		},
	}
}

// TestIfValueConditionalReplaceChecksPathValue is the regression test for FIX 2.
// if_value must compare the CURRENT value located at the match path (not the
// whole document) before overwriting it.
func TestIfValueConditionalReplaceChecksPathValue(t *testing.T) {
	t.Run("replaces when the path value matches if_value", func(t *testing.T) {
		c, err := gabs.ParseJSON([]byte(`{"server":{"mode":"old"}}`))
		if err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}

		cfr := stringReplacement("server.mode", "old", "new")
		if err := cfr.SetAtPathway(c, cfr.Match, "new"); err != nil {
			t.Fatalf("SetAtPathway returned error: %v", err)
		}

		if got := c.Path("server.mode").Data(); got != "new" {
			t.Errorf("expected value to be replaced with \"new\", got %v", got)
		}
	})

	t.Run("does not replace when the path value differs from if_value", func(t *testing.T) {
		c, err := gabs.ParseJSON([]byte(`{"server":{"mode":"current"}}`))
		if err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}

		cfr := stringReplacement("server.mode", "old", "new")
		if err := cfr.SetAtPathway(c, cfr.Match, "new"); err != nil {
			t.Fatalf("SetAtPathway returned error: %v", err)
		}

		// The current value ("current") does not equal if_value ("old"), so the
		// replacement must be skipped and the existing value preserved.
		if got := c.Path("server.mode").Data(); got != "current" {
			t.Errorf("expected value to remain \"current\", got %v", got)
		}
	})

	t.Run("sets the value when the path does not exist", func(t *testing.T) {
		c, err := gabs.ParseJSON([]byte(`{"server":{}}`))
		if err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}

		cfr := stringReplacement("server.mode", "old", "new")
		if err := cfr.SetAtPathway(c, cfr.Match, "new"); err != nil {
			t.Fatalf("SetAtPathway returned error: %v", err)
		}

		// The path did not exist so the guard falls through and sets the value.
		if got := c.Path("server.mode").Data(); got != "new" {
			t.Errorf("expected missing path to be set to \"new\", got %v", got)
		}
	})
}

// TestRegexIfValueRequiresExistingValue is the regression test for FIX 3. A
// regex if_value replacement requires an existing value at the path; if the path
// is missing it must return gabs.ErrNotFound, and if present it must perform the
// regex replacement.
func TestRegexIfValueRequiresExistingValue(t *testing.T) {
	t.Run("returns ErrNotFound when path is missing", func(t *testing.T) {
		c, err := gabs.ParseJSON([]byte(`{"server":{}}`))
		if err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}

		cfr := stringReplacement("server.address", "regex:^(.+)$", "prefixed-$1")
		err = cfr.SetAtPathway(c, cfr.Match, "prefixed-$1")
		if err != gabs.ErrNotFound {
			t.Fatalf("expected gabs.ErrNotFound for missing path, got %v", err)
		}
	})

	t.Run("performs the regex replacement when the path exists", func(t *testing.T) {
		c, err := gabs.ParseJSON([]byte(`{"server":{"address":"127.0.0.1"}}`))
		if err != nil {
			t.Fatalf("failed to parse json: %v", err)
		}

		cfr := stringReplacement("server.address", "regex:^127\\.0\\.0\\.1$", "0.0.0.0")
		if err := cfr.SetAtPathway(c, cfr.Match, "0.0.0.0"); err != nil {
			t.Fatalf("SetAtPathway returned error: %v", err)
		}

		if got := c.Path("server.address").Data(); got != "0.0.0.0" {
			t.Errorf("expected address to be replaced with \"0.0.0.0\", got %v", got)
		}
	})
}

// TestMultipleDistinctPlaceholdersResolveIndependently is the regression test for
// FIX 4. Two different {{config.x}} placeholders in a single value must each
// resolve against their own dot-path.
func TestMultipleDistinctPlaceholdersResolveIndependently(t *testing.T) {
	configuration, err := json.Marshal(map[string]interface{}{
		"docker": map[string]interface{}{
			"interface": "172.18.0.1",
		},
		"allocations": map[string]interface{}{
			"default": map[string]interface{}{
				"port": 25565,
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to marshal configuration: %v", err)
	}

	f := &ConfigurationFile{configuration: configuration}

	cfr := ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{
			value:     []byte("{{config.docker.interface}}:{{config.allocations.default.port}}"),
			valueType: jsonparser.String,
		},
	}

	got, err := f.LookupConfigurationValue(cfr)
	if err != nil {
		t.Fatalf("LookupConfigurationValue returned error: %v", err)
	}

	if want := "172.18.0.1:25565"; got != want {
		t.Errorf("expected %q, got %q", want, got)
	}
}

// TestMissingPlaceholderKeepsOriginalToken verifies that, with multiple
// placeholders, an unknown key leaves only its own token intact while the other
// placeholder still resolves (FIX 4 behaviour).
func TestMissingPlaceholderKeepsOriginalToken(t *testing.T) {
	configuration, err := json.Marshal(map[string]interface{}{
		"docker": map[string]interface{}{
			"interface": "172.18.0.1",
		},
	})
	if err != nil {
		t.Fatalf("failed to marshal configuration: %v", err)
	}

	f := &ConfigurationFile{configuration: configuration}

	cfr := ConfigurationFileReplacement{
		ReplaceWith: ReplaceValue{
			value:     []byte("{{config.docker.interface}}:{{config.missing.key}}"),
			valueType: jsonparser.String,
		},
	}

	got, err := f.LookupConfigurationValue(cfr)
	if err != nil {
		t.Fatalf("LookupConfigurationValue returned error: %v", err)
	}

	if want := "172.18.0.1:{{config.missing.key}}"; got != want {
		t.Errorf("expected %q, got %q", want, got)
	}
}

// TestGetKeyValueCoercion is the regression test for FIX 5: floats and large
// integers must be coerced into the appropriate numeric Go types rather than
// silently falling through to a string (or being truncated to 32-bit).
func TestGetKeyValueCoercion(t *testing.T) {
	t.Run("large 64-bit integer", func(t *testing.T) {
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.Number

		// This value overflows a 32-bit int; ParseInt(.., 64) must preserve it.
		got := cfr.getKeyValue("9223372036854775807")
		v, ok := got.(int64)
		if !ok {
			t.Fatalf("expected int64, got %T (%v)", got, got)
		}
		if v != int64(9223372036854775807) {
			t.Errorf("expected 9223372036854775807, got %d", v)
		}
	})

	t.Run("float", func(t *testing.T) {
		// A Number-typed value (the egg author declared a numeric replacement) must
		// still coerce into a float64.
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.Number

		got := cfr.getKeyValue("3.14159")
		v, ok := got.(float64)
		if !ok {
			t.Fatalf("expected float64, got %T (%v)", got, got)
		}
		if v != 3.14159 {
			t.Errorf("expected 3.14159, got %f", v)
		}
	})

	t.Run("string-typed float-like value stays a string", func(t *testing.T) {
		// "1.0" parses as a float, but the value is declared as a String, so it must
		// be left untouched. Coercing it would turn "1.0" into the number 1.
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.String

		got := cfr.getKeyValue("1.0")
		if got != "1.0" {
			t.Errorf("expected string \"1.0\", got %T (%v)", got, got)
		}
	})

	t.Run("string-typed Infinity stays a string", func(t *testing.T) {
		// strconv.ParseFloat accepts "Infinity"; coercing it would produce a
		// non-finite float64 that JSON cannot marshal (it becomes null). A
		// string-typed "Infinity" must be preserved verbatim.
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.String

		got := cfr.getKeyValue("Infinity")
		if got != "Infinity" {
			t.Errorf("expected string \"Infinity\", got %T (%v)", got, got)
		}
	})

	t.Run("string-typed underscore number stays a string", func(t *testing.T) {
		// strconv.ParseFloat accepts Go-style underscores ("1_000" -> 1000). A
		// string-typed value must not be silently rewritten into a number.
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.String

		got := cfr.getKeyValue("1_000")
		if got != "1_000" {
			t.Errorf("expected string \"1_000\", got %T (%v)", got, got)
		}
	})

	t.Run("number-typed non-finite value falls back to string", func(t *testing.T) {
		// Even when the egg declared a Number, a non-finite literal must not reach
		// JSON marshalling. We reject it and keep the raw string instead.
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.Number

		got := cfr.getKeyValue("Infinity")
		if got != "Infinity" {
			t.Errorf("expected string \"Infinity\", got %T (%v)", got, got)
		}
	})

	t.Run("boolean is preserved", func(t *testing.T) {
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.Boolean

		got := cfr.getKeyValue("true")
		v, ok := got.(bool)
		if !ok {
			t.Fatalf("expected bool, got %T (%v)", got, got)
		}
		if !v {
			t.Errorf("expected true, got %v", v)
		}
	})

	t.Run("non-numeric falls back to string", func(t *testing.T) {
		cfr := stringReplacement("k", "", "")
		cfr.ReplaceWith.valueType = jsonparser.String

		got := cfr.getKeyValue("hello")
		if got != "hello" {
			t.Errorf("expected \"hello\", got %v", got)
		}
	})
}
