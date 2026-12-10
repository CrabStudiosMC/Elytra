package parser

import (
	"bufio"
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	"emperror.dev/errors"
	"github.com/apex/log"
	"github.com/beevik/etree"
	"github.com/buger/jsonparser"
	"github.com/icza/dyno"
	"github.com/magiconair/properties"
	"gopkg.in/ini.v1"
	"gopkg.in/yaml.v3"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/ufs"
)

// maxConfigFileSize bounds configuration input and output buffered by the daemon.
const maxConfigFileSize = 64 * 1024 * 1024

// maxXMLDepth bounds recursive XML formatting and serialisation.
const maxXMLDepth = 512

// The file parsing options that are available for a server configuration file.
const (
	File       = "file"
	Yaml       = "yaml"
	Properties = "properties"
	Ini        = "ini"
	Json       = "json"
	Xml        = "xml"
)

type ReplaceValue struct {
	value     []byte
	valueType jsonparser.ValueType
}

// Value returns the underlying value of the replacement. Be aware that this
// can include escaped UTF-8 sequences that will need to be handled by the caller
// in order to avoid accidentally injecting invalid sequences into the running
// process.
//
// For example the expected value may be "§Foo" but you'll be working directly
// with "\u00a7FOo" for this value. This will cause user pain if not solved since
// that is clearly not the value they were expecting to be using.
func (cv *ReplaceValue) Value() []byte {
	return cv.value
}

// Type returns the underlying data type for the Value field.
func (cv *ReplaceValue) Type() jsonparser.ValueType {
	return cv.valueType
}

// String returns the value as a string representation. This will automatically
// handle casting the UTF-8 sequence into the expected value, switching something
// like "\u00a7Foo" into "§Foo".
func (cv *ReplaceValue) String() string {
	switch cv.Type() {
	case jsonparser.String:
		str, err := jsonparser.ParseString(cv.value)
		if err != nil {
			panic(errors.Wrap(err, "parser: could not parse value"))
		}
		return str
	case jsonparser.Null:
		return "<nil>"
	case jsonparser.Boolean:
		return string(cv.value)
	case jsonparser.Number:
		return string(cv.value)
	default:
		return "<invalid>"
	}
}

func (cv *ReplaceValue) Bytes() []byte {
	switch cv.Type() {
	case jsonparser.String:
		var stackbuf [64]byte
		bU, err := jsonparser.Unescape(cv.value, stackbuf[:])
		if err != nil {
			panic(errors.Wrap(err, "parser: could not parse value"))
		}
		return bU
	case jsonparser.Null:
		return []byte("<nil>")
	case jsonparser.Boolean:
		return cv.value
	case jsonparser.Number:
		return cv.value
	default:
		return []byte("<invalid>")
	}
}

type ConfigurationParser string

func (cp ConfigurationParser) String() string {
	return string(cp)
}

// ConfigurationFile defines a configuration file for the server startup. These
// will be looped over and modified before the server finishes booting.
type ConfigurationFile struct {
	FileName string                         `json:"file"`
	Parser   ConfigurationParser            `json:"parser"`
	Replace  []ConfigurationFileReplacement `json:"replace"`

	// Tracks Elytra' configuration so that we can quickly get values
	// out of it when variables request it.
	configuration []byte
}

// UnmarshalJSON is a custom unmarshaler for configuration files. If there is an
// error while parsing out the replacements, don't fail the entire operation,
// just log a global warning so someone can find the issue, and return an empty
// array of replacements.
func (f *ConfigurationFile) UnmarshalJSON(data []byte) error {
	var m map[string]*json.RawMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}

	for _, key := range []string{"file", "parser", "replace"} {
		if m[key] == nil {
			return errors.Errorf("parser: configuration file is missing the %q field", key)
		}
	}

	if err := json.Unmarshal(*m["file"], &f.FileName); err != nil {
		return err
	}

	if err := json.Unmarshal(*m["parser"], &f.Parser); err != nil {
		return err
	}

	if err := json.Unmarshal(*m["replace"], &f.Replace); err != nil {
		log.WithField("file", f.FileName).WithField("error", err).Warn("failed to unmarshal configuration file replacement")

		f.Replace = []ConfigurationFileReplacement{}
	}

	return nil
}

// ConfigurationFileReplacement defines a single find/replace instance for a
// given server configuration file.
type ConfigurationFileReplacement struct {
	Match       string       `json:"match"`
	IfValue     string       `json:"if_value"`
	ReplaceWith ReplaceValue `json:"replace_with"`
}

// UnmarshalJSON handles unmarshaling the JSON representation into a struct that
// provides more useful data to this functionality.
func (cfr *ConfigurationFileReplacement) UnmarshalJSON(data []byte) error {
	m, err := jsonparser.GetString(data, "match")
	if err != nil {
		return err
	}

	cfr.Match = m

	iv, err := jsonparser.GetString(data, "if_value")
	// We only check keypath here since match & replace_with should be present on all of
	// them, however if_value is optional.
	if err != nil && err != jsonparser.KeyPathNotFoundError {
		return err
	}
	cfr.IfValue = iv

	rw, dt, _, err := jsonparser.Get(data, "replace_with")
	if err != nil {
		if err != jsonparser.KeyPathNotFoundError {
			return err
		}

		// Okay, likely dealing with someone who forgot to upgrade their eggs, so in
		// that case, fallback to using the old key which was "value".
		rw, dt, _, err = jsonparser.Get(data, "value")
		if err != nil {
			return err
		}
	}

	cfr.ReplaceWith = ReplaceValue{
		value:     rw,
		valueType: dt,
	}

	return nil
}

// templatableConfig is the subset of the daemon configuration that is safe to
// expose to configuration-file templating. Anything not present here cannot be
// referenced via a {{config.<path>}} placeholder.
type templatableConfig struct {
	Docker struct {
		Interface string `json:"interface"`
		Network   struct {
			Interface string `json:"interface"`
		} `json:"network"`
	} `json:"docker"`
}

func newTemplatableConfig(c *config.Configuration) templatableConfig {
	var t templatableConfig
	t.Docker.Interface = c.Docker.Network.Interface
	t.Docker.Network.Interface = c.Docker.Network.Interface
	return t
}

// Parse parses a given configuration file and updates all the values within
// as defined in the API response from the Panel.
func (f *ConfigurationFile) Parse(file ufs.File) error {
	if info, err := file.Stat(); err != nil {
		return err
	} else if info.Size() > maxConfigFileSize {
		return errors.Errorf("parser: refusing to parse configuration file %q: size exceeds limit of %d bytes", file.Name(), maxConfigFileSize)
	}

	// Only expose a tightly-scoped view of the daemon configuration to the
	// templating engine. Marshalling the entire configuration here previously
	// allowed a {{config.<path>}} placeholder in a user-controlled config file
	// to resolve daemon secrets (e.g. the remote auth token) and write them
	// into a file the server user can read.
	if mb, err := json.Marshal(newTemplatableConfig(config.Get())); err != nil {
		return err
	} else {
		f.configuration = mb
	}

	var err error

	switch f.Parser {
	case Properties:
		err = f.parsePropertiesFile(file)
	case File:
		err = f.parseTextFile(file)
	case Yaml, "yml":
		err = f.parseYamlFile(file)
	case Json:
		err = f.parseJsonFile(file)
	case Ini:
		err = f.parseIniFile(file)
	case Xml:
		err = f.parseXmlFile(file)
	}
	return err
}

// Parses an xml file.
func (f *ConfigurationFile) parseXmlFile(file ufs.File) error {
	b, err := readConfigurationFile(file)
	if err != nil {
		return err
	}
	if err := checkXMLDepth(b); err != nil {
		return err
	}
	doc := etree.NewDocument()
	if _, err := doc.ReadFrom(bytes.NewReader(b)); err != nil {
		return err
	}

	// If there is no root we should create a basic start to the file. This isn't required though,
	// and if it doesn't work correctly I'll just remove the code.
	if doc.Root() == nil {
		doc.CreateProcInst("xml", `version="1.0" encoding="utf-8"`)
	}

	for i, replacement := range f.Replace {
		value, err := f.LookupConfigurationValue(replacement)
		if err != nil {
			return err
		}

		// If this is the first item and there is no root element, create that root now and apply
		// it for future use.
		if i == 0 && doc.Root() == nil {
			parts := strings.SplitN(replacement.Match, ".", 2)
			doc.SetRoot(doc.CreateElement(parts[0]))
		}

		path := "./" + strings.Replace(replacement.Match, ".", "/", -1)
		if strings.Count(path, "/") > maxXMLDepth {
			return errors.New("parser: XML replacement exceeds element depth limit")
		}

		// The match path is supplied by the Panel's egg configuration and is
		// therefore attacker-influenced. etree's string-based FindElement and
		// FindElements helpers compile the path with MustCompilePath, which
		// PANICS on a malformed filter (e.g. "Root.Property[", "Foo[@x=]", or a
		// path with mismatched quotes). Validate the compiled path exactly once
		// here so that none of the FindElements/FindElement calls below can
		// trigger that panic; if the path is invalid we simply skip this
		// replacement rather than crashing the daemon.
		if _, err := etree.CompilePath(path); err != nil {
			log.WithField("path", path).WithField("error", err).Debug("parser: skipping replacement with malformed xml match path")
			continue
		}

		// If we're not doing a wildcard replacement go ahead and create the
		// missing element if we cannot find it yet.
		//
		// Note: this only ensures a single chain of elements exists so that the
		// value-update loop below has something to address. We deliberately use the
		// caller-supplied path (which may include etree path predicates such as
		// "[1]" or "[@attr='x']") to look up the existing structure so that an
		// explicitly disambiguated path does not get clobbered by, or create a
		// spurious duplicate of, an already-present sibling.
		//
		// Limitation: when the match path uses bare, non-predicated tag names and
		// the document already contains duplicate-named siblings, we can only
		// reference the first such sibling here (etree's FindElement on a bare tag
		// returns the first match). Creating additional independent duplicate
		// siblings from a bare path is intentionally out of scope; eggs that need to
		// target a specific duplicate should use an indexed/attribute predicate in
		// the match (e.g. "Root.Property[2]"), which the value-update loop below
		// honours via doc.FindElements.
		if !strings.Contains(path, "*") {
			// If the fully-qualified path (predicates included) already resolves to
			// one or more elements, the required structure exists and we must not
			// create anything — doing so could shadow or duplicate a disambiguated
			// sibling. The value-update loop below will handle all matches.
			if len(doc.FindElements(path)) == 0 {
				parts := strings.Split(replacement.Match, ".")

				// Set the initial element to be the root element, and then work from there.
				element := doc.Root()

				// Iterate over the path to create the required structure for the given element's path.
				// This does not set a value, only ensures that the base structure exists. We start at index
				// 1 because an XML document can only contain a single root element, and from there we'll
				// work our way down the chain.
				//
				// The full slash-joined path was validated above with
				// etree.CompilePath, but that guard is not sufficient here: a Match
				// such as "Root.Property['a.b']" carries a dot *inside* a quoted
				// predicate. Splitting on "." shatters that predicate across tags
				// (e.g. "Property['a" and "b']"), and element.FindElement internally
				// calls MustCompilePath, which PANICS on such a malformed segment.
				// Validate each individual tag here and skip the whole replacement if
				// any segment is malformed rather than crashing the daemon.
				malformedTag := false
				for _, tag := range parts[1:] {
					if _, err := etree.CompilePath(tag); err != nil {
						log.WithField("tag", tag).WithField("match", replacement.Match).WithField("error", err).
							Debug("parser: skipping replacement with malformed xml tag segment")
						malformedTag = true
						break
					}
					if e := element.FindElement(tag); e == nil {
						element = element.CreateElement(tag)
					} else {
						element = e
					}
				}
				if malformedTag {
					continue
				}
			}
		}

		// Iterate over the elements we found and update their values. This already
		// iterates over *all* matching elements, so duplicate-named nodes that the
		// path resolves to are each updated correctly.
		for _, element := range doc.FindElements(path) {
			if xmlValueMatchRegex.MatchString(value) {
				k := xmlValueMatchRegex.ReplaceAllString(value, "$1")
				v := xmlValueMatchRegex.ReplaceAllString(value, "$2")

				element.CreateAttr(k, v)
			} else {
				element.SetText(value)
			}
		}
	}

	// Check the serialised tree and indentation growth before etree allocates
	// whitespace for every node or recursively formats the document.
	if err := checkXMLIndentBudget(&doc.Element, 0); err != nil {
		return err
	}
	var buf configurationBuffer
	if _, err := doc.WriteTo(&buf); err != nil {
		return err
	}
	if err := checkXMLIndentBudget(&doc.Element, buf.Len()); err != nil {
		return err
	}
	doc.Indent(2)
	buf.Reset()
	if _, err := doc.WriteTo(&buf); err != nil {
		return err
	}
	return rewrite(file, buf.Bytes())
}

// Parses an ini file.
func (f *ConfigurationFile) parseIniFile(file ufs.File) error {
	b, err := readConfigurationFile(file)
	if err != nil {
		return err
	}
	cfg, err := ini.Load(b)
	if err != nil {
		return err
	}

	for _, replacement := range f.Replace {
		var (
			path         []string
			bracketDepth int
			v            []int32
		)
		for _, c := range replacement.Match {
			switch c {
			case '[':
				bracketDepth++
			case ']':
				bracketDepth--
			case '.':
				if bracketDepth > 0 || len(path) == 1 {
					v = append(v, c)
					continue
				}
				path = append(path, string(v))
				v = v[:0]
			default:
				v = append(v, c)
			}
		}
		path = append(path, string(v))

		value, err := f.LookupConfigurationValue(replacement)
		if err != nil {
			return err
		}

		k := path[0]
		s := cfg.Section("")
		// Passing a key of foo.bar will look for "bar" in the "[foo]" section of the file.
		if len(path) == 2 {
			k = path[1]
			s = cfg.Section(path[0])
		}

		// If no section was found, create that new section now and then set the
		// section value we're using to be the new one.
		if s == nil {
			s, err = cfg.NewSection(path[0])
			if err != nil {
				return err
			}
		}

		// If the key exists in the file go ahead and set the value, otherwise try to
		// create it in the section.
		if s.HasKey(k) {
			s.Key(k).SetValue(value)
		} else {
			if _, err := s.NewKey(k, value); err != nil {
				return err
			}
		}
	}

	var buf configurationBuffer
	if _, err := cfg.WriteTo(&buf); err != nil {
		return err
	}
	return rewrite(file, buf.Bytes())
}

// Parses a json file updating any matching key/value pairs. If a match is not found, the
// value is set regardless in the file. See the commentary in parseYamlFile for more details
// about what is happening during this process.
func (f *ConfigurationFile) parseJsonFile(file ufs.File) error {
	b, err := readConfigurationFile(file)
	if err != nil {
		return err
	}

	data, err := f.IterateOverJson(b)
	if err != nil {
		return err
	}

	size := 0
	if err := checkJSONOutputBudget(data.Data(), 0, &size); err != nil {
		return err
	}
	return rewrite(file, data.BytesIndent("", "    "))
}

// Parses a yaml file and updates any matching key/value pairs before persisting
// it back to the disk.
func (f *ConfigurationFile) parseYamlFile(file ufs.File) error {
	b, err := readConfigurationFile(file)
	if err != nil {
		return err
	}

	i := make(map[string]interface{})
	if err := yaml.Unmarshal(b, &i); err != nil {
		return err
	}

	// Unmarshal the yaml data into a JSON interface such that we can work with
	// any arbitrary data structure. If we don't do this, I can't use gabs which
	// makes working with unknown JSON significantly easier.
	converted := dyno.ConvertMapI2MapS(i)
	size := 0
	if err := checkJSONOutputBudget(converted, 0, &size); err != nil {
		return err
	}
	jsonBytes, err := json.Marshal(converted)
	if err != nil {
		return err
	}

	// Now that the data is converted, treat it just like JSON and pass it to the
	// iterator function to update values as necessary.
	data, err := f.IterateOverJson(jsonBytes)
	if err != nil {
		return err
	}

	// Stream the YAML into a bounded buffer before changing the original file.
	var buf configurationBuffer
	encoder := yaml.NewEncoder(&buf)
	if err := encoder.Encode(data.Data()); err != nil {
		return err
	}
	if err := encoder.Close(); err != nil {
		return err
	}
	return rewrite(file, buf.Bytes())
}

// Parses a text file using basic find and replace. This is a highly inefficient method of
// scanning a file and performing a replacement. You should attempt to use anything other
// than this function where possible.
func (f *ConfigurationFile) parseTextFile(file ufs.File) error {
	data, err := readConfigurationFile(file)
	if err != nil {
		return err
	}
	b := &configurationBuffer{}
	s := bufio.NewScanner(bytes.NewReader(data))
	s.Buffer(make([]byte, 64*1024), maxConfigFileSize+1)
	var replaced bool
	for s.Scan() {
		line := s.Bytes()
		replaced = false
		for _, replace := range f.Replace {
			// If this line doesn't match what we expect for the replacement, move on to the next
			// line. Otherwise, update the line to have the replacement value.
			if !bytes.HasPrefix(line, []byte(replace.Match)) {
				continue
			}
			b.Write(replace.ReplaceWith.Bytes())
			replaced = true
		}
		if !replaced {
			b.Write(line)
		}
		b.WriteByte('\n')
		if b.err != nil {
			return b.err
		}
	}
	if err := s.Err(); err != nil {
		return errors.Wrap(err, "parser: failed to scan text configuration file")
	}

	return rewrite(file, b.Bytes())
}

// parsePropertiesFile parses a properties file and updates the values within it
// to match those that are passed. Once completed the new file is written to the
// disk. This will cause comments not present at the head of the file to be
// removed unfortunately.
//
// Any UTF-8 value will be written back to the disk as their escaped value rather
// than the raw value There is no winning with this logic. This fixes a bug where
// users with hand rolled UTF-8 escape sequences would have all sorts of pain in
// their configurations because we were writing the UTF-8 literal characters which
// their games could not actually handle.
//
// However, by adding this fix to only store the escaped UTF-8 sequence we
// unwittingly introduced a "regression" that causes _other_ games to have issues
// because they can only handle the unescaped representations. I cannot think of
// a simple approach to this problem that doesn't just lead to more complicated
// cases and problems.
//
// So, if your game cannot handle parsing UTF-8 sequences that are escaped into
// the string, well, sucks. There are fewer of those games than there are games
// that have issues parsing the raw UTF-8 sequence into a string? Also how does
// one really know what the user intended at this point? We'd need to know if
// the value was escaped or not to begin with before setting it, which I suppose
// can work but jesus that is going to be some annoyingly complicated logic?
//
// @see https://github.com/pterodactyl/panel/issues/2308 (original)
// @see https://github.com/pterodactyl/panel/issues/3009 ("bug" introduced as result)
func (f *ConfigurationFile) parsePropertiesFile(file ufs.File) error {
	b, err := readConfigurationFile(file)
	if err != nil {
		return err
	}

	s := &configurationBuffer{}
	scanner := bufio.NewScanner(bytes.NewReader(b))
	scanner.Buffer(make([]byte, 64*1024), maxConfigFileSize+1)
	// Scan until we hit a line that is not a comment that actually has content
	// on it. Keep appending the comments until that time.
	for scanner.Scan() {
		text := scanner.Bytes()
		if len(text) > 0 && text[0] != '#' {
			break
		}
		s.Write(text)
		s.WriteByte('\n')
	}
	if err := scanner.Err(); err != nil {
		return errors.WithStackIf(err)
	}

	// Server-owned values are literals. The library's expansion engine can
	// grow nested references exponentially and reads daemon environment values.
	loader := properties.Loader{Encoding: properties.UTF8, DisableExpansion: true}
	p, err := loader.LoadBytes(b)
	if err != nil {
		return errors.Wrap(err, "parser: could not load properties file for configuration update")
	}

	// Replace any values that need to be replaced.
	for _, replace := range f.Replace {
		data, err := f.LookupConfigurationValue(replace)
		if err != nil {
			return errors.Wrap(err, "parser: failed to lookup configuration value")
		}

		v, ok := p.Get(replace.Match)
		// Don't attempt to replace the value if we're looking for a specific value and
		// it does not match. If there was no match at all in the file for this key but
		// we're doing an IfValue match, do nothing.
		if replace.IfValue != "" && (!ok || (ok && v != replace.IfValue)) {
			continue
		}

		if _, _, err := p.Set(replace.Match, data); err != nil {
			return errors.Wrap(err, "parser: failed to set replacement value")
		}
	}

	// Add the new file content to the string builder.
	for _, key := range p.Keys() {
		value, ok := p.Get(key)
		if !ok {
			continue
		}
		// This escape is intentional!
		//
		// See the docblock for this function for more details, do not change this
		// or you'll cause a flood of new issue reports no one wants to deal with.
		s.WriteString(key + "=" + strings.Trim(strconv.QuoteToASCII(value), "\"") + "\n")
	}

	if s.err != nil {
		return s.err
	}
	return rewrite(file, s.Bytes())
}
