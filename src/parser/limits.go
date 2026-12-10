package parser

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"io"
	"unicode/utf8"

	"emperror.dev/errors"
	"github.com/beevik/etree"

	"github.com/pyrohost/elytra/src/internal/ufs"
)

// Read one extra byte to reject an oversized or growing file without silently
// parsing and rewriting a truncated prefix.
func readConfigurationFile(file ufs.File) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(file, maxConfigFileSize+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxConfigFileSize {
		return nil, errors.Errorf("parser: refusing to parse configuration file %q: size exceeds limit of %d bytes", file.Name(), maxConfigFileSize)
	}
	return b, nil
}

// configurationBuffer refuses output growth before allocating more memory.
type configurationBuffer struct {
	bytes.Buffer
	err error
}

func (b *configurationBuffer) check(size int) error {
	if b.err == nil && size > maxConfigFileSize-b.Len() {
		b.err = errors.New("parser: configuration output exceeds size limit")
	}
	return b.err
}

func (b *configurationBuffer) Write(p []byte) (int, error) {
	if err := b.check(len(p)); err != nil {
		return 0, err
	}
	return b.Buffer.Write(p)
}

func (b *configurationBuffer) WriteString(s string) (int, error) {
	if err := b.check(len(s)); err != nil {
		return 0, err
	}
	return b.Buffer.WriteString(s)
}

func (b *configurationBuffer) WriteByte(c byte) error {
	if err := b.check(1); err != nil {
		return err
	}
	return b.Buffer.WriteByte(c)
}

// Reject excessive nesting before constructing etree's tree.
func checkXMLDepth(data []byte) error {
	decoder := xml.NewDecoder(bytes.NewReader(data))
	// Match etree's default handling of declared encodings. Existing eggs can
	// declare a legacy charset while containing ASCII or UTF-8 bytes.
	decoder.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) { return input, nil }
	depth := 0
	for {
		token, err := decoder.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch token.(type) {
		case xml.StartElement:
			depth++
			if depth > maxXMLDepth {
				return errors.New("parser: XML configuration exceeds element depth limit")
			}
		case xml.EndElement:
			depth--
		}
	}
}

// Indentation can multiply a small, wide document nested under many parents
// into gigabytes of whitespace. Bound that growth before etree.Indent allocates
// it, including nesting created by replacements.
func checkXMLIndentBudget(document *etree.Element, size int) error {
	type frame struct {
		element *etree.Element
		depth   int
	}
	// etree permits multiple top-level elements and indents each one, so start
	// with the document container rather than only its first root element.
	stack := []frame{{document, 0}}
	for len(stack) > 0 {
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if f.depth > maxXMLDepth {
			return errors.New("parser: XML configuration exceeds element depth limit")
		}
		// Allow whitespace before every child and before the closing tag. This
		// is an upper bound even when etree keeps text-only elements inline.
		size += (len(f.element.Child) + 1) * (2*f.depth + 1)
		if size > maxConfigFileSize {
			return errors.New("parser: indented XML configuration exceeds size limit")
		}
		for _, child := range f.element.Child {
			if element, ok := child.(*etree.Element); ok {
				stack = append(stack, frame{element, f.depth + 1})
			}
		}
	}
	return nil
}

// encoding/json buffers the complete result before writing. Check an upper
// bound first, including escaping and indentation, so wildcard replacements or
// deeply nested input cannot allocate an unbounded serialised result.
func checkJSONOutputBudget(value interface{}, depth int, size *int) error {
	addString := func(s string) {
		*size += 2
		for _, r := range s {
			switch {
			case r < ' ', r == '<', r == '>', r == '&', r == '\u2028', r == '\u2029', r == utf8.RuneError:
				*size += 6
			case r == '"', r == '\\':
				*size += 2
			default:
				*size += utf8.RuneLen(r)
			}
		}
	}
	check := func() error {
		if *size > maxConfigFileSize {
			return errors.New("parser: JSON configuration output exceeds size limit")
		}
		return nil
	}
	switch v := value.(type) {
	case map[string]interface{}:
		*size += 3 + 4*depth
		for key, child := range v {
			addString(key)
			*size += 4 + 4*(depth+1)
			if err := check(); err != nil {
				return err
			}
			if err := checkJSONOutputBudget(child, depth+1, size); err != nil {
				return err
			}
		}
	case []interface{}:
		*size += 3 + 4*depth
		for _, child := range v {
			*size += 2 + 4*(depth+1)
			if err := check(); err != nil {
				return err
			}
			if err := checkJSONOutputBudget(child, depth+1, size); err != nil {
				return err
			}
		}
	case string:
		addString(v)
	case json.Number:
		*size += len(v)
	default:
		// The remaining values originate from JSON or scalar replacements:
		// numbers, booleans and nil. Twenty-four bytes covers each encoding.
		*size += 24
	}
	return check()
}

// rewrite leaves the original intact when the output exceeds either the parser
// budget or its server's quota. Quota-aware files reserve growth before truncation.
func rewrite(file ufs.File, data []byte) error {
	if len(data) > maxConfigFileSize {
		return errors.Errorf("parser: refusing to write configuration file %q: result exceeds limit of %d bytes", file.Name(), maxConfigFileSize)
	}
	if f, ok := file.(interface{ Rewrite([]byte) error }); ok {
		return f.Rewrite(data)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if err := file.Truncate(0); err != nil {
		return err
	}
	n, err := file.Write(data)
	if err != nil {
		return errors.Wrap(err, "parser: failed to write configuration file to disk")
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	return nil
}
