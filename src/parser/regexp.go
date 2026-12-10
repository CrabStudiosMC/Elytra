package parser

import (
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"emperror.dev/errors"
)

// Bound both captured match indexes and expanded replacement bytes. Calling
// ReplaceAllString first can allocate the entire amplified result before the
// configuration output limit has a chance to reject it.
func replaceRegexpBounded(re *regexp.Regexp, source, replacement string) (string, error) {
	maxMatches := maxConfigFileSize / (40 + 16*re.NumSubexp())
	matches := re.FindAllStringSubmatchIndex(source, maxMatches+1)
	if len(matches) > maxMatches {
		return "", errors.New("parser: regular expression match data exceeds size limit")
	}
	var out configurationBuffer
	previous := 0
	work := 0
	for _, match := range matches {
		out.WriteString(source[previous:match[0]])
		// Empty substitutions still consume CPU even when they add no output.
		if len(replacement) > maxConfigFileSize-work {
			return "", errors.New("parser: regular expression expansion exceeds work limit")
		}
		work += len(replacement)
		expandRegexpReplacement(&out, re, replacement, source, match)
		if out.err != nil {
			return "", out.err
		}
		previous = match[1]
	}
	out.WriteString(source[previous:])
	return out.String(), out.err
}

// Expand the same $name, ${name}, $1 and $$ syntax as regexp.ExpandString,
// checking the destination budget before appending each literal or capture.
func expandRegexpReplacement(out *configurationBuffer, re *regexp.Regexp, template, source string, match []int) {
	for template != "" && out.err == nil {
		before, after, found := strings.Cut(template, "$")
		out.WriteString(before)
		if !found {
			return
		}
		template = after
		if strings.HasPrefix(template, "$") {
			out.WriteByte('$')
			template = template[1:]
			continue
		}
		name, rest, ok := replacementName(template)
		if !ok {
			out.WriteByte('$')
			continue
		}
		template = rest
		index, err := strconv.Atoi(name)
		if err != nil || len(name) > 9 || (len(name) > 1 && name[0] == '0') {
			index = -1
			for i, subexpression := range re.SubexpNames() {
				if subexpression == name && 2*i+1 < len(match) && match[2*i] >= 0 {
					index = i
					break
				}
			}
		}
		if index >= 0 && index < len(match)/2 && match[2*index] >= 0 {
			out.WriteString(source[match[2*index]:match[2*index+1]])
		}
	}
}

func replacementName(template string) (name, rest string, ok bool) {
	braced := strings.HasPrefix(template, "{")
	s := template
	if braced {
		s = s[1:]
	}
	i := 0
	for i < len(s) {
		r, width := utf8.DecodeRuneInString(s[i:])
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			break
		}
		i += width
	}
	if i == 0 || (braced && (i == len(s) || s[i] != '}')) {
		return "", "", false
	}
	name = s[:i]
	if braced {
		i++
	}
	return name, s[i:], true
}
