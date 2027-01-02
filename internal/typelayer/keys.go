package typelayer

import (
	"bytes"
	"cmp"
	"encoding/json"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/wave-rf/chtypes/go/v2/chtypes"
)

// namedFields is a type that takes an object's fields by name, or can: literalKeys
// writes its keys as the characters themselves. JSON is none of them, whatever it
// holds. declaredFields are those that take them where an object with no declared type
// is read as its text (discovery.TableSchema.ObjectsAsText).
var (
	namedFields    = regexp.MustCompile(`^(?:Array\(|Nullable\(|Map\(.*?, )*(?:Tuple|Nested|Dynamic|Variant\(.*\b(?:Tuple|Nested|Dynamic))\b`)
	declaredFields = regexp.MustCompile(`^(?:Array\(|Nullable\(|Map\(.*?, )*(?:Tuple|Nested|Variant\(.*\b(?:Tuple|Nested))\b`)
)

// keyRule is what becomes of an object's key with \u escapes.
type keyRule int

const (
	keyStays   keyRule = iota
	keyWritten         // as the characters themselves
	keyPicks           // as they are too, but refused where an escape can decide which Map a Variant picks
	keyRefused         // as keyPicks, for every escape
)

// keyedColumns is the rule of each column of desc whose keys do not just stay.
func keyedColumns(desc []chtypes.Column, asText bool) map[string]keyRule {
	keyed, fields := map[string]keyRule{}, namedFields
	if asText {
		fields = declaredFields
	}
	for _, c := range desc {
		if !fields.MatchString(c.Type) {
			continue
		}
		keyed[c.Name] = keyWritten
		for _, key := range variantKeys(c.Type, false) {
			switch {
			case strings.HasPrefix(key, "Enum"):
				keyed[c.Name] = keyRefused
			case key != "String" && key != "FixedString":
				keyed[c.Name] = max(keyed[c.Name], keyPicks)
			}
		}
	}
	return keyed
}

// variantKeys is the key type's name of each Map that a Variant in typ has among its
// types, or in one of them.
func variantKeys(typ string, inVariant bool) (keys []string) {
	name, args, ok := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	if !ok {
		return nil
	}
	types := typeArgs(args)
	if inVariant && name == "Map" {
		key, _, _ := strings.Cut(strings.TrimPrefix(types[0], "LowCardinality("), "(")
		keys = append(keys, strings.TrimSuffix(key, ")"))
	}
	for _, element := range types {
		_, element = elementName(element)
		keys = append(keys, variantKeys(element, inVariant || name == "Variant")...)
	}
	return keys
}

// columnNames is columns by name, and by lowerName of it: "" for that of several, unless
// one has it as its name.
type columnNames map[string]string

// names is the columns that a body of format has fields for.
func (t *Table) names(format Format) columnNames {
	columns := t.listedColumns(format)
	m := make(columnNames, 2*len(columns))
	for _, name := range columns {
		lower := lowerName(name)
		if _, several := m[lower]; several {
			name = ""
		}
		m[lower] = name
	}
	for _, name := range columns {
		m[name] = name
	}
	return m
}

// of is the column that ClickHouse takes name for in a body: the one of that name, or else,
// from 26.5, the only one of it in another case. Without one it is name itself, and of several
// any will do: ClickHouse refuses the body.
func (m columnNames) of(name string) string {
	if column := m[name]; column != "" {
		return column
	}
	return cmp.Or(m[lowerName(name)], name)
}

// lowerName is name with its ASCII letters in lower case, the only ones that ClickHouse
// takes for each other.
func lowerName(name string) string {
	lower := []byte(name)
	for i, x := range lower {
		if 'A' <= x && x <= 'Z' {
			lower[i] = x + 'a' - 'A'
		}
	}
	return string(lower)
}

// unicodeEscape is what every key that literalKeys changes holds.
var unicodeEscape = []byte(`\u`)

// literalKeys is text, JSON, with the characters themselves where an object's
// key has \u escapes for them, or their short escapes. With columns, text is
// records whose fields, of the columns names, are at depth fields, and only the objects
// in those columns are changed: the text of one sent for a String is the value. left names a column
// that has a key no such text exists for, or one that is refused, "" when there is none.
func literalKeys(text []byte, fields int, names columnNames, columns map[string]keyRule) (out []byte, left string) {
	if !bytes.Contains(text, unicodeEscape) {
		return text, ""
	}
	from, depth, column := 0, 0, ""
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '{', '[':
			depth++
		case '}', ']':
			depth--
		case '"':
			start, escaped := i, false
			for i++; i < len(text) && text[i] != '"'; i++ {
				if text[i] == '\\' {
					i++
					escaped = escaped || i < len(text) && text[i] == 'u'
				}
			}
			field := columns != nil && depth == fields
			if i >= len(text) || !field && (!escaped || columns != nil && columns[column] == keyStays) || !isKey(text[i+1:]) {
				continue
			}
			if field {
				if column = string(text[start+1 : i]); bytes.IndexByte(text[start:i], '\\') >= 0 && json.Unmarshal(text[start:i+1], &column) != nil {
					column = ""
				}
				column = names.of(column)
				continue
			}
			key, all, typed := literalKey(text[start : i+1])
			rule := columns[column]
			refused := rule == keyRefused || rule == keyPicks && typed
			if !all || refused {
				left = cmp.Or(left, column)
			}
			if refused { // and stays, for unmatchedKey to find
				continue
			}
			out = append(append(out, text[from:start]...), key...)
			from = i + 1
		}
	}
	if from == 0 {
		return text, left
	}
	return append(out, text[from:]...), left
}

// isKey reports whether a string that rest follows is a key.
func isKey(rest []byte) bool {
	rest = bytes.TrimLeft(rest, " \t\r\n")
	return len(rest) > 0 && rest[0] == ':'
}

var shortEscapes = map[rune]string{'"': `\"`, '\\': `\\`, '\b': `\b`, '\f': `\f`, '\n': `\n`, '\r': `\r`, '\t': `\t`}

// literalKey is key, a JSON string, without \u escapes, but for a control
// character that has no other escape and half a surrogate pair: all is false then.
// typed is true with an escape for a character that a number, a time, a UUID or an
// address can have: any of ASCII's but those that encoders escape for HTML's sake.
func literalKey(key []byte) (out []byte, all, typed bool) {
	unit := func(at int) rune {
		if at+6 > len(key) || key[at] != '\\' || key[at+1] != 'u' {
			return -1
		}
		r, err := strconv.ParseUint(string(key[at+2:at+6]), 16, 16)
		if err != nil {
			return -1
		}
		return rune(r)
	}
	out, all = make([]byte, 0, len(key)), true
	for i := 0; i < len(key); i++ {
		if key[i] != '\\' || i+1 == len(key) {
			out = append(out, key[i])
			continue
		}
		r, size := unit(i), 6
		if utf16.IsSurrogate(r) {
			if r, size = utf16.DecodeRune(r, unit(i+6)), 12; r == utf8.RuneError {
				r = -1
			}
		}
		short := shortEscapes[r]
		typed = typed || r >= ' ' && r < 0x7f && !strings.ContainsRune("\"\\&'<>`", r)
		switch {
		case key[i+1] != 'u':
			out = append(out, key[i:i+2]...)
			size = 2
		case short != "":
			out = append(out, short...)
		case r < ' ':
			out, all = append(out, key[i:i+2]...), false
			size = 2
		default:
			out = utf8.AppendRune(out, r)
		}
		i += size - 1
	}
	return out, all, typed
}

// unmatchedKey is why the record is declined when it has a key that literalKeys
// has no text for, "" when it has none.
func (t *Table) unmatchedKey(record []byte) string {
	names := t.names(FormatJSONEachRow)
	_, column := literalKeys(record, 1, names, t.c.keyed)
	if column == "" {
		return ""
	}
	if _, unwritable := literalKeys(record, 1, names, map[string]keyRule{column: keyWritten}); unwritable == "" {
		return fmt.Sprintf("%s holds an object key with a \\u escape, which decides the type that the object is stored as", t.columnName(column))
	}
	return fmt.Sprintf("%s holds an object key with a control character or half a surrogate pair, which cannot be passed on as text", t.columnName(column))
}

// EncodeCells is json.Marshal for what holds cells of a row, whose strings keep
// the text they have. Marshal would put an escape for each `<`, `>`, `&`, U+2028
// and U+2029 in them, in an object's keys too.
func EncodeCells(v any) ([]byte, error) {
	return jsonv2.Marshal(v, json.DefaultOptionsV1(), jsontext.EscapeForHTML(false), jsontext.EscapeForJS(false), jsontext.PreserveRawStrings(true))
}
