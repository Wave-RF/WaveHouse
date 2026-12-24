package typelayer

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// UnsentColumn is a column whose stored value does not say whether the record
// sent it: a value left out, or null, stores the column's DEFAULT, or its
// type's zero. Its type has to be one that CanAskUnsent knows.
type UnsentColumn struct {
	Name, Type string
	// Read is the column's cell in an exported line, whose cells columns
	// names, and whether the column could have stored it by itself: only those
	// records are read a second time to tell.
	Read func(columns []string, line []byte) (cell string, ask bool)
}

// CanAskUnsent reports whether IngestOptions.Unsent can name a column of type
// typ: any but an aggregate state.
func CanAskUnsent(typ string) bool {
	_, ok := unlikely(typ, asJSON)
	return ok
}

// unsentError says why markUnsent has no answer.
type unsentError string

func (e unsentError) Error() string { return string(e) }

// markUnsent sets Unsent on the rows of out, res's records over the bytes win,
// that did not send ask's column. It reads the records ask picks again with
// another value for the column's default: one whose cell changes took it. The
// table's columns alone read them, since a CHECK, or an expression over the
// column, could refuse the value; the table itself is asked only where they
// have no answer. So it is one call more, or two, for any number of records.
func (t *Table) markUnsent(c *cursor, ask *UnsentColumn, win []byte, res chtypes.BatchResult, out Batch) error {
	var body []byte
	if c.format != FormatJSONEachRow && len(res.Rows) > 0 && res.Rows[0].InputSpan != nil {
		body = slices.Clone(win[:res.Rows[0].InputSpan.Off]) // the header, if there is one
	}
	settings := c.later
	if len(body) > 0 && c.off == 0 {
		settings = c.first // which found that header
	}
	var picked []int
	cells := map[int]string{}
	for i, v := range out.Rows {
		if v.Line == nil {
			continue
		}
		cell, may := ask.Read(out.Columns, v.Line)
		if !may {
			continue
		}
		at := res.Rows[i].InputSpan
		if at == nil || offset(at.Off)+offset(at.Len) > len(win) {
			return unsentError("a record has no input span")
		}
		body = append(body, win[at.Off:at.Off+at.Len]...)
		if body[len(body)-1] != '\n' {
			body = append(body, '\n')
		}
		picked = append(picked, i)
		cells[i] = cell
	}
	if picked == nil {
		return nil
	}

	value, _ := unlikely(ask.Type, spellings[c.format])
	defaults := []chtypes.ColumnDefault{{Name: ask.Name, Value: value}}
	if t.role != nil {
		defaults = append(defaults, t.role.columnDefaults(c.format)...)
	}
	answered := func(read chtypes.BatchResult, err error) bool {
		return err == nil && read.Outcome == chtypes.Accepted && read.ExportDeclined == "" && len(read.Rows) == len(picked)
	}
	read, err := t.readAlone(c.format, body, settings, defaults)
	if !answered(read, err) {
		read, err = t.export(c.format, body, settings, append(t.insertOptions(c.format), chtypes.WithColumnDefaults(defaults)), nil)
	}
	switch {
	case err != nil:
		return err
	case !answered(read, nil):
		return unsentError("the second read gave no verdict")
	}
	for j, i := range picked {
		line := span(read, j)
		if line == nil {
			return unsentError("the second read exported no bytes for a record")
		}
		cell, _ := ask.Read(read.ExportColumns, line)
		out.Rows[i].Unsent = cell != cells[i]
	}
	return nil
}

// alone is a table's insertable columns with their types and nothing else: no
// CHECK, key or expression. It is compiled when first asked for, on the server
// handle the table itself compiled on, which outlives it.
type alone struct {
	once    sync.Once
	compile func() (*compiled, string)
	c       *compiled
	cause   string
}

// readAlone is the one parse on the table's columns alone, with format's column
// list. The caller holds the table's lock.
func (t *Table) readAlone(format Format, body []byte, settings map[string]string, defaults []chtypes.ColumnDefault) (chtypes.BatchResult, error) {
	a := &t.c.alone
	a.once.Do(func() { a.c, a.cause = a.compile() })
	if a.cause != "" {
		return chtypes.BatchResult{}, unsentError("the table's columns alone did not compile")
	}
	columns := t.columnList(format)
	if columns == nil {
		columns = t.WireColumns // the EPHEMERAL ones are plain columns here
	}
	return exportFrom(a.c.schema, format, body, settings, []chtypes.RowsOption{chtypes.WithColumns(columns), chtypes.WithColumnDefaults(defaults)}, nil)
}

// typesOf is cols without what computes a value.
func typesOf(cols []colDecl) []colDecl {
	var out []colDecl
	for _, c := range cols {
		if c.DefaultKind != "MATERIALIZED" && c.DefaultKind != "ALIAS" {
			out = append(out, colDecl{Name: c.Name, Type: c.Type})
		}
	}
	return out
}

// spelling is how a format writes a value.
type spelling int

const (
	asJSON   spelling = iota
	asCSV             // a tuple's elements are fields of their own
	asTSV             // the text, escaped
	asQuoted          // inside another value of a text format: a string in single quotes
)

var spellings = map[Format]spelling{
	FormatJSONEachRow: asJSON, FormatCSV: asCSV, FormatCSVWithNames: asCSV, FormatTSV: asTSV, FormatTSVWithNames: asTSV,
}

// geometry is what ClickHouse's named shapes are made of.
var geometry = map[string]string{
	"Point": "Tuple(Float64, Float64)", "Ring": "Array(Point)", "LineString": "Array(Point)",
	"Polygon": "Array(Ring)", "MultiLineString": "Array(LineString)", "MultiPolygon": "Array(Polygon)",
}

// unlikely spells a value of type typ that no column stores by itself: not the
// type's zero, and not one to expect in a DEFAULT.
func unlikely(typ string, as spelling) (value string, ok bool) {
	base := chsql.BaseType(typ)
	if shape, ok := geometry[base]; ok {
		base = shape
	}
	name, args, _ := strings.Cut(strings.TrimSuffix(base, ")"), "(")
	switch name {
	case "Array", "Map", "Tuple":
		return unlikelyOf(name, typeArgs(args), as)
	case "JSON":
		return quoteIn(`{"no value":1}`, as, false), true
	case "Dynamic":
		return unlikely("String", as)
	case "Variant":
		return unlikely(typeArgs(args)[0], as)
	}
	if value, ok = unlikelyScalar(base, name, args); !ok {
		return "", false
	}
	number := strings.TrimRight(name, "0123456789")
	bare := name == "Bool" || as == asQuoted && slices.Contains([]string{"Int", "UInt", "Float", "BFloat", "Decimal"}, number)
	return quoteIn(value, as, !bare), true
}

// unlikelyOf is unlikely for a type made of others.
func unlikelyOf(name string, args []string, as spelling) (string, bool) {
	inner := as
	if as == asTSV || as == asCSV && name != "Tuple" {
		inner = asQuoted
	}
	names, values := make([]string, len(args)), make([]string, len(args))
	for i, arg := range args {
		if name == "Tuple" {
			names[i], arg = elementName(arg)
		}
		v, ok := unlikely(arg, inner)
		if !ok {
			return "", false
		}
		values[i] = v
	}
	var value string
	switch {
	case name == "Map":
		if as == asJSON && values[0][0] != '"' {
			values[0] = jsonString(values[0]) // a Bool key
		}
		value = "{" + strings.Join(values, ":") + "}"
	case name == "Tuple" && as == asCSV:
		return strings.Join(values, ","), true
	case name == "Tuple" && as == asJSON && names[0] != "":
		for i := range values {
			values[i] = jsonString(names[i]) + ":" + values[i]
		}
		value = "{" + strings.Join(values, ",") + "}"
	case name == "Tuple" && as != asJSON:
		value = "(" + strings.Join(values, ",") + ")"
	default:
		value = "[" + strings.Join(values, ",") + "]"
	}
	return quoteIn(value, as, false), true
}

// quoteIn writes value as a field or an element of the format; text is whether
// it is a string there, and not a number or a value made of others.
func quoteIn(value string, as spelling, text bool) string {
	switch {
	case as == asTSV && text:
		return tsvField.Replace(value)
	case as == asCSV && value != "true":
		return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
	case as == asJSON && text:
		return jsonString(value)
	case as == asQuoted && text:
		return `'` + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + `'`
	}
	return value
}

// highestElement is the name of an Enum type's last element: ClickHouse writes
// them in the order of their numbers, and stores the first for a value left out.
var highestElement = regexp.MustCompile(`'((?:[^'\\]|\\['\\])*)' = -?[0-9]+\)$`)

// unlikelyScalar is unlikely's value for a type that holds no other.
func unlikelyScalar(base, name, args string) (string, bool) {
	switch name {
	case "Bool":
		return "true", true
	case "String":
		return "\x01no value\x01", true
	case "FixedString":
		return "\x01", true
	case "Enum8", "Enum16":
		m := highestElement.FindStringSubmatch(base)
		if m == nil {
			return "", false
		}
		return strings.NewReplacer(`\'`, `'`, `\\`, `\`).Replace(m[1]), true
	case "UUID":
		return "00000000-0000-0000-0000-000000000113", true
	case "IPv4":
		return "0.0.0.113", true
	case "IPv6":
		return "::113", true
	case "Date", "Date32":
		return "1970-04-23", true
	case "DateTime", "DateTime64":
		return "1970-04-23 00:00:00", true
	case "Time", "Time64":
		return "00:01:53", true
	case "Decimal":
		// Its smallest value: a Decimal(4, 4) cannot hold 1.
		_, digits, _ := strings.Cut(args, ",")
		if scale, err := strconv.Atoi(strings.TrimSpace(digits)); err == nil && scale > 0 {
			return "0." + strings.Repeat("0", scale-1) + "1", true
		}
		return "1", true
	}
	if number := strings.TrimRight(name, "0123456789"); number == "Int" || number == "UInt" || number == "Float" || number == "BFloat" || strings.HasPrefix(name, "Interval") {
		return "113", true
	}
	return "", false
}

// typeArgs splits a type's arguments at its own commas, not at those inside an
// argument's parentheses or quotes.
func typeArgs(args string) (out []string) {
	depth, from := 0, 0
	var quote byte
	for i := 0; i < len(args); i++ {
		switch c := args[i]; {
		case quote != 0 && c == '\\':
			i++
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '`':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			out, from = append(out, strings.TrimSpace(args[from:i])), i+1
		}
	}
	return append(out, strings.TrimSpace(args[from:]))
}

// elementName splits a tuple's element into its name, "" when it has none, and
// its type.
func elementName(element string) (name, typ string) {
	if quoted, rest, ok := strings.Cut(strings.TrimPrefix(element, "`"), "` "); ok && element[0] == '`' {
		return strings.NewReplacer("\\`", "`", `\\`, `\`).Replace(quoted), rest
	}
	if name, typ, ok := strings.Cut(element, " "); ok && !strings.Contains(name, "(") {
		return name, typ
	}
	return "", element
}
