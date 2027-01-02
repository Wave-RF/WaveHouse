package typelayer

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// UnsentColumn is a column whose stored value does not say whether the record
// sent it: a value left out, or null, stores the column's DEFAULT, or its
// type's zero. Its type has to be one that CanAskUnsent knows.
type UnsentColumn struct {
	Name, Type string
	// Read is the column's cell in an exported line, whose cells columns
	// names, and whether the column could have stored it by itself: a window
	// without such a record is not read a second time.
	Read func(columns []string, line []byte) (cell string, ask bool)
}

// CanAskUnsent reports whether IngestOptions.Unsent can name a column of type
// typ: any but one holding an aggregate state, which has no text to give.
func CanAskUnsent(typ string) bool {
	_, ok := unlikely(typ, asJSON, 0)
	return ok
}

// unsentError says why markUnsent has no answer.
type unsentError string

func (e unsentError) Error() string { return string(e) }

// markUnsent sets Unsent on the rows of out, the first records of the window
// win, that did not send ask's column. A row without a Line is not asked for. It
// reads the window again, under the settings it was read with, with another
// value for the column's default than the one the row holds, so a record whose
// cell changes took the default. Not only the records in question: the same
// bytes hold the same records, where a few of them on their own can be read as
// others (a header, a line ending). That is one call more, or two where some row
// already holds the first value, each made again only where readAgain's first
// table has no answer. It compares the cells of the window's own reading, so it comes
// before judgeAlone reads some of the records under another setting.
func (t *Table) markUnsent(c *cursor, win []byte, records int, settings map[string]string, out Batch) error {
	ask := c.opts.Unsent
	if ask == nil {
		return nil
	}
	var again [2][]int // rows, by which of the two values is the default
	cells := map[int]string{}
	for i, v := range out.Rows {
		if v.Line == nil {
			continue
		}
		cell, may := ask.Read(out.Columns, v.Line)
		if !may {
			continue
		}
		stored, err := t.unlikelyStored(ask)
		if err != nil {
			return err
		}
		n := 0
		if cell == stored[0] {
			n = 1
		}
		if cell == stored[n] {
			out.Rows[i].Unsent = true // the column holds one value, which identifies nothing
			continue
		}
		again[n] = append(again[n], i)
		cells[i] = cell
	}
	for n, rows := range again {
		if rows == nil {
			continue
		}
		read, err := t.readAgain(c, ask, n, win, records, settings)
		if err != nil {
			return err
		}
		for _, i := range rows {
			line := span(read, i)
			if line == nil {
				return unsentError("the second read exported no bytes for a record")
			}
			cell, _ := ask.Read(read.ExportColumns, line)
			out.Rows[i].Unsent = cell != cells[i]
		}
	}
	return nil
}

// unsentCause is why a record is declined whose dedupe id markUnsent had no answer for.
func (c *cursor) unsentCause(err error) string {
	return fmt.Sprintf("chtypes could not say which records sent %q: %s", c.opts.Unsent.Name, callCode(err))
}

// readAgain is the window win, a number of records, with ask's n-th unlikely
// value as its column's default.
func (t *Table) readAgain(c *cursor, ask *UnsentColumn, n int, win []byte, records int, settings map[string]string) (chtypes.BatchResult, error) {
	value, _ := unlikely(ask.Type, spellings[c.format], n)
	defaults := []chtypes.ColumnDefault{{Name: ask.Name, Value: value}}
	if t.role != nil {
		defaults = append(defaults, t.role.columnDefaults(c.format)...)
	}
	var limits []chtypes.RowsOption
	if c.whole {
		limits = append(limits, chtypes.WithMemoryLimit(wholeMemory))
	}
	// The column's cell doesn't depend on the others, so any table with the same
	// columns to read has the answer, if it accepts the window. The columns' types
	// alone do for nearly every table. Where another column left out has no other
	// value that fits than its DEFAULT's, the table itself does, unless a CHECK or
	// an expression refuses this column's value. The last keeps the DEFAULTs and
	// drops what can refuse, but finding that takes many compiles.
	listed := slices.Concat(limits, []chtypes.RowsOption{chtypes.WithColumns(t.listedColumns(c.format))})
	var err error
	for _, from := range []struct {
		schema func() *chtypes.Schema
		insert []chtypes.RowsOption
	}{
		{func() *chtypes.Schema { return t.c.alone.schema("") }, listed},
		{func() *chtypes.Schema { return t.c.schema }, append(t.insertOptions(c.format), limits...)},
		{func() *chtypes.Schema { return t.c.alone.schema(ask.Name) }, listed},
	} {
		schema := from.schema()
		if schema == nil {
			continue
		}
		var read chtypes.BatchResult
		read, err = exportFrom(schema, c.format, win, settings, append(from.insert, chtypes.WithColumnDefaults(defaults)), nil)
		if err == nil && exportedAll(read, records) {
			return read, nil
		}
	}
	if err == nil {
		err = unsentError("the second read gave no verdict")
	}
	return chtypes.BatchResult{}, err
}

// exportedAll reports whether read accepted and exported all of its records.
func exportedAll(read chtypes.BatchResult, records int) bool {
	return read.Outcome == chtypes.Accepted && read.ExportDeclined == "" && len(read.Rows) == records
}

// alone is a table's columns without its CHECKs and keys, for markUnsent.
type alone struct {
	cols    []colDecl
	compile func(cols []colDecl) (*compiled, string)
	reads   func(cols []colDecl, name string) bool // readBy, any kind
	probing time.Duration                          // how long schema may go on asking reads
	tables  sync.Map                               // *lazyTable, by schema's argument
	typed   lazyTable                              // typedOnly's
	hashed  lazyTable                              // hashes'
	stored  sync.Map                               // unlikelyStored's answers, by column
}

// readsProbing is alone.probing: a compile is a millisecond or a few, and other
// requests for the table wait for all of them.
const readsProbing = time.Second

type lazyTable struct {
	once sync.Once
	c    *compiled // nil: it does not compile
}

// schema is the table of those columns less what reads the one named unread, or
// of the insertable ones' types only for ""; nil when it does not compile. It is
// compiled when first asked for, on the server handle the table itself compiled
// on, which outlives it. The caller holds the table's lock.
func (a *alone) schema(unread string) *chtypes.Schema {
	v, _ := a.tables.LoadOrStore(unread, &lazyTable{})
	return a.lazy(v.(*lazyTable), func() []colDecl {
		if unread == "" {
			return typesOnly(a.cols)
		}
		// Out of time, the rest keep their expressions: the table can then
		// refuse the window, which is no answer rather than a wrong one.
		until := time.Now().Add(a.probing)
		return withoutReaders(a.cols, unread, func(cols []colDecl, name string) bool {
			return time.Now().Before(until) && a.reads(cols, name)
		})
	})
}

// lazy is l's table, of the columns that cols returns.
func (a *alone) lazy(l *lazyTable, cols func() []colDecl) *chtypes.Schema {
	l.once.Do(func() { l.c, _ = a.compile(cols()) })
	if l.c == nil {
		return nil
	}
	return l.c.schema
}

func (a *alone) close() {
	a.typed.c.close()
	a.hashed.c.close()
	a.tables.Range(func(_, v any) bool {
		v.(*lazyTable).c.close()
		return true
	})
}

// listedColumns is format's column list, spelled out where a read of the table
// itself needs none: on alone's tables the EPHEMERAL columns are ordinary ones.
func (t *Table) listedColumns(format Format) []string {
	if columns := t.columnList(format); columns != nil {
		return columns
	}
	return t.WireColumns
}

// unlikelyStored is how the export writes ask's two unlikely values, read once
// from a table of that column alone, where no other column has a say. They are
// the same where the column cannot hold two values.
func (t *Table) unlikelyStored(ask *UnsentColumn) (stored [2]string, err error) {
	a := &t.c.alone
	if known, ok := a.stored.Load(ask.Name); ok {
		return known.([2]string), nil
	}
	i := slices.IndexFunc(a.cols, func(c colDecl) bool { return c.Name == ask.Name })
	if i < 0 {
		return stored, unsentError("the table has no such column")
	}
	column, cause := a.compile([]colDecl{{Name: ask.Name, Type: a.cols[i].Type}})
	if cause != "" {
		return stored, unsentError("the column alone did not compile")
	}
	defer column.close()
	settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
	settings = t.withInference(settings, true)
	for n := range stored {
		value, _ := unlikely(ask.Type, asJSON, n)
		read, err := exportFrom(column.schema, FormatJSONEachRow, []byte(`{}`), settings,
			[]chtypes.RowsOption{chtypes.WithColumnDefaults([]chtypes.ColumnDefault{{Name: ask.Name, Value: value}})}, nil)
		if err != nil {
			return stored, err
		}
		if !exportedAll(read, 1) || span(read, 0) == nil {
			return stored, unsentError("the column alone gave no verdict")
		}
		stored[n], _ = ask.Read(read.ExportColumns, span(read, 0))
	}
	a.stored.Store(ask.Name, stored)
	return stored, nil
}

// typesOnly is cols without their expressions, and without the ones the table
// computes.
func typesOnly(cols []colDecl) []colDecl {
	var out []colDecl
	for _, c := range cols {
		if !c.computed() {
			out = append(out, colDecl{Name: c.Name, Type: c.Type})
		}
	}
	return out
}

// withoutReaders is cols without each expression that reads the column named
// unread, or a column that lost its own expression this way. An EPHEMERAL
// column gets its expression as a DEFAULT, since chtypes declines one that no
// expression reads.
func withoutReaders(cols []colDecl, unread string, reads func([]colDecl, string) bool) []colDecl {
	out := slices.Clone(cols)
	types := make([]colDecl, len(cols))
	for i, c := range out {
		types[i] = colDecl{Name: c.Name, Type: c.Type}
		if c.DefaultKind == "EPHEMERAL" {
			out[i].DefaultKind = "DEFAULT"
			if c.DefaultExpression == "" {
				out[i] = types[i]
			}
		}
	}
	gone := []string{unread}
	// drop takes the readers of name among out[from:to] out, by halves: reads is
	// a compile, and few columns read another.
	var drop func(name string, from, to int)
	drop = func(name string, from, to int) {
		part := slices.Concat(types[:from], out[from:to], types[to:])
		switch {
		case !reads(part, name):
		case to-from == 1:
			out[from] = types[from]
			gone = append(gone, types[from].Name)
		default:
			drop(name, from, (from+to)/2)
			drop(name, (from+to)/2, to)
		}
	}
	for ; len(gone) > 0; gone = gone[1:] {
		drop(gone[0], 0, len(out))
	}
	var kept []colDecl
	for i, c := range out {
		if !cols[i].computed() || c.DefaultExpression != "" {
			kept = append(kept, c)
		}
	}
	return kept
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

// unlikely spells one of two values of type typ, n 0 or 1, that few columns
// hold: a record is read again with the one its row does not hold, and the
// first is not the type's zero, so that is one call for nearly every body. They
// are the same for a type of one value.
func unlikely(typ string, as spelling, n int) (value string, ok bool) {
	base := chsql.BaseType(typ)
	if shape, ok := geometry[base]; ok {
		base = shape
	}
	name, args, _ := strings.Cut(strings.TrimSuffix(base, ")"), "(")
	switch name {
	case "Array", "Map", "Tuple":
		return unlikelyOf(name, typeArgs(args), as, n)
	case "JSON":
		return quoteIn(fmt.Sprintf(`{"no value":%d}`, n+1), as, false), true
	case "Dynamic":
		return unlikely("String", as, n)
	case "Variant":
		return unlikely(typeArgs(args)[0], as, n)
	}
	if value, ok = unlikelyScalar(name, args, n); !ok {
		return "", false
	}
	number := strings.TrimRight(name, "0123456789")
	bare := name == "Bool" || as == asQuoted && slices.Contains([]string{"Int", "UInt", "Float", "BFloat", "Decimal"}, number)
	return quoteIn(value, as, !bare), true
}

// unlikelyOf is unlikely for a type made of others.
func unlikelyOf(name string, args []string, as spelling, n int) (string, bool) {
	inner := as
	if as == asTSV || as == asCSV && name != "Tuple" {
		inner = asQuoted
	}
	names, values := make([]string, len(args)), make([]string, len(args))
	for i, arg := range args {
		if name == "Tuple" {
			names[i], arg = elementName(arg)
		}
		v, ok := unlikely(arg, inner, n)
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
	case as == asCSV && value != "true" && value != "false":
		return `"` + strings.ReplaceAll(value, `"`, `""`) + `"`
	case as == asJSON && text:
		return jsonString(value)
	case as == asQuoted && text:
		return `'` + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + `'`
	}
	return value
}

// unlikelyScalar is unlikely's value for a type that holds no other.
func unlikelyScalar(name, args string, n int) (string, bool) {
	switch name {
	case "Bool":
		return strconv.FormatBool(n == 0), true
	case "String":
		return fmt.Sprintf("\x01no value %d\x01", n), true
	case "FixedString":
		return "\x01\x02"[n : n+1], true
	case "Enum8", "Enum16":
		// ClickHouse writes the elements in the order of their numbers, and
		// stores the first for a value left out.
		elements := typeArgs(args)
		return enumName(elements[max(len(elements)-1-n, 0)])
	case "UUID":
		return fmt.Sprintf("00000000-0000-0000-0000-%012d", 113+n), true
	case "IPv4":
		return fmt.Sprintf("0.0.0.%d", 113+n), true
	case "IPv6":
		return fmt.Sprintf("::%d", 113+n), true
	case "Date", "Date32":
		return fmt.Sprintf("1970-04-%d", 23+n), true
	case "DateTime", "DateTime64":
		return fmt.Sprintf("1970-04-%d 00:00:00", 23+n), true
	case "Time", "Time64":
		return fmt.Sprintf("00:01:%d", 53+n), true
	case "Decimal":
		// Its smallest values: a Decimal(4, 4) cannot hold 1.
		_, digits, _ := strings.Cut(args, ",")
		if scale, err := strconv.Atoi(strings.TrimSpace(digits)); err == nil && scale > 0 {
			return "0." + strings.Repeat("0", scale-1) + strconv.Itoa(1+n), true
		}
		return strconv.Itoa(1 + n), true
	}
	if number := strings.TrimRight(name, "0123456789"); number == "Int" || number == "UInt" || number == "Float" || number == "BFloat" || strings.HasPrefix(name, "Interval") {
		return strconv.Itoa(113 + n), true
	}
	return "", false
}

// enumName is the name in an Enum type's element, `'name' = 1`, with the
// escapes ClickHouse writes in a type undone.
func enumName(element string) (name string, ok bool) {
	quoted := strings.TrimPrefix(element, `'`)
	var b strings.Builder
	for i := 0; i < len(quoted); i++ {
		switch c := quoted[i]; {
		case c == '\'':
			return b.String(), len(quoted) < len(element)
		case c != '\\':
			b.WriteByte(c)
		case i+1 < len(quoted):
			i++
			raw, known := map[byte]byte{'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t', '0': 0, '\\': '\\', '\'': '\''}[quoted[i]]
			if !known {
				return "", false
			}
			b.WriteByte(raw)
		}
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
