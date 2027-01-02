package typelayer

import (
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// exportSettings say how a value is written as text. These are the INSERT's, ClickHouse's
// defaults; a row is written for its event under others (parseSettings), so a table that
// they can matter to is judged first (compiled.written).
var exportSettings = map[string]string{
	"date_time_output_format":                   "simple",
	"output_format_json_escape_forward_slashes": "1",
	"output_format_json_quote_denormals":        "0",
}

// exportFrom is the one parse, with insert as its column list and insert options
// (insertOptions).
//
// A row is judged as the INSERT stores it, and then written for its event. One call does
// both without c.written, which else writes the rows that passed.
func exportFrom(c *compiled, format Format, body []byte, settings map[string]string, insert []chtypes.RowsOption, f *chtypes.Filter) (chtypes.BatchResult, error) {
	if f != nil {
		insert = append(slices.Clone(insert), chtypes.WithRowFilter(f))
	}
	if c.written == nil {
		return previewRows(c.schema, format, body, settings, chtypes.JSONCompactEachRow, insert)
	}
	judging, writing := maps.Clone(settings), map[string]string{}
	for name := range exportSettings {
		writing[name] = settings[name]
	}
	maps.Copy(judging, exportSettings)
	res, err := previewRows(c.schema, format, body, judging, chtypes.Native, insert)
	if err != nil || res.Outcome != chtypes.Accepted || res.ExportDeclined != "" {
		return res, err
	}
	var passed []int
	for i, r := range res.Rows {
		if r.Outcome == chtypes.Accepted && (f == nil || r.Verdict != nil && passes(*r.Verdict)) {
			passed = append(passed, i)
		}
	}
	native := res.Payload
	res.Payload, res.Spans = nil, make([]*chtypes.Span, len(res.Rows))
	if len(passed) == 0 {
		return res, nil
	}
	written, err := previewRows(c.written, chtypes.Native, native, writing, chtypes.JSONCompactEachRow, []chtypes.RowsOption{chtypes.WithMemoryLimit(wholeMemory)})
	if err != nil {
		return res, err
	}
	if !exportedAll(written, len(passed)) || !slices.Equal(written.ExportColumns, res.ExportColumns) {
		res.ExportDeclined, res.ExportDeclinedReason, res.ErrCode = "the rows were not written", written.Reason, written.ErrCode
		if written.Outcome == chtypes.Accepted {
			res.ExportDeclinedReason = written.ExportDeclinedReason
		}
		return res, nil
	}
	res.UnsupportedSettings = append(res.UnsupportedSettings, written.UnsupportedSettings...)
	res.Payload = written.Payload
	for n, i := range passed {
		res.Spans[i] = written.Spans[n]
		if r := written.Rows[n]; r.Outcome != chtypes.Accepted { // a value that JSON cannot hold
			r.InputSpan, r.Verdict = res.Rows[i].InputSpan, res.Rows[i].Verdict
			res.Rows[i] = r
		}
	}
	return res, nil
}

// previewRows reads body on schema and exports its rows in the format export.
func previewRows(schema *chtypes.Schema, format Format, body []byte, settings map[string]string, export Format, insert []chtypes.RowsOption) (chtypes.BatchResult, error) {
	return schema.Rows(format, body, append([]chtypes.RowsOption{
		chtypes.WithSettings(settings), chtypes.WithExport(export), chtypes.WithDocFlags(leanDocs),
	}, insert...)...)
}

func passes(verdict chtypes.Verdict) bool {
	ok, _ := verdictBool(verdict)
	return ok
}

// withWritten is c with the table that its rows are written on, of the types that its wire
// columns have, where it needs one. Else it is nil and the cause: one without it would
// judge a row otherwise than the INSERT does.
func (c *compiled) withWritten(lib *chtypes.Library, srv *chtypes.Server) (*compiled, string) {
	var cols []colDecl
	for _, col := range c.desc {
		if col.DefaultKind == "" || col.DefaultKind == "DEFAULT" {
			cols = append(cols, colDecl{Name: col.Name, Type: col.Type})
		}
	}
	if len(cols) == 0 || !writesText(c.stmt, c.desc) {
		return c, ""
	}
	stmt, err := createTable(lib, cols)
	if err == nil {
		c.written, err = lib.CompileTable(stmt, chtypes.OnServer(srv), chtypes.WithSettings(compileSettings), chtypes.WithPosture(chtypes.PostureLoad))
	}
	if err != nil {
		c.written = nil
		c.close()
		return nil, "the table that its rows are written on: " + definitionCause(err)
	}
	return c, ""
}

// writtenAs is withWritten for c, which is made of columns of the table of: one that is
// judged in one call decides for c too, whose own columns may not show why. Where of takes
// two calls and c needs one, nothing in c depends on the exportSettings.
func (c *compiled) writtenAs(of *compiled, lib *chtypes.Library, srv *chtypes.Server) (*compiled, string) {
	if of.written == nil {
		return c, ""
	}
	return c.withWritten(lib, srv)
}

// writesText reports whether a value of the table that stmt creates can depend on the
// exportSettings: an expression may write a value as text, and so does a JSON for an array
// or object at a path that it declares as a String.
func writesText(stmt string, columns []chtypes.Column) bool {
	if slices.ContainsFunc(columns, func(c chtypes.Column) bool { return state.MatchString(withoutQuoted(c.Type)) }) {
		return false // a state is not written and read once more
	}
	for _, c := range columns {
		if _, in, ok := strings.Cut(c.Type, "JSON("); ok && strings.Contains(in, "String") {
			return true
		}
		if c.DefaultKind == "EPHEMERAL" && c.DefaultExpr == "defaultValueOfTypeName("+stringLiteral(c.Type)+")" {
			continue // it has no expression of its own
		}
		if c.DefaultExpr != "" && !strings.EqualFold(c.DefaultExpr, "NULL") && !plainExpression(c.DefaultExpr, textual.MatchString(c.Type)) {
			return true
		}
	}
	return !plainExpression(clausesOf(stmt), false)
}

var (
	state   = regexp.MustCompile(`\bAggregateFunction\b`)
	textual = regexp.MustCompile(`String|JSON|Dynamic|Variant`)
	clause  = regexp.MustCompile(`(?i)\b(?:CHECK|TTL|PROJECTION)\b`)
	named   = regexp.MustCompile(`(?i)\bPROJECTION\s+\w+\s*(\(\s*(?:SELECT|WITH)\b)`) // a projection's own name, before its query
	listed  = func() *regexp.Regexp {                                                 // IN and a list of literals, or of tuples of them
		list := func(element string) string { return `\(\s*` + element + `(?:\s*,\s*` + element + `)*\s*\)` }
		const literal = `[+-]?(?:''|\d[\w.]*|NULL)`
		return regexp.MustCompile(`(?i)\bIN\s*` + list(`(?:`+literal+`|`+list(literal)+`)`))
	}()
	// unsure is a function without its brackets, or a list whose elements are converted to
	// what is before the IN.
	unsure = regexp.MustCompile(`(?i)\b(?:APPLY|IN)\b`)
	called = regexp.MustCompile(`([A-Za-z_]\w*)\s*\(`)
	// textCall matches an expression of a function that gives a String.
	textCall = regexp.MustCompile(`(?i)^\s*(?:hex|lower|upper)\s*\(`)
	word     = regexp.MustCompile(`(?i)\b(?:[a-z_]\w*)\b`)

	// plainCall matches a function, or a word before a list or a group, that writes no value
	// as text.
	plainCall = regexp.MustCompile(`(?i)^(?:` + strings.Join([]string{
		"now", "now64", "today", "yesterday", "generateUUIDv[47]", "rand(?:32|64)?",
		"to(?:Date|Date32|DateTime|DateTime64|UnixTimestamp)", `toUnixTimestamp64\w+`, `toStartOf\w+`, `toYYYYMM\w*`, "to(?:Year|Month|Monday|Hour|Minute|Second)",
		`to(?:U?Int|Float|Decimal)\d+`, "sipHash(?:64|128)", "cityHash64", "xxHash64", "intHash(?:32|64)", "hex",
		`toInterval\w+`, "(?:count|sum|min|max|avg|any)(?:If)?", `uniq\w*`, "length", "empty", "notEmpty", "isNull", "isNotNull", "lower", "upper", "abs", "round", "floor", "ceil", "greatest", "least",
		"if", "multiIf", "coalesce", "ifNull", "and", "or", "not", "when", "then", "else", "check", "ttl", "select", "by", "key", "tuple", "nullable", `\w*MergeTree`,
	}, "|") + `)$`)
)

// plainExpression reports whether expression, of a column that can hold text or not,
// writes no value as text. Unknown functions may.
func plainExpression(expression string, text bool) bool {
	expression = listed.ReplaceAllString(withoutQuoted(expression), "")
	if text && word.MatchString(expression) && !textCall.MatchString(expression) {
		return false // the column converts what the expression gives it
	}
	for _, call := range called.FindAllStringSubmatch(expression, -1) {
		if !plainCall.MatchString(call[1]) {
			return false
		}
	}
	return !strings.Contains(expression, "||") && !strings.Contains(expression, "::") && !unsure.MatchString(expression)
}

// clausesOf is stmt from its first CHECK, TTL or projection on, without what is in quotes.
// An INSERT computes these under its own settings. It goes on to the end of stmt, for where
// one of them ends need not be found: what is none of their expressions can only add a
// second call.
func clausesOf(stmt string) string {
	stmt = withoutQuoted(stmt)
	at := clause.FindStringIndex(stmt)
	if at == nil {
		return ""
	}
	return named.ReplaceAllString(stmt[at[0]:], "$1")
}

// stringLiteral is s as ClickHouse writes it in a statement.
func stringLiteral(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(s) + "'"
}

// withoutQuoted is sql with a name for each quoted one, with no text in its strings and
// without its comments.
func withoutQuoted(sql string) string {
	var b strings.Builder
	from := 0
	for _, span := range chsql.Opaque(sql) {
		b.WriteString(sql[from:span.Start])
		switch q := sql[span.Start]; {
		case span.Comment:
			b.WriteByte(' ')
		case q == '\'' || q == '$':
			b.WriteString("''")
		default:
			b.WriteString("quoted")
		}
		from = span.End
	}
	return b.String() + sql[from:]
}
