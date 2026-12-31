//go:build integration

package typelayer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// inferredValues are values whose type ClickHouse finds by their text, one of each
// kind and the ones at an edge between two.
var inferredValues = []string{
	`1`, `-1`, `1.5`, `2.0`, `-0.0`, `1e20`, `0.1`, `9007199254740993`, `9223372036854775807`, `18446744073709551615`, `true`,
	`"x"`, `"5"`, `"1.5"`, `"a\u002db"`, `"2021-01-01"`, `"2021-01-01 00:00:00"`, `"2021-01-01T00:00:00Z"`, `"2021-01-01T00:00:00.5Z"`, `"1920-01-01 00:00:00"`, `"01/02/2021"`, `"01/02/21"`, `"12:34:56"`, `"Dec 25"`,
	`null`, `{}`, `{"b":1}`, `{"b":2.0}`, `{"b":"x"}`, `{"b":"2021-01-01 00:00:00"}`, `{"b":2.0,"b":1}`, `[]`, `[1]`, `[2.0]`, `["x"]`, `["2021-01-01 00:00:00"]`, `[null]`, `[true]`,
}

// TestIngest_StoredAsTheBodyWouldBe: the INSERT of an accepted record stores what
// an INSERT of the client's own body does, down to the type of each value, alone
// and beside another record, and the event shows what it stores alone.
func TestIngest_StoredAsTheBodyWouldBe(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "few", Type: "JSON(max_dynamic_paths=1, max_dynamic_types=1)"},
		{Name: "p", Type: "JSON(a Dynamic)"},
		{Name: "t", Type: "JSON(at DateTime64(3), n Float64)"},
		{Name: "d", Type: "Dynamic"},
		{Name: "l", Type: "Array(Dynamic)"},
		{Name: "m", Type: "Map(String, Dynamic)"},
		{Name: "v", Type: "Variant(Bool, DateTime64(3), Float64, Int64, String)"},
	}
	recordOf := func(column, value string) string {
		switch column {
		case "d", "v":
			return fmt.Sprintf(`{%q:%s}`, column, value)
		case "l":
			return fmt.Sprintf(`{%q:[%s]}`, column, value)
		default:
			return fmt.Sprintf(`{%q:{"a":%s}}`, column, value)
		}
	}
	random := rand.New(rand.NewPCG(7, 1)) //nolint:gosec // the same values in every run
	pick := func() string { return inferredValues[random.IntN(len(inferredValues))] }
	values := append([]string(nil), inferredValues...)
	for range 40 {
		values = append(values,
			fmt.Sprintf(`[%s,%s]`, pick(), pick()),
			fmt.Sprintf(`[[%s,%s],%s]`, pick(), pick(), pick()),
			fmt.Sprintf(`[[%s],[%s],[%s]]`, pick(), pick(), pick()),
			fmt.Sprintf(`[{"b":%s},{"b":%s}]`, pick(), pick()),
			fmt.Sprintf(`{"b":[%s,%s],"c":{"d":%s}}`, pick(), pick(), pick()))
	}
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.Name
	}

	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		shown, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
		maps.Copy(shown, InsertSettings())
		// stored is what one INSERT of body stores in column, types and all.
		stored := func(format Format, column, body string) string {
			res, err := tbl.c.schema.Insert(format, []byte(body), chtypes.Native, chtypes.WithSettings(InsertSettings()), chtypes.WithColumns([]string{column}))
			require.NoError(t, err)
			if res.Outcome != chtypes.Accepted {
				return "refused"
			}
			return string(res.Output)
		}
		for i, column := range names {
			t.Run(columns[i].Type, func(t *testing.T) {
				type row struct{ sent, line string }
				var rows []row
				for _, value := range values {
					record := recordOf(column, value)
					b := ingestSource(t, eng, RoleShape{}, record)
					own := stored(FormatJSONEachRow, column, record)
					if b.Refused != nil {
						assert.Equal(t, "refused", own, record)
						continue
					}
					require.Len(t, b.Rows, 1, "%s: %s", record, b.Declined)
					require.NotNil(t, b.Rows[0].Line, "%s: %s", record, b.Rows[0].Message)
					require.Equal(t, names, b.Columns)
					line := fmt.Sprintf("[%s]", tbl.cells(storedLine(t, names, b.Rows[0]))[i])
					assert.Equal(t, own, stored(chtypes.JSONCompactEachRow, column, line), "%s goes as %s", record, line)
					res, err := exportFrom(tbl.c.schema, FormatJSONEachRow, []byte(record), shown, nil, nil)
					require.NoError(t, err)
					assert.Equal(t, string(tbl.cells(span(res, 0))[i]), string(tbl.cells(b.Rows[0].Line)[i]), "the event of %s", record)
					rows = append(rows, row{record, line})
				}
				for _, a := range rows[:min(len(rows), len(inferredValues))] {
					for _, b := range rows[:min(len(rows), len(inferredValues))] {
						own, got := stored(FormatJSONEachRow, column, a.sent+"\n"+b.sent), stored(chtypes.JSONCompactEachRow, column, a.line+"\n"+b.line)
						assert.NotEqual(t, "refused", got, "%s beside %s", a.line, b.line)
						assert.Equal(t, own, got, "%s beside %s", a.sent, b.sent)
					}
				}
			})
		}
	})
}

// TestIngest_PairsStoredAsTheBodyWouldBe is the same for two columns in one record and
// for CSV and TSV too, over random values, among them keys sent twice and fields that
// only one of the formats reads: accepted records are stored as an INSERT of the client's
// own bodies stores them, one alone, two of one request and two of two requests. No
// record of JSON is refused but one with a key twice.
func TestIngest_PairsStoredAsTheBodyWouldBe(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(62, 17)) //nolint:gosec // the same values in every run
	bodies := map[Format]func(p, q string) string{
		FormatJSONEachRow: func(p, q string) string { return fmt.Sprintf(`{"p":%s,"q":%s}`, p, q) + "\n" },
		FormatCSV: func(p, q string) string {
			quoted := strings.NewReplacer(`"`, `""`)
			return `"` + quoted.Replace(p) + `","` + quoted.Replace(q) + `"` + "\n"
		},
		FormatTSV: func(p, q string) string { return strings.ReplaceAll(p+"\t"+q, `\`, `\\`) + "\n" },
	}
	for _, types := range [][2]string{
		{"JSON", "Array(Dynamic)"},
		{"JSON(t DateTime, a Dynamic)", "Array(Variant(Bool, UInt8))"},
		{"Tuple(t DateTime, a Dynamic)", "Variant(Array(Float64), UInt8)"},
		{"Tuple(t DateTime, a JSON)", "Array(Float64)"},
		{"Map(DateTime, Dynamic)", "Variant(JSON, DateTime)"},
		{"Map(DateTime, JSON)", "Array(Tuple(DateTime, JSON))"},
		{"Map(String, Tuple(t DateTime, a Dynamic))", "Map(String, JSON(t DateTime))"},
		{"JSON(a Tuple(t DateTime, x Dynamic))", "JSON(a Array(Tuple(t DateTime, x Dynamic)))"},
		{"JSON(max_dynamic_paths=2)", "JSON(t DateTime, a JSON)"},
		{"JSON(a Dynamic, b Dynamic)", "JSON(a Array(Dynamic))"},
	} {
		values := make([][2]string, 250)
		for i := range values {
			values[i] = [2]string{randomValue(random, types[0], 2), randomValue(random, types[1], 2)}
		}
		t.Run(types[0]+" and "+types[1], func(t *testing.T) {
			t.Parallel()
			onEachLine(t, []discovery.Column{{Name: "p", Type: types[0]}, {Name: "q", Type: types[1]}}, func(t *testing.T, eng *Engine, line string) {
				tbl := tableOf(t, eng, tenant.Default, "src")
				same := func(way string, format Format, sent, lines string) {
					settings := InsertSettings()
					settings["input_format_csv_detect_header"], settings["input_format_tsv_detect_header"] = "0", "0"
					own, err := tbl.c.schema.Insert(format, []byte(sent), chtypes.Native, chtypes.WithSettings(settings))
					require.NoError(t, err)
					got, err := tbl.c.schema.Insert(chtypes.JSONCompactEachRow, []byte(lines), chtypes.Native, chtypes.WithSettings(settings))
					require.NoError(t, err)
					if way == "two requests" && own.Outcome == chtypes.Rejected {
						return // which an INSERT of the bodies would not store together
					}
					if string(own.Output) != string(got.Output) && !asFirstValues(t, tbl, format, sent, lines, settings) {
						assert.Equal(t, string(own.Output), string(got.Output), "%s: %s goes as %s", way, sent, lines)
					}
				}
				ingested := func(format Format, body string) (lines []string) {
					b, err := tbl.IngestWith(format, IngestOptions{StrictPositional: true}, []byte(body))
					require.NoError(t, err)
					for _, row := range b.Rows {
						if row.Line == nil {
							assert.True(t, format != FormatJSONEachRow || keyTwice(t, body), "%s: %s", body, row.Message)
							return nil
						}
						lines = append(lines, string(storedLine(t, b.Columns, row))+"\n")
					}
					return lines
				}
				for format, body := range bodies {
					accepted := 0
					// ClickHouse takes the type of these from the values read with them, so one
					// INSERT alone is no reference.
					skip := func(v [2]string) bool {
						past64 := strings.Contains(v[0]+v[1], "18446744073709551616")
						if format == FormatJSONEachRow || types[1] != "Array(Dynamic)" {
							return past64 && line == "26.3"
						}
						return past64 || strings.Contains(v[1], "1e20") || strings.Contains(v[1], "1e400") || strings.Contains(v[1], "{") || strings.Count(v[1], "[") > 1
					}
					var before, beforeLine string
					var last [2]string // the values of before
					for _, v := range values {
						if skip(v) {
							continue
						}
						sent := body(v[0], v[1])
						lines := ingested(format, sent)
						if len(lines) != 1 {
							if accepted > 0 { // no record is refused but for one of its values
								assert.False(t, len(ingested(format, body(v[0], last[1]))) == 1 && len(ingested(format, body(last[0], v[1]))) == 1, "%s: each value of %s is accepted without the other", line, sent)
							}
							continue
						}
						same("alone", format, sent, lines[0])
						if accepted++; accepted > 1 {
							same("two requests", format, before+sent, beforeLine+lines[0])
							if both := ingested(format, before+sent); len(both) == 2 {
								same("one request", format, before+sent, both[0]+both[1])
							}
						}
						before, beforeLine, last = sent, lines[0], v
					}
					if format == FormatJSONEachRow {
						assert.Greater(t, accepted, 20)
					}
				}
			})
		})
	}
}

// TestIngest_ValidRecordsAreAccepted: a record that ClickHouse stores is answered 422
// only where its row would be stored as something else. Each value is in every type that
// can hold it, in every format, with and without the column's DEFAULT.
func TestIngest_ValidRecordsAreAccepted(t *testing.T) {
	t.Parallel()
	type class struct {
		typ, def string
		values   []string // JSON
		texts    []string // a CSV or TSV field that is not JSON
	}
	times := []string{`"2021-01-01 00:00:00"`, `"2021-01-01"`, `"2021-01-01T00:00:00Z rest"`, `"12:00:00 start"`}
	var classes []class
	for _, c := range []class{
		{typ: "Variant(JSON, String)", values: append([]string{`{"x":"2021-01-01 00:00:00"}`, `{"x":20.0}`, `"x"`}, times...), texts: []string{`2021-01-01 00:00:00`, `2021-01-01`, `12:00:00 start`, `x`}},
		{typ: "Variant(DateTime, JSON)", values: []string{`"2021-01-01 00:00:00"`, `{"x":"2021-01-01"}`}, texts: []string{`2021-01-01 00:00:00`}},
		{typ: "JSON(s String, t DateTime)", values: []string{`{"s":"2021-01-01 00:00:00"}`, `{"t":"2021-01-01 00:00:00","s":"12:00:00 start"}`, `{"x":"2021-01-01"}`}},
		{typ: "JSON(a.t DateTime)", values: []string{
			`{"a":[1.0]}`, `{"a":["x"],"b":1.0}`, `{"a":["x"],"b":"2021-01-01 00:00:00"}`, `{"a":[{"t":1.0},{"t":"x"}]}`, `{"a":[[1.0]]}`, `{"a":1.0}`, `{"a":{"t":"2021-01-01 00:00:00","u":1.0}}`, `{"a":{"u":[{"t":1.0}]}}`, `{"a":null,"b":1.0}`, `{"a":[]}`,
		}},
		{typ: "JSON(a.b.t DateTime, a.c Array(DateTime))", values: []string{`{"a":[{"b":[1.0]}]}`, `{"a":{"b":[{"t":1.0}],"c":["2021-01-01 00:00:00"],"d":2.0}}`, `{"a":{"b":["x",{"t":2.0}]},"b":[2.0]}`}},
	} {
		in := func(typ string, wrap func(string) string) class {
			made := class{typ: typ}
			for _, value := range c.values {
				made.values = append(made.values, wrap(value))
			}
			return made
		}
		classes = append(classes, c,
			in("Array("+c.typ+")", func(v string) string { return `[` + v + `]` }),
			in("Array("+c.typ+")", func(v string) string { return `[` + v + `,` + c.values[0] + `]` }),
			in("Map(String, "+c.typ+")", func(v string) string { return `{"k":` + v + `}` }),
			in("Tuple(x "+c.typ+", s String)", func(v string) string { return `{"x":` + v + `,"s":"2021-01-01 00:00:00"}` }),
			in("Tuple(x "+c.typ+", d Dynamic)", func(v string) string { return `{"x":` + v + `,"d":20.0}` }))
		if strings.HasPrefix(c.typ, "JSON") {
			classes = append(classes, in("Nullable("+c.typ+")", func(v string) string { return v }))
		}
	}
	for _, c := range []class{
		{typ: "JSON", def: `'{"x":"2021-01-01 00:00:00"}'`},
		{typ: "Array(JSON)", def: `['{"x":1}']`},
		{typ: "JSON(t DateTime)", def: `'{"t":"2021-01-01 00:00:00","x":[1]}'`},
		{typ: "Map(String, JSON)", def: `map('k', '{"x":"2021-01-01"}')`},
		{typ: "Array(Float64)", def: "[1.5]"},
		{typ: "Float64", def: "0.1"},
		{typ: "Tuple(a Float64, b String)", def: "(1.5, 'x')"},
		{typ: "Map(String, Float64)", def: "map('k', 1.5)"},
		{typ: "Dynamic", def: "'x'"},
		{typ: "Array(Dynamic)", def: "[1, 2]"},
		{typ: "Variant(JSON, String)", def: "'2021-01-01 00:00:00'"},
		{typ: "Variant(Float64, String)", def: "'x'"},
		{typ: "JSON", def: `concat('{"id":"', toString(generateUUIDv4()), '"}')`},
		{typ: "JSON", def: `concat('{"ms":', toString(toUnixTimestamp64Milli(now64(3))), '}')`},
		{typ: "Float64", def: "rand64() / 7"},
		{typ: "Float64", def: "toUnixTimestamp64Milli(now64(3))"},
		{typ: "Array(Dynamic)", def: "[now()]"},
		{typ: "Array(Dynamic)", def: "[toString(generateUUIDv4())]"},
		{typ: "Map(String, Float64)", def: "map('k', rand64() / 7)"},
	} {
		c.values, c.texts = []string{`null`, ""}, []string{``, `\N`}
		classes = append(classes, c)
	}

	tables := make([]*discovery.TableSchema, len(classes))
	for i, c := range classes {
		v := discovery.Column{Name: "v", Type: c.typ, Position: 2}
		if c.def != "" {
			v.DefaultKind, v.DefaultExpression = "DEFAULT", c.def
		}
		tables[i] = &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{{Name: "id", Type: "UInt8", Position: 1}, v}}
	}
	onEachLine(t, []discovery.Column{{Name: "id", Type: "UInt8"}}, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("classes")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for i, c := range classes {
			as := &asInserted{t: t, tbl: tableOf(t, eng, who, tables[i].Name), what: line + ": " + c.typ + " " + c.def, computed: c.def != ""}
			for _, value := range c.values {
				as.check(FormatJSONEachRow, jsonRecord(value))
				if c.def == "" {
					as.check(FormatCSVWithNames, csvRecord(quotedCSV(value)))
					as.check(FormatTSVWithNames, tsvRecord(strings.ReplaceAll(value, `\`, `\\`)))
				}
			}
			for _, text := range c.texts {
				as.check(FormatCSVWithNames, csvRecord(text))
				if text != "" || c.def == "" { // which takes no DEFAULT in TSV
					as.check(FormatTSVWithNames, tsvRecord(text))
				}
			}

		}
	})
}

// jsonRecord, csvRecord and tsvRecord are a body of records of a table (id, v), of each
// of values one; a JSON record of "" leaves v out.
func jsonRecord(values ...string) (body string) {
	for _, value := range values {
		if value != "" {
			value = `,"v":` + value
		}
		body += `{"id":1` + value + "}\n"
	}
	return body
}

func csvRecord(fields ...string) string {
	return "id,v\n1," + strings.Join(fields, "\n1,") + "\n"
}

func tsvRecord(fields ...string) string {
	return "id\tv\n1\t" + strings.Join(fields, "\n1\t") + "\n"
}

func quotedCSV(text string) string { return `"` + strings.ReplaceAll(text, `"`, `""`) + `"` }

// asInserted holds a table's answers to an INSERT of the client's own body.
type asInserted struct {
	t        *testing.T
	tbl      *Table
	what     string
	computed bool // the record's value is a DEFAULT, which each INSERT computes again
	unjudged int  // the declined records that check cannot say more of
}

// asFirstValues reports whether lines are stored as sent, records of JSON or of JSON in
// CSV or TSV fields, is without the second value of each key that an object has twice,
// which a Tuple does not store. A JSON around the Tuple keeps its type. It follows the
// server's answer: an INSERT of the body with both values stores the first one.
func asFirstValues(t *testing.T, tbl *Table, format Format, sent, lines string, settings map[string]string) bool {
	t.Helper()
	values, write := []string{}, func(first []string) string { return strings.Join(first, "\n") + "\n" }
	if format == FormatJSONEachRow {
		for dec := json.NewDecoder(strings.NewReader(sent)); dec.More(); {
			var record json.RawMessage
			require.NoError(t, dec.Decode(&record))
			values = append(values, string(record))
		}
	} else if records, _ := fieldRows(format, []byte(sent)); format == FormatCSV || format == FormatTSV {
		for _, record := range records {
			for _, field := range record {
				values = append(values, field.text)
			}
		}
		write = func(first []string) (body string) {
			for record := range slices.Chunk(first, len(records[0])) {
				if format == FormatTSV {
					body += strings.ReplaceAll(strings.Join(record, "\t"), `\`, `\\`) + "\n"
					continue
				}
				for i, value := range record {
					record[i] = quotedCSV(value)
				}
				body += strings.Join(record, ",") + "\n"
			}
			return body
		}
	}
	if !slices.ContainsFunc(values, func(value string) bool { return keyTwice(t, value) }) {
		return false
	}
	got, err := tbl.c.schema.Insert(chtypes.JSONCompactEachRow, []byte(lines), chtypes.Native, chtypes.WithSettings(settings))
	require.NoError(t, err)
	for kept := range 4 {
		first := make([]string, len(values))
		for i, value := range values {
			first[i] = firstValues(t, json.RawMessage(value), kept)
		}
		own, err := tbl.c.schema.Insert(format, []byte(write(first)), chtypes.Native, chtypes.WithSettings(settings))
		require.NoError(t, err)
		if own.Outcome == chtypes.Accepted && string(own.Output) == string(got.Output) {
			return true
		}
	}
	return false
}

// firstValues is value without the second value of each key that an object in it has
// twice, but in the outer ones, as many as kept says.
func firstValues(t *testing.T, value json.RawMessage, kept int) string {
	t.Helper()
	if value[0] != '{' && value[0] != '[' {
		return string(value)
	}
	dec, seen, of := json.NewDecoder(bytes.NewReader(value)), map[string]bool{}, []string{}
	_, err := dec.Token()
	require.NoError(t, err)
	for dec.More() {
		text, twice := "", false
		if from := dec.InputOffset(); value[0] == '{' {
			key, err := dec.Token()
			require.NoError(t, err)
			text = strings.TrimLeft(string(value[from:dec.InputOffset()]), ", \n") + ":"
			twice, seen[key.(string)] = seen[key.(string)], true
		}
		var in json.RawMessage
		require.NoError(t, dec.Decode(&in))
		if !twice || kept > 0 {
			of = append(of, text+firstValues(t, in, kept-1))
		}
	}
	return string(value[0]) + strings.Join(of, ",") + string(value[len(value)-1])
}

// native is what one INSERT of body stores, types and all, "" when it is refused.
func (as *asInserted) native(format Format, body string) string {
	res, err := as.tbl.c.schema.Insert(format, []byte(body), chtypes.Native, chtypes.WithSettings(InsertSettings()))
	require.NoError(as.t, err)
	if res.Outcome != chtypes.Accepted {
		return ""
	}
	return string(res.Output)
}

// exported is body's rows as ClickHouse writes them, which is how they are stored where
// they have no text of the client's.
func (as *asInserted) exported(format Format, body string) string {
	shown, _ := parseSettings(format, IngestOptions{})
	res, err := exportFrom(as.tbl.c.schema, format, []byte(body), as.tbl.withInference(shown, true), nil, nil)
	require.NoError(as.t, err)
	return string(res.Payload)
}

// timeDay matches the day of a time that ClickHouse wrote.
var timeDay = regexp.MustCompile(`\d{4}-\d\d-\d\d`)

// check ingests sent, a body of one record, and reports whether it was accepted. An
// accepted record is stored as an INSERT of sent stores it. A declined one would not be
// if it went as exported, alone or beside another record: with has two bodies of both,
// the other one first and last, and the other one alone. An accepted one is stored as an
// INSERT of the client's bodies stores it there too.
func (as *asInserted) check(format Format, sent string, with ...string) bool {
	as.t.Helper()
	what := fmt.Sprintf("%s as %s", as.what, sent)
	stores := as.native(format, sent)
	b, err := as.tbl.IngestWith(format, IngestOptions{}, []byte(sent))
	require.NoError(as.t, err, what)
	if b.Refused != nil || stores == "" {
		assert.Equal(as.t, b.Refused != nil, stores == "", "%s: %+v", what, b)
		return false
	}
	require.Len(as.t, b.Rows, 1, "%s: %s", what, b.Declined)
	row := b.Rows[0]
	if row.Line == nil {
		cell := as.exported(format, sent)
		if days := timeDay.FindAllString(cell, -1); format != FormatJSONEachRow && len(slices.Compact(slices.Sorted(slices.Values(days)))) < len(days) {
			as.unjudged++ // two times that a field in a field does not tell apart
			return false
		}
		if len(with) == 3 && timeDay.MatchString(cell) && (with[2] == sent || as.tbl.c.source.cappedAt("v", nil)) {
			as.unjudged++ // the other record has no text for its time, or one that can have no place
			return false
		}
		right := !as.computed && as.native(chtypes.JSONCompactEachRow, cell) != stores
		if len(with) == 3 && !right {
			other := as.exported(format, with[2])
			for i, cells := range []string{other + cell, cell + other} {
				both := as.native(format, with[i])
				if both == "" { // the type does not take a text there
					as.unjudged++
					return false
				}
				right = right || as.native(chtypes.JSONCompactEachRow, cells) != both
			}
		}
		assert.True(as.t, right, "%s: %s beside %q", what, row.Message, with)
		return false
	}
	line := string(storedLine(as.t, b.Columns, row)) + "\n"
	if atRangeEnd([]byte(line)) {
		return true // a time past its type's range is stored as the one it is shown as
	}
	got := as.native(chtypes.JSONCompactEachRow, line)
	if as.computed { // the INSERT gets the value that was judged, and computes none
		assert.Equal(as.t, as.tbl.cells(row.Line), as.tbl.cells([]byte(line)), what)
		assert.Empty(as.t, row.Source, what)
		stores = as.native(chtypes.JSONCompactEachRow, line)
		assert.NotEmpty(as.t, stores, what)
	}
	if stores != got && (as.computed || !asFirstValues(as.t, as.tbl, format, sent, line, InsertSettings())) {
		assert.Equal(as.t, stores, got, "%s goes as %s", what, line)
	}
	if len(with) == 3 {
		if b, err = as.tbl.IngestWith(format, IngestOptions{}, []byte(with[2])); err == nil && len(b.Rows) == 1 && b.Rows[0].Line != nil {
			other := string(storedLine(as.t, b.Columns, b.Rows[0])) + "\n"
			for i, lines := range []string{other + line, line + other} {
				own, got := as.native(format, with[i]), as.native(chtypes.JSONCompactEachRow, lines)
				if own != got && !asFirstValues(as.t, as.tbl, format, with[i], lines, InsertSettings()) {
					assert.Equal(as.t, own, got, "%s beside another record goes as %s", what, lines)
				}
			}
		}
	}
	return true
}

// TestIngest_RandomRecordsAsInserted is the same for random values in columns of random
// types, with and without a DEFAULT, in every way that a format can write them, and beside
// a number or a Tuple, which CSV has in two fields.
func TestIngest_RandomRecordsAsInserted(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(91, 3)) //nolint:gosec // the same values in every run
	var tables []*discovery.TableSchema
	var values [][][2]string
	for i := range 60 {
		v := randomColumn(random)
		id := discovery.Column{Name: "id", Type: []string{"UInt8", "Point"}[i%2], Position: 1}
		tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{id, v}})
		values = append(values, nil)
		for range 25 {
			value, other := randomPair(random, v.Type, 2)
			values[i] = append(values[i], [2]string{value, other})
		}
	}
	onEachLine(t, []discovery.Column{{Name: "id", Type: "UInt8"}}, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("random")
		eng.Bind(who, line+".1.1", "UTC", tables)
		accepted, unjudged := map[Format]int{}, 0
		asPoint := strings.NewReplacer("\n1,", "\n1,2,", "\n1\t", "\n(1,2)\t", `{"id":1`, `{"id":[1,2]`).Replace
		for i, table := range tables {
			records := func(bodies []recordBody) []recordBody {
				for n, body := range bodies {
					if i%2 == 1 {
						bodies[n].sent = asPoint(body.sent)
						for w, with := range body.with {
							body.with[w] = asPoint(with)
						}
					}
				}
				return bodies
			}
			v := table.Columns[1]
			as := &asInserted{t: t, tbl: tableOf(t, eng, who, table.Name), what: line + ": " + v.Type}
			for _, pair := range values[i] {
				switch {
				case past64(pair[0]) && line == "26.3":
					continue // its type is taken from the values read with it, so one INSERT is no reference
				case pair[0] == "null" && v.DefaultExpression != "":
					continue // one of defaultRecords
				}
				for _, body := range records(recordsOf(v.Type, pair[0], pair[1])) {
					if as.check(body.format, body.sent, body.with...) {
						accepted[body.format]++
					}
				}
			}
			if v.DefaultExpression != "" {
				as.computed = true
				for _, body := range records(slices.Clone(defaultRecords)) {
					as.check(body.format, body.sent)
				}
			}
			unjudged += as.unjudged
		}
		assert.Less(t, unjudged, 200)
		for _, format := range []Format{FormatJSONEachRow, FormatCSVWithNames, FormatTSVWithNames} {
			assert.Greater(t, accepted[format], 300, format)
		}
	})
}

// past64 reports whether value has an integer that no 64 bits hold.
func past64(value string) bool { return strings.Contains(value, "18446744073709551616") }

// recordBody is a body of one record, and with ones of that record and another, which has
// a text for each of its times (check).
type recordBody struct {
	format Format
	sent   string
	with   []string
}

func besideTexts(format Format, body func(...string) string, value, other string) recordBody {
	return recordBody{format, body(value), []string{body(other, value), body(value, other), body(other)}}
}

// recordsOf is value, JSON, for a column of typ in each way to send it, beside other.
func recordsOf(typ, value, other string) []recordBody {
	tsv := strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\n", `\n`).Replace
	text, otherText := fieldText(typ, json.RawMessage(value), 0), fieldText(typ, json.RawMessage(other), 0)
	var bodies []recordBody
	if fields, others := tupleFields(typ, value), tupleFields(typ, other); fields != "" && others != "" {
		bodies = append(bodies, besideTexts(FormatCSVWithNames, csvRecord, fields, others))
	}
	return append(bodies,
		besideTexts(FormatJSONEachRow, jsonRecord, value, other),
		besideTexts(FormatCSVWithNames, csvRecord, quotedCSV(value), quotedCSV(other)),
		besideTexts(FormatCSVWithNames, csvRecord, quotedCSV(text), quotedCSV(otherText)),
		besideTexts(FormatCSVWithNames, csvRecord, text, otherText),
		besideTexts(FormatCSVWithNames, csvRecord, quotedCSV(text)+",", quotedCSV(otherText)+","),
		besideTexts(FormatTSVWithNames, tsvRecord, tsv(value), tsv(other)),
		besideTexts(FormatTSVWithNames, tsvRecord, tsv(text), tsv(otherText)),
	)
}

// tupleFields is value, JSON, as the fields that CSV has for a Tuple, "" for another type
// or a value with other elements than typ.
func tupleFields(typ, value string) string {
	name, args, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	if name != "Tuple" {
		return ""
	}
	var values []json.RawMessage
	if json.Unmarshal([]byte(value), &values) != nil {
		dec := json.NewDecoder(strings.NewReader(value))
		if token, _ := dec.Token(); token != json.Delim('{') {
			return ""
		}
		for dec.More() {
			_, _ = dec.Token()
			var field json.RawMessage
			_ = dec.Decode(&field)
			values = append(values, field)
		}
	}
	elements := typeArgs(args)
	if len(values) != len(elements) {
		return ""
	}
	fields := make([]string, len(values))
	for i, element := range elements {
		_, element = elementName(element)
		if fields[i] = tupleFields(element, string(values[i])); fields[i] == "" {
			fields[i] = quotedCSV(fieldText(element, values[i], 0))
		}
	}
	return strings.Join(fields, ",")
}

// defaultRecords take the DEFAULT of v.
var defaultRecords = []recordBody{
	{format: FormatJSONEachRow, sent: jsonRecord("")},
	{format: FormatJSONEachRow, sent: jsonRecord("null")},
	{format: FormatCSVWithNames, sent: csvRecord("")},
	{format: FormatCSVWithNames, sent: csvRecord(`\N`)},
	{format: FormatTSVWithNames, sent: tsvRecord(`\N`)},
}

// fieldText is value, JSON, as ClickHouse writes one of typ in a CSV or TSV field: a
// tuple in parentheses, and what is in an array, map or tuple in single quotes.
func fieldText(typ string, value json.RawMessage, depth int) string {
	name, args, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	in := typeArgs(args)
	quoted := func(text string) string {
		if depth == 0 {
			return text
		}
		return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(text) + "'"
	}
	if name == "Nullable" || name == "LowCardinality" {
		return fieldText(args, value, depth)
	}
	of := func(i int) string {
		if name == "Array" {
			return args
		}
		if name == "Tuple" && i < len(in) {
			_, typ := elementName(in[i])
			return typ
		}
		return "Dynamic"
	}
	var list []json.RawMessage
	var text string
	switch {
	case string(value) == "null":
		if depth == 0 {
			return `\N`
		}
		return "NULL"
	case json.Unmarshal(value, &list) == nil && list != nil:
		elements := make([]string, len(list))
		for i, element := range list {
			elements[i] = fieldText(of(i), element, depth+1)
		}
		if name == "Tuple" {
			return "(" + strings.Join(elements, ",") + ")"
		}
		return "[" + strings.Join(elements, ",") + "]"
	case json.Unmarshal(value, &text) == nil:
		return quoted(text)
	case value[0] != '{':
		return string(value)
	case name == "Tuple" || name == "Map":
		var fields []string
		dec := json.NewDecoder(bytes.NewReader(value))
		_, _ = dec.Token()
		for i := 0; dec.More(); i++ {
			key, _ := dec.Token()
			var field json.RawMessage
			_ = dec.Decode(&field)
			if name == "Tuple" {
				fields = append(fields, fieldText(of(i), field, depth+1))
				continue
			}
			fields = append(fields, "'"+fmt.Sprint(key)+"':"+fieldText(in[1], field, depth+1))
		}
		if name == "Tuple" {
			return "(" + strings.Join(fields, ",") + ")"
		}
		return "{" + strings.Join(fields, ",") + "}"
	}
	return quoted(string(value))
}

// randomColumn is a column v of a random type that has a part whose values ClickHouse
// types by their text, now and then with a DEFAULT.
func randomColumn(random *rand.Rand) discovery.Column {
	typ := ""
	for !inferredType.MatchString(typ) {
		typ = randomType(random, 2)
	}
	v := discovery.Column{Name: "v", Type: typ, Position: 2}
	for of, def := range map[string]string{
		"JSON": `'{"x":"2021-01-01 00:00:00","y":[1.5]}'`, "Dynamic": "'2021-01-01'", "Array(": "[]", "Map(": "map()", "Variant(": "NULL",
	} {
		if strings.HasPrefix(typ, of) && !strings.Contains(def, "NULL") && len(def) > 5 {
			v.DefaultKind, v.DefaultExpression = "DEFAULT", def
		}
	}
	return v
}

// randomType is a type with at most depth types around the innermost one.
func randomType(random *rand.Rand, depth int) string {
	pick := func(from ...string) string { return from[random.IntN(len(from))] }
	scalar := func() string {
		return pick("String", "Float64", "Int64", "UInt8", "Bool", "DateTime", "DateTime64(3)", "Date", "LowCardinality(String)", "Decimal(9, 2)")
	}
	switch kind := random.IntN(12); {
	case kind == 0:
		return scalar()
	case kind < 3 || depth == 0:
		return pick("JSON", "JSON(t DateTime)", "JSON(a.t DateTime)", "JSON(a Dynamic)", "JSON(a Array(DateTime), s String)", "JSON(a.b Tuple(t DateTime, x Dynamic))", "JSON(max_dynamic_paths=1)", "Dynamic")
	case kind < 5:
		return "Array(" + randomType(random, depth-1) + ")"
	case kind == 5:
		return "Map(" + pick("String", "DateTime") + ", " + randomType(random, depth-1) + ")"
	case kind < 8:
		return fmt.Sprintf(pick("Tuple(x %s, y %s)", "Tuple(%s, %s)"), randomType(random, depth-1), randomType(random, 0))
	case kind == 8:
		of := pick(scalar(), "JSON")
		if of == "LowCardinality(String)" {
			return "LowCardinality(Nullable(String))"
		}
		return "Nullable(" + of + ")"
	}
	members := map[string]bool{}
	object := func() string {
		return pick("JSON", "JSON(t DateTime)", "Tuple(t DateTime, n Float64)", "Tuple(a UInt8)", "Map(String, "+pick("UInt8", "Float64", scalar())+")", "Map(String, Dynamic)")
	}
	for len(members) < 2+random.IntN(2) {
		if member := pick(scalar(), scalar(), object(), object(), "Array("+pick(scalar(), object())+")"); !strings.HasPrefix(member, "LowCardinality") {
			members[member] = true
		}
	}
	return "Variant(" + strings.Join(slices.Sorted(maps.Keys(members)), ", ") + ")"
}

// keyTwice reports whether an object of body, JSON records, has a key twice, or two keys
// that are one time.
func keyTwice(t *testing.T, body string) bool {
	t.Helper()
	oneTime := strings.NewReplacer(`T02:00:00+02:00`, "", `T00:00:00Z`, "", `T00:00:00.5Z`, "", ` 00:00:00.123`, "", ` 00:00:00`, "")
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	twice := false
	var value func()
	value = func() {
		token, err := dec.Token()
		require.NoError(t, err, body)
		if token != json.Delim('{') && token != json.Delim('[') {
			return
		}
		for keys := map[string]bool{}; dec.More(); value() {
			if token == json.Delim('{') {
				key, err := dec.Token()
				require.NoError(t, err, body)
				name := oneTime.Replace(key.(string))
				twice, keys[name] = twice || keys[name], true
			}
		}
		_, err = dec.Token()
		require.NoError(t, err, body)
	}
	for dec.More() {
		value()
	}
	return twice
}

// randomValue is a JSON value for typ, and now and then one for another type.
func randomValue(random *rand.Rand, typ string, depth int) string {
	value, _ := randomPair(random, typ, depth)
	return value
}

// randomPair is randomValue, and the same value with a text for each time where no type
// is declared.
func randomPair(random *rand.Rand, typ string, depth int) (value, other string) {
	marked := markedValue(random, typ, depth)
	return strings.ReplaceAll(marked, "@@", ""), markedTime.ReplaceAllString(marked, `"x"`)
}

var (
	// timeString matches a JSON string that ClickHouse can read as a time.
	timeString = regexp.MustCompile(`"((?:\d{4}-|\d\d[:/]|[A-Z][a-z]{2} \d)[^"]*)"`)
	markedTime = regexp.MustCompile(`"@@[^"]*"`)
)

// markedValue is randomValue with @@ before each time where no type is declared.
func markedValue(random *rand.Rand, typ string, depth int) string {
	pick := func(from ...string) string { return from[random.IntN(len(from))] }
	list := func(items int, item func(i int) string) string {
		all := make([]string, items)
		for i := range all {
			all[i] = item(i)
		}
		return strings.Join(all, ",")
	}
	name, args, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	if random.IntN(20) == 0 {
		value := markedValue(random, "Dynamic", depth)
		if strings.Contains(typ, "Dynamic") || strings.Contains(typ, "JSON") {
			return value
		}
		return strings.ReplaceAll(value, "@@", "") // which a declared type refuses as "x"
	}
	in := typeArgs(args)
	switch name {
	case "Nullable", "LowCardinality":
		if random.IntN(6) == 0 && name == "Nullable" {
			return "null"
		}
		return markedValue(random, args, depth)
	case "Int64":
		return pick(`1`, `-20`, `9007199254740993`)
	case "Decimal":
		return pick(`1`, `2.5`, `"3.25"`)
	case "Date":
		return pick(`"2021-01-01"`, `"2021-02-03"`)
	case "DateTime", "DateTime64":
		return pick(`"2021-01-01 00:00:00"`, `"2021-01-01T02:00:00+02:00"`, `"2021-01-01T00:00:00Z"`, `"2021-01-01"`, `"Dec 25 2020 10:00:00"`, `1700000000`)
	case "Float64":
		return pick(`1.0`, `2.5`, `-0.0`, `1e20`, `20`)
	case "UInt8":
		return pick(`1`, `20`)
	case "Bool":
		return pick(`true`, `false`)
	case "String":
		return pick(`"x"`, `"a\/b"`, `"2021-01-01 00:00:00"`, `"t"`)
	case "Array":
		return "[" + list(random.IntN(3), func(int) string { return markedValue(random, args, depth) }) + "]"
	case "Variant":
		return markedValue(random, pick(in...), depth)
	case "Tuple":
		named := random.IntN(2) == 0
		values := list(len(in), func(i int) string {
			element, of := elementName(in[i])
			if element == "" || !named {
				named = false
				return markedValue(random, of, depth)
			}
			return fmt.Sprintf(`%q:%s`, element, markedValue(random, of, depth))
		})
		if named && random.IntN(3) == 0 { // with a key that it does not have
			values += fmt.Sprintf(`,%q:%s`, pick("a", "c"), markedValue(random, pick("Dynamic", "UInt8"), 0))
		}
		if named {
			return "{" + values + "}"
		}
		return "[" + values + "]"
	case "Map":
		return "{" + list(random.IntN(3), func(int) string {
			key := strings.Trim(markedValue(random, in[0], 0), `"`)
			return `"` + key + `":` + markedValue(random, in[1], depth-1)
		}) + "}"
	case "JSON":
		members := list(1+random.IntN(3), func(i int) string {
			if i < len(in) && in[i] != "" && !strings.Contains(in[i], "=") && random.IntN(3) > 0 {
				path, of := elementName(in[i])
				if of == "String" {
					return fmt.Sprintf(`%q:%s`, path, strings.NewReplacer(`\/`, "-", "/", "-").Replace(markedValue(random, of, depth-1)))
				}
				if outer, inner, below := strings.Cut(path, "."); below {
					return fmt.Sprintf(`%q:{%q:%s}`, outer, inner, markedValue(random, of, depth-1))
				}
				return fmt.Sprintf(`%q:%s`, path, markedValue(random, of, depth-1))
			}
			return fmt.Sprintf(`%q:%s`, pick("a", "b", "c", "d"), markedValue(random, "Dynamic", depth-1))
		})
		return "{" + members + "}"
	}
	scalar := timeString.ReplaceAllString(pick(append(inferredValues[:24:24], `20`, `false`, `null`, `1e400`, `18446744073709551616`, `"20"`, `"nan"`, `1700000000`, `"a\/b"`, `"2021-01-01 00:00:00.123"`)...), `"@@$1"`)
	switch kind := random.IntN(8); {
	case depth <= 0 || kind < 4:
		return scalar
	case kind == 4:
		return pick(`{"x":1,"x":2}`, `{"x":1.0,"x":"y"}`, `{"y":{"a":1.0},"y":{"b":2}}`)
	case kind < 7:
		return markedValue(random, "JSON", depth-1)
	}
	return "[" + list(random.IntN(4), func(int) string { return markedValue(random, "Dynamic", depth-1) }) + "]"
}
