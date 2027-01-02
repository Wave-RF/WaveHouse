package typelayer

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// windowTable has a now64(9) DEFAULT, so a clock that differs between windows
// shows in the exported rows, and a Map column, the kind of table a call over
// 10 MiB was declined on by library builds before 20261105.095805.
func windowTable() *discovery.TableSchema {
	return &discovery.TableSchema{Name: "win", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "s", Type: "String", Position: 2},
		{Name: "t", Type: "DateTime64(9)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "now64(9)", Position: 3},
	}}
}

func pairTable() *discovery.TableSchema {
	return &discovery.TableSchema{Name: "pair", Columns: []discovery.Column{
		{Name: "a", Type: "String", Position: 1},
		{Name: "b", Type: "String", Position: 2},
	}}
}

func mapTable() *discovery.TableSchema {
	return &discovery.TableSchema{Name: "maps", Columns: []discovery.Column{
		{Name: "n", Type: "UInt64", Position: 1},
		{Name: "m", Type: "Map(String, UInt64)", Position: 2},
	}}
}

// windowSizes are the windows each body is read in: from a few records to
// fewer than two, so every cut, close and growth path runs.
var windowSizes = []Limits{
	{Bytes: 1 << 30, Records: 1 << 30}, // one call: the reference
	{Bytes: 1 << 30, Records: 2},
	{Bytes: 1 << 30, Records: 3},
	{Bytes: 1 << 30, Records: 7},
	{Bytes: 16, Records: 1 << 30},
	{Bytes: 40, Records: 1 << 30},
	{Bytes: 64, Records: 3},
	{Bytes: 101, Records: 1 << 30},
	{Bytes: 257, Records: 5},
	{Bytes: 1 << 30, Records: 1000},
}

// answer is what a test compares between window sizes: every record's
// verdict and exported line, or the body's refusal or decline.
func answer(b Batch) string {
	var sb strings.Builder
	switch {
	case b.Refused != nil:
		fmt.Fprintf(&sb, "refused %d at record %d: %s", b.Refused.Code, b.Refused.Record, b.Refused.Message)
	case b.Declined != "":
		sb.WriteString("declined: " + b.Declined)
	default:
		fmt.Fprintf(&sb, "columns %q\n", b.Columns)
		for i, r := range b.Rows {
			fmt.Fprintf(&sb, "%d accepted=%t declined=%t check=%q %s\n", i+1, r.Accepted, r.Declined, r.CheckReason, r.Line)
		}
	}
	return sb.String()
}

func windowBodies() []struct {
	name   string
	format Format
	strict bool
	body   string
} {
	var nd, arr, csv, tsv strings.Builder
	arr.WriteString("\xEF\xBB\xBF [\n")
	csv.WriteString("id,s,t\n") // auto-detected header
	for i := 1; i <= 23; i++ {
		s := strings.Repeat("x", i%5) + `{"[\"` // braces and quotes inside a string
		switch {
		case i%7 == 0:
			fmt.Fprintf(&nd, "{\n  \"id\": %d,\n  \"s\": %q\n}\n", i, s) // one record over several lines
		case i%5 == 0:
			fmt.Fprintf(&nd, `{"id":%d,"s":%q} `, i, s) // two records on one line
		default:
			fmt.Fprintf(&nd, `{"id":%d,"s":%q}`+"\n", i, s)
		}
		if i > 1 {
			arr.WriteString(",\n ")
		}
		fmt.Fprintf(&arr, `{"id":%d,"s":%q}`, i, s)
		fmt.Fprintf(&csv, "%d,\"line %d\nwith \"\"quotes\"\" and, a comma\",2024-01-01 00:00:00\n", i, i)
		fmt.Fprintf(&tsv, "%d\tv%d\\twith\\nescapes\t2024-01-01 00:00:00\n", i, i)
	}
	arr.WriteString("\n]\n")
	ndBody := nd.String()
	// Bare CSV and TSV bodies whose header ClickHouse detects: reordered,
	// partial, quoted, with a types row, and a names-only one followed by data
	// rows that are type names, which a window starting at one must not read
	// as a types row.
	var reCSV, partCSV, spacedCSV, typedCSV, namesCSV, reTSV, partTSV, typedTSV, namesTSV strings.Builder
	reCSV.WriteString("s,id,t\n")
	partCSV.WriteString("\"s\" , id\r\n")
	spacedCSV.WriteString("\"t\" , \"s\"\t,\"id\" \n")
	typedCSV.WriteString("s,id\nString,UInt32\n")
	namesCSV.WriteString("s\n")
	reTSV.WriteString("s\tid\tt\n")
	partTSV.WriteString("s\tid\n")
	typedTSV.WriteString("s\tid\nString\tUInt32\n")
	namesTSV.WriteString("s\n")
	for i := 1; i <= 23; i++ {
		fmt.Fprintf(&reCSV, "v%d,%d,2024-01-01 00:00:00\n", i, i)
		fmt.Fprintf(&partCSV, "\"v%d\",%d\r\n", i, i)
		fmt.Fprintf(&spacedCSV, "2024-01-01 00:00:00 , \"b%d\" ,%d\n", i, i)
		fmt.Fprintf(&typedCSV, "v%d,%d\n", i, i)
		fmt.Fprintf(&reTSV, "v%d\t%d\t2024-01-01 00:00:00\n", i, i)
		fmt.Fprintf(&partTSV, "v%d\t%d\n", i, i)
		fmt.Fprintf(&typedTSV, "v%d\t%d\n", i, i)
		v := fmt.Sprintf("v%d", i)
		switch {
		case i%3 == 0:
			v = "Date"
		case i%4 == 0:
			v = "String"
		}
		namesCSV.WriteString(v + "\n")
		namesTSV.WriteString(v + "\n")
	}
	// A UTF-8 BOM and a JSON array mid-body, which one call refuses: a body
	// reads either only at its start.
	var bomMid, arrayMid strings.Builder
	for i := 1; i <= 12; i++ {
		if i == 9 {
			bomMid.WriteString("\xEF\xBB\xBF")
		}
		fmt.Fprintf(&bomMid, `{"id":%d,"s":"x"}`+"\n", i)
	}
	for i := 1; i <= 6; i++ {
		fmt.Fprintf(&arrayMid, `{"id":%d,"s":"x"}`+"\n", i)
	}
	arrayMid.WriteString(`[{"id":7,"s":"a"},{"id":8,"s":"b"}]` + "\n")
	// Newlines inside a field, more of them than a window holds records: quoted
	// in CSV (after spaces, with a doubled quote), backslash-escaped in TSV,
	// after a carriage return that ends nothing.
	csvLines := "1,  \"a\"\"" + strings.Repeat("\n", 40) + "\",2024-01-01 00:00:00\n2,x\"y\rz,2024-01-01 00:00:00\r\n"
	tsvLines := "1\ta" + strings.Repeat("\\\n", 40) + "b\\\\\t2024-01-01 00:00:00\n2\t\\x41\\\\\t2024-01-01 00:00:00\n"
	for i := 3; i <= 12; i++ {
		csvLines += fmt.Sprintf("%d,v,2024-01-01 00:00:00\n", i)
		tsvLines += fmt.Sprintf("%d\tv\t2024-01-01 00:00:00\n", i)
	}
	// A refusal far from any cut: the second of 7-record windows of 1.5 KiB
	// records holds it more than tailMargin before its end.
	var long strings.Builder
	pad := strings.Repeat("p", 1500)
	for i := 1; i <= 16; i++ {
		if i == 9 {
			long.WriteString(`{"id":"bad","s":"far from the cut"}` + "\n")
			continue
		}
		fmt.Fprintf(&long, `{"id":%d,"s":"%s"}`+"\n", i, pad)
	}
	return []struct {
		name   string
		format Format
		strict bool
		body   string
	}{
		{"ndjson", FormatJSONEachRow, false, ndBody},
		{"array", FormatJSONEachRow, false, arr.String()},
		{"csv", FormatCSV, false, csv.String()},
		{"csv strict", FormatCSV, true, strings.TrimPrefix(csv.String(), "id,s,t\n")},
		{"csv names", FormatCSVWithNames, false, "s,id\n" + "a,1\n\"b\nb\",2\nc,3\nd,4\ne,5\nf,6\n"},
		{"tsv", FormatTSV, false, tsv.String()},
		{"tsv names", FormatTSVWithNames, false, "s\tid\n" + "a\t1\nb\t2\nc\t3\nd\t4\ne\t5\n"},
		{"refused late", FormatJSONEachRow, false, ndBody + `{"id":"bad","s":"x"}` + "\n" + `{"id":99,"s":"y"}` + "\n"},
		{"unknown field late", FormatJSONEachRow, false, ndBody + `{"id":1,"s":"x","nope":1}` + "\n"},
		{"truncated tail", FormatJSONEachRow, false, ndBody + `{"id":1,"s":"x`},
		{"array junk after", FormatJSONEachRow, false, arr.String() + "x"},
		{"csv refused late", FormatCSV, true, "1,a,2024-01-01 00:00:00\n2,b,2024-01-01 00:00:00\n3,c,2024-01-01 00:00:00\nx,d,2024-01-01 00:00:00\n"},
		{"refused far from a cut", FormatJSONEachRow, false, long.String()},
		{"tsv refused late", FormatTSV, false, tsv.String() + "x\ty\t2024-01-01 00:00:00\n"},
		{"tsv names refused late", FormatTSVWithNames, false, "s\tid\n" + "a\t1\nb\t2\nc\t3\nd\tx\n"},
		{"csv reordered header", FormatCSV, false, reCSV.String()},
		{"csv partial quoted header", FormatCSV, false, partCSV.String()},
		{"csv quoted header with space", FormatCSV, false, spacedCSV.String()},
		{"csv names, quoted with space", FormatCSVWithNames, false, spacedCSV.String()},
		{"csv names and types header", FormatCSV, false, typedCSV.String()},
		{"csv names header, type-name data", FormatCSV, false, namesCSV.String()},
		{"tsv reordered header", FormatTSV, false, reTSV.String()},
		{"tsv partial header", FormatTSV, false, partTSV.String()},
		{"tsv names and types header", FormatTSV, false, typedTSV.String()},
		{"tsv names header, type-name data", FormatTSV, false, namesTSV.String()},
		{"bom mid body", FormatJSONEachRow, false, bomMid.String()},
		{"array mid body", FormatJSONEachRow, false, arrayMid.String()},
		{"csv newlines in a field", FormatCSV, false, csvLines},
		{"tsv newlines in a field", FormatTSV, false, tsvLines},
		{"refused at the first record", FormatJSONEachRow, false, `{"id":"bad","s":"x"}` + "\n" + ndBody},
		{"refused at the second record", FormatJSONEachRow, false, `{"id":0,"s":"x"}{"id":"bad","s":"x"}` + "\n" + ndBody},
		{"csv refused at the first record", FormatCSV, true, "x,a,2024-01-01 00:00:00\n" + strings.TrimPrefix(csv.String(), "id,s,t\n")},
		{"semicolon at the end", FormatJSONEachRow, false, ndBody + ";"},
		{"records after a semicolon", FormatJSONEachRow, false, `{"id":1,"s":"x"};` + ndBody},
		{"semicolon alone", FormatJSONEachRow, false, ";"},
	}
}

// TestCursor_ScanCountsTheReadersRecords: scan ends a record where
// ClickHouse's reader does, for every body the reader accepts, so a window's
// record cap counts records and not the newlines inside them.
func TestCursor_ScanCountsTheReadersRecords(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, windowTable())
	tbl, err := eng.Table(tenant.Default, "win")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	checked := map[Format]int{}
	for _, body := range windowBodies() {
		opts := IngestOptions{StrictPositional: body.strict}
		settings, _ := parseSettings(body.format, opts)
		res, err := tbl.c.schema.Rows(body.format, []byte(body.body), chtypes.WithSettings(settings))
		require.NoError(t, err)
		if res.Outcome != chtypes.Accepted {
			continue
		}
		checked[body.format]++
		headers := 0
		if body.format != FormatJSONEachRow && len(res.Rows) > 0 {
			headers = strings.Count(body.body[:res.Rows[0].InputSpan.Off], "\n")
		}
		c, err := newCursor(body.format, opts, []byte(body.body))
		require.NoError(t, err)
		c.lim.Records = 1
		ends := 0
		for c.off < len(body.body) {
			c.off = c.scan(len(body.body))
			if strings.TrimSpace(body.body[c.off:]) == "" {
				c.off = len(body.body)
			}
			ends++
		}
		if strings.HasSuffix(body.body, "]\n") || strings.HasSuffix(body.body, ";") {
			ends-- // the bytes after the last record
		}
		assert.Equal(t, len(res.Rows)+headers, ends, body.name)
	}
	for _, f := range []Format{FormatJSONEachRow, FormatCSV, FormatTSV, FormatCSVWithNames, FormatTSVWithNames} {
		assert.Positive(t, checked[f], "no accepted body in %v", f)
	}
}

// TestIngest_TSVLineEndsTurnToCRLF: a TSV body whose lines end in "\r\n" after the first
// one is answered as one call answers it, with the "\r" in the last field, whichever
// line comes first in a window or in a call over some of its records. After an escape that
// lacks a byte, such as \x4, it is that byte.
func TestIngest_TSVLineEndsTurnToCRLF(t *testing.T) {
	t.Parallel()
	ends := []string{"", `\`, `\\`, `\x4`, `\x4\`, `\xg`, `\N`}
	eng := testEngine(t, &discovery.TableSchema{Name: "ends", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "v", Type: "Dynamic", Position: 2},
		{Name: "s", Type: "String", Position: 3},
	}})
	tbl, err := eng.Table(tenant.Default, "ends")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	for name, format := range map[string]Format{"no header": FormatTSV, "names": FormatTSVWithNames} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, tt := range []struct {
				window  Limits
				records int
			}{{Limits{}, maxApart + 2}, {Limits{Bytes: 1 << 30, Records: 2}, 7}, {Limits{Bytes: 100, Records: 1000}, 30}} {
				body := "1\t[1,'x']\ta\n"
				if format == FormatTSVWithNames {
					body = "id\tv\ts\n"
				}
				for i := 2; i <= tt.records; i++ {
					body += fmt.Sprintf("%d\t[1,'x']\ta%s\r\n", i, ends[i%len(ends)])
				}
				whole, err := tbl.IngestWith(format, IngestOptions{StrictPositional: true, Window: windowSizes[0]}, []byte(body))
				require.NoError(t, err)
				require.GreaterOrEqual(t, len(whole.Rows), tt.records-1, answer(whole))
				for i, r := range whole.Rows[1:] {
					require.True(t, r.Accepted, "record %d: %s", i+2, r.Message)
				}
				require.Contains(t, answer(whole), `"a\r"]`)
				require.Contains(t, answer(whole), `"a?"]`, `\x4 and the "\r"`)
				if tt.window == (Limits{}) {
					continue // it was one window
				}
				b, err := tbl.IngestWith(format, IngestOptions{StrictPositional: true, Window: tt.window}, []byte(body))
				require.NoError(t, err)
				assert.Equal(t, answer(whole), answer(b), "window %+v", tt.window)
			}
		})
	}
}

// TestIngest_TSVLineEndsInMessages: a refusal quotes the line ends that the client sent,
// in the words of one call over the same body.
func TestIngest_TSVLineEndsInMessages(t *testing.T) {
	t.Parallel()
	const uuid = "00000000-0000-0000-0000-000000000000"
	for _, tt := range []struct{ typ, first, body, want string }{
		{"UInt32", "1", "s\tv\na\t1\r\n\r\nb\\\\\t2\r\n", `Cannot parse input: expected '\n' before: '\r\n\r\nb\\\\\t2\r\n'`},
		{"UInt32", "1", "s\tv\na\t1\nb\tzz\r\nc\\\\\r\n", `Cannot parse input: expected '\n' before: 'zz\r\nc\\\\\r\n'`},
		{"UUID", uuid, "s\tv\na\tzz\r\nc\\\\\r\n", "Cannot parse uuid zz\r\nc\\\\\r\n"},
		{"UInt32", "1", "s\tv\r\na\t1\r\n", `you need to escape it as \r` + "\n"},
		{"UInt32", "1", "s\tv\na\t1\n" + strings.Repeat("b", 60) + "\t1\r", `expected '\n' before: '\r'`},
		{"String", "1", "s\tv\na\t1\nb\t2\r\tc\n", `expected '\n' before: '\tc\n'`},
	} {
		eng := testEngine(t, &discovery.TableSchema{Name: "ends", Columns: []discovery.Column{{Name: "s", Type: "String", Position: 1}, {Name: "v", Type: tt.typ, Position: 2}}})
		tbl, err := eng.Table(tenant.Default, "ends")
		require.NoError(t, err)
		t.Cleanup(tbl.Release)
		for format, body := range map[Format]string{FormatTSVWithNames: tt.body, FormatTSV: strings.Replace(tt.body, "s\tv", "x\t"+tt.first, 1)} {
			whole, err := tbl.IngestWith(format, IngestOptions{Window: windowSizes[0]}, []byte(body))
			require.NoError(t, err)
			require.NotNil(t, whole.Refused, "%q", body)
			assert.Contains(t, whole.Refused.Message, tt.want, "%s %q", tt.typ, body)
			b, err := tbl.IngestWith(format, IngestOptions{Window: Limits{Bytes: 16, Records: 2}}, []byte(body))
			require.NoError(t, err)
			assert.Equal(t, answer(whole), answer(b), "%s %q", tt.typ, body)
		}
	}
}

// TestIngest_TSVLineEndInsideAValue: a value in brackets may go on in the next line, where
// the "\r" before the line's end is space, not the last field's.
func TestIngest_TSVLineEndInsideAValue(t *testing.T) {
	t.Parallel()
	for typ, value := range map[string]string{
		"Array(UInt8)":        "[1,\r\n2]",
		"Array(String)":       "['a',\r\n'b']",
		"Map(String, UInt8)":  "{'a':1,\r\n'b':2}",
		"Tuple(UInt8, UInt8)": "(1,\r\n2)",
	} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			eng := testEngine(t, &discovery.TableSchema{Name: "ends", Columns: []discovery.Column{{Name: "id", Type: "UInt32", Position: 1}, {Name: "v", Type: typ, Position: 2}, {Name: "s", Type: "String", Position: 3}}})
			tbl, err := eng.Table(tenant.Default, "ends")
			require.NoError(t, err)
			t.Cleanup(tbl.Release)
			plain := strings.ReplaceAll(value, ",\r\n", ",")
			body := func(value string) []byte {
				return []byte("1\t" + plain + "\ta\n2\t" + value + "\tb\n3\t" + value + "\tc\r\n4\t" + value + "\td")
			}
			want, err := tbl.IngestWith(FormatTSV, IngestOptions{}, body(plain))
			require.NoError(t, err)
			require.Len(t, want.Rows, 4, answer(want))
			for _, window := range windowSizes {
				b, err := tbl.IngestWith(FormatTSV, IngestOptions{Window: window}, body(value))
				require.NoError(t, err)
				assert.Equal(t, answer(want), answer(b), "window %+v", window)
			}
		})
	}
}

// TestIngest_TSVEndsInCR: the body's last line may end in a lone "\r", the last field's,
// for a record that is read by itself too.
func TestIngest_TSVEndsInCR(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ends", Columns: []discovery.Column{{Name: "v", Type: "Dynamic", Position: 1}, {Name: "s", Type: "String", Position: 2}}})
	tbl, err := eng.Table(tenant.Default, "ends")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	for _, body := range []string{"[1,'x']\ta\r", "5\ta\n[1,'x']\ta\r", "5\ta\n[1,'x']\ta\\\r"} {
		b, err := tbl.IngestWith(FormatTSV, IngestOptions{}, []byte(body))
		require.NoError(t, err)
		require.NotEmpty(t, b.Rows, answer(b))
		assert.Equal(t, `["[1,'x']", "a\r"]`, string(b.Rows[len(b.Rows)-1].Line), "%q", body)
	}
}

// TestIngest_TSVLineEndsOfEveryType: the types line of that header is taken for one
// whatever the types are and their names hold. Read as a record, it refuses the body.
func TestIngest_TSVLineEndsOfEveryType(t *testing.T) {
	t.Parallel()
	schema := &discovery.TableSchema{Name: "ends"}
	line := ""
	for i, c := range [][2]string{
		{`Enum8('a\'b' = 1, 'c"d` + "`" + `e' = -2, '\\' = 3)`, "a'b"},
		{`Enum16('a\tb' = 1, 'c\r\nd' = 2, '\x01\xff' = 1000, 'é' = 4)`, "é"},
		{`DateTime('Asia/Tokyo')`, "2026-01-02 03:04:05"},
		{`DateTime64(3,'America/New_York')`, "2026-01-02 03:04:05.123"},
		{`Time`, "12:13:14"},
		{`Nullable(Time64(3))`, "12:13:14.123"},
		{`Decimal32(3)`, "1.25"},
		{`LowCardinality(Nullable(FixedString(2)))`, "ab"},
		{`Map(LowCardinality(String), Array(Nullable(UInt8)))`, "{'a':[1,NULL]}"},
		{"Tuple(`a b` UInt8, `c``d` String, `e\\\\f` UInt8, `g\\th` UInt8)", "(1,'a',2,3)"},
		{`Tuple(UInt8, String)`, "(1,'a')"},
		{`Variant(String, UInt8, Array(Date))`, "x"},
		{`Dynamic(max_types=3)`, "1"},
		{"JSON(max_dynamic_paths=10, max_dynamic_types=3, a.b UInt8, `c d`.`e` Array(String), SKIP x, SKIP REGEXP 'y.*\\\\d\\'z')", `{"a":{"b":1}}`},
		{`Polygon`, "[[(1,2)]]"},
		{`SimpleAggregateFunction(groupArrayArray(3), Array(String))`, "['a']"},
		{"Nested(a UInt8, `b c` String)", "[(1,'x')]"},
		{`String`, "a"},
	} {
		schema.Columns = append(schema.Columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: c[0], Position: uint64(i) + 1})
		line += c[1] + "\t"
	}
	line = strings.TrimSuffix(line, "\t")
	tbl, err := testEngine(t, schema).Table(tenant.Default, "ends")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	body := []byte(line + "\n" + strings.Repeat(line+"\r\n", 5))
	whole, err := tbl.IngestWith(FormatTSV, IngestOptions{Window: windowSizes[0]}, body)
	require.NoError(t, err)
	require.Len(t, whole.Rows, 6, answer(whole))
	for _, r := range whole.Rows {
		require.True(t, r.Accepted, r.Message)
	}
	b, err := tbl.IngestWith(FormatTSV, IngestOptions{Window: Limits{Bytes: 1, Records: 2}}, body)
	require.NoError(t, err)
	assert.Equal(t, answer(whole), answer(b))
}

// TestIngest_TSVLineEndsOfARole: later windows of a body whose lines end in "\r\n" begin
// with a header of our own. It names the columns that the role may write, whatever is in
// their names, and no record is read as its types.
func TestIngest_TSVLineEndsOfARole(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ends", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1, DefaultKind: "DEFAULT", DefaultExpression: "7"},
		{Name: "a\tb\\n\"'`\n", Type: "String", Position: 2},
		{Name: "up", Type: "String", Position: 3, DefaultKind: "MATERIALIZED", DefaultExpression: "upper(s)"},
		{Name: "e", Type: "Enum8('a\tb' = 1, 'Date' = 2)", Position: 4},
		{Name: "s", Type: "String", Position: 5},
	}})
	tbl, err := eng.RoleTable(tenant.Default, "ends", RoleShape{Columns: []string{"s", "e", "a\tb\\n\"'`\n"}})
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	body := strings.Repeat("String\tDate\tUInt8\r\n", 20)[len("String\tDate\tUInt8\r\n"):]
	body = "String\tDate\tUInt8\n" + body + "x\tno\ty\r\n"
	for cut, rows := range map[int]int{len(body): 0, len(body) - len("x\tno\ty\r\n"): 20} {
		for _, opts := range []IngestOptions{{}, {StrictPositional: true}} {
			opts.Window = windowSizes[0]
			whole, err := tbl.IngestWith(FormatTSV, opts, []byte(body[:cut]))
			require.NoError(t, err)
			require.Len(t, whole.Rows, rows, answer(whole))
			for _, opts.Window = range []Limits{{Bytes: 1, Records: 2}, {Bytes: 200, Records: 3}} {
				b, err := tbl.IngestWith(FormatTSV, opts, []byte(body[:cut]))
				require.NoError(t, err)
				assert.Equal(t, answer(whole), answer(b), "%+v", opts)
			}
		}
	}
}

// TestCursor_Single: a record is read by itself where it, or the one after it, does not
// fit into a window, and only where its end and the next one's start are certain.
func TestCursor_Single(t *testing.T) {
	t.Parallel()
	const window = 32
	long := strings.Repeat("x", 40)
	obj := `{"s":"` + long + `"}`
	for _, tt := range []struct {
		name      string
		format    Format
		off, head int
		body      string
		end, next int
	}{
		{"both fit", FormatJSONEachRow, 0, -1, "{\"a\":1}\n{\"a\":2}\n" + obj, 0, 0},
		{"the rest fits", FormatJSONEachRow, 0, -1, "{\"a\":1}\n{\"a\":2}\n", 0, 0},
		{"a large one", FormatJSONEachRow, 0, -1, obj + "\n{\"a\":1}\n", len(obj), len(obj) + 1},
		{"before a large one", FormatJSONEachRow, 0, -1, "{\"a\":1}\r\n " + obj + "\n", 7, 10},
		{"the last", FormatJSONEachRow, 8, -1, "{\"a\":1}\n" + obj + "\n", 9 + len(obj), 9 + len(obj)},
		{"no end", FormatJSONEachRow, 0, -1, obj[:45], 0, 0},
		{"something else behind it", FormatJSONEachRow, 0, -1, obj + ";" + obj, 0, 0},
		{"in an array", FormatJSONEachRow, 0, -1, "[" + obj + " ,\n" + obj + "]", 1 + len(obj), 4 + len(obj)},
		{"the array's last", FormatJSONEachRow, 9, -1, `[{"a":1},` + obj + "\n]\n", 12 + len(obj), 12 + len(obj)},
		{"an array without end", FormatJSONEachRow, 9, -1, `[{"a":1},` + obj + "\n", 0, 0},
		{"two array elements without a comma", FormatJSONEachRow, 0, -1, "[" + obj + obj + "]", 0, 0},
		{"CSV, its first record not known yet", FormatCSV, 0, -1, long + "\n1\n", 0, 0},
		{"CSV behind a header", FormatCSVWithNames, 0, 2, "s\n\"" + long + "\n\"\n1\n", 46, 46},
		{"CSV, an empty line behind it", FormatCSV, 0, 0, long + "\n\n1\n", 0, 0},
		{"CSV, a BOM behind it", FormatCSV, 0, 0, long + "\n\ufeff1\n", 0, 0},
		{"TSV, an escaped newline in it", FormatTSV, 2, -1, "1\n" + long + "\\\n2\n3\n", 46, 46},
		{"TSV, the last without a newline", FormatTSV, 2, -1, "1\n" + long, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c, err := newCursor(tt.format, IngestOptions{Window: Limits{Bytes: window, Records: 100}}, []byte(tt.body))
			require.NoError(t, err)
			c.off, c.head = tt.off, tt.head
			end, next := c.single()
			assert.Equal(t, []int{tt.end, tt.next}, []int{end, next})
		})
	}
}

// TestIngest_DeclineNamesTheBodysRecord: the record a decline names is counted
// from the body's first, whichever window it is in.
func TestIngest_DeclineNamesTheBodysRecord(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "snow", Columns: []discovery.Column{
		{Name: "page", Type: "String", Position: 1},
		{Name: "sid", Type: "UInt64", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateSnowflakeID()", Position: 2},
	}})
	tbl, err := eng.Table(tenant.Default, "snow")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	for _, record := range []int{41, 450, 900} { // in windows one, two and three
		t.Run(strconv.Itoa(record), func(t *testing.T) {
			t.Parallel()
			const line = `{"page":"/a","sid":1}` + "\n"
			body := strings.Repeat(line, record-1) + `{"page":"/b"}` + "\n" + strings.Repeat(line, 1000-record)
			b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{Window: Limits{Records: 410, Bytes: 1 << 20}}, []byte(body))
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf(`reason non-reproducible-expression, column "sid", at record %d`, record), b.Declined)
			assert.Empty(t, b.Rows)
		})
	}
}

// cutBodies are the shapes a body can have in each format, whole and broken:
// every one starts from these, and TestIngest_EveryBodyCanBeCut breaks them.
var cutBodies = map[Format][]string{
	FormatJSONEachRow: {
		"{\"id\":1,\"s\":\"a\"}\n{\"id\":2,\"s\":\"]\"}\n{\"id\":3,\"s\":\"},{\"}\n",
		"{\"id\":1,\"s\":\"a\"},{\"id\":2}\r\n\r\n {\"id\":3,\n\"s\":\"\\n\"};{\"id\":4}",
		"[{\"id\":1,\"s\":\"a\"},{\"id\":2,\"s\":\"[\"},\n{\"id\":3}]",
		" \n[ {\"id\":1} , {\"id\":2,\"s\":\"é\"} , {\"id\":3} ] \n",
		"\ufeff{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n", "\ufeff[{\"id\":1},{\"id\":2},{\"id\":3}]", " \ufeff[{\"id\":1},{\"id\":2}]",
		"[]", "[[{\"id\":1}],[{\"id\":2}]]", "[{\"id\":1}]\n[{\"id\":2}]\n{\"id\":3}", "{}\n{}\n{}", "", "\n\n",
	},
	FormatCSV: {
		"1,a\n2,b\n3,c\n", "1,\"a\nb\"\r\n2,\"\"\"\"\r\n3,\"x,y\"", "\ufeff1,a\n2,b\n", "id,s\n1,a\n2,b\n3,c\n", "s,id\nUInt64,String\n1,a\n", "\n1,a\n\n2,b\n", "[1,a]\n2,[\n", "",
	},
	FormatTSV: {
		"1\ta\n2\tb\n3\tc\n", "1\ta\\\nb\n2\t\\N\r\n3\t\\\\\n", "\ufeff1\ta\n2\tb\n", "id\ts\n1\ta\n2\tb\n", "\n1\ta\n\n2\tb\n", "[\t{\n1\t]", "",
	},
	FormatCSVWithNames: {"id,s\n1,a\n2,b\n3,c\n", "\"s\",\"id\"\r\n\"a\nb\",1\r\nc,2\r\nd,3", "\ufeffid,s\n1,a\n2,b\n", "id\n1\n2\n3\n", "id,s\n", "id", ""},
	FormatTSVWithNames: {"id\ts\n1\ta\n2\tb\n3\tc\n", "s\tid\r\na\\\nb\t1\r\nc\t2\r\n", "\ufeffid\ts\n1\ta\n2\tb\n", "id\n1\n2\n3\n", "id\ts\n", "id", ""},
}

// TestCursor_FitCapsRecordsByColumns: a window's records are the limits'
// values over the table's columns, never under two, and never over Records.
func TestCursor_FitCapsRecordsByColumns(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		lim     Limits
		columns int
		want    int
	}{
		{"narrow table keeps the record cap", defaultLimits, 5, defaultLimits.Records},
		{"twenty columns", defaultLimits, 20, 1024},
		{"a hundred and twenty columns", defaultLimits, 120, 170},
		{"wider than the budget still holds two", defaultLimits, 3 * defaultLimits.Cells, 2},
		{"no value cap", Limits{Bytes: 1 << 20, Records: 64}, 500, 64},
		{"a table with no columns known", defaultLimits, 0, defaultLimits.Records},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, err := newCursor(FormatJSONEachRow, IngestOptions{Window: tc.lim}, nil)
			require.NoError(t, err)
			c.fit(tc.columns)
			c.fit(tc.columns)
			assert.Equal(t, tc.want, c.lim.Records)
		})
	}
}

// TestIngest_WindowsShareOneClock: with Now set, every window's now64(9)
// DEFAULT is that instant; without it each call reads its own clock.
func TestIngest_WindowsShareOneClock(t *testing.T) {
	eng := testEngine(t, windowTable())
	tbl, err := eng.Table(tenant.Default, "win")
	require.NoError(t, err)
	defer tbl.Release()
	var body strings.Builder
	for i := range 40 {
		fmt.Fprintf(&body, `{"id":%d,"s":"x"}`+"\n", i)
	}
	lim := Limits{Bytes: 1 << 20, Records: 3}
	stamps := func(opts IngestOptions) map[string]int {
		b, err := tbl.IngestWith(FormatJSONEachRow, opts, []byte(body.String()))
		require.NoError(t, err)
		require.Len(t, b.Rows, 40)
		seen := map[string]int{}
		for _, r := range b.Rows {
			require.True(t, r.Accepted, r.Message)
			cells := strings.Split(strings.Trim(string(r.Line), "[]"), ", ")
			seen[cells[2]]++
		}
		return seen
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	assert.Equal(t, map[string]int{`"2026-03-04T05:06:07.123456789Z"`: 40}, stamps(IngestOptions{Now: now, Window: lim}))
	unpinned := stamps(IngestOptions{Window: lim})
	t.Logf("unpinned: %d distinct instants over 20 windows", len(unpinned))
	assert.Greater(t, len(unpinned), 1, "the control: unpinned windows read their own clocks")
}

// TestIngest_LaterCSVWindowsDetectNoHeader: a headerless bare CSV or TSV body's later
// windows read with header detection off. The control shows why: by default
// the reader consumes a first line naming the columns, so a later window
// starting at the data row "a,b" would lose it.
func TestIngest_LaterCSVWindowsDetectNoHeader(t *testing.T) {
	eng := testEngine(t, pairTable())
	tbl, err := eng.Table(tenant.Default, "pair")
	require.NoError(t, err)
	defer tbl.Release()

	rows := func(body string, settings map[string]string) int {
		res, err := tbl.c.schema.Rows(chtypes.CSV, []byte(body), chtypes.WithSettings(settings))
		require.NoError(t, err)
		require.Equal(t, chtypes.Accepted, res.Outcome, res.ErrMsg)
		return len(res.Rows)
	}
	settings, _ := parseSettings(FormatCSV, IngestOptions{})
	assert.Equal(t, 1, rows("a,b\nx,y\n", settings), "the control: a first line naming the columns is a header")
	settings["input_format_csv_detect_header"] = "0"
	assert.Equal(t, 2, rows("a,b\nx,y\n", settings))

	for _, format := range []Format{FormatCSV, FormatTSV} {
		sep := ","
		if format == FormatTSV {
			sep = "\t"
		}
		var body strings.Builder
		for i := range 9 {
			if i == 4 {
				body.WriteString("a" + sep + "b\n") // a data row that names the columns
				continue
			}
			fmt.Fprintf(&body, "x%d%sy%d\n", i, sep, i)
		}
		for _, lim := range windowSizes {
			b, err := tbl.IngestWith(format, IngestOptions{Window: lim}, []byte(body.String()))
			require.NoError(t, err)
			assert.Len(t, b.Rows, 9, "format %v window %+v", format, lim)
		}
	}
}

// TestIngest_DefaultWindowsRefuseAMidBodyBOM: a UTF-8 BOM before the record a
// default window is cut at is refused as one call refuses it, not read as the
// start of the next window's body.
func TestIngest_DefaultWindowsRefuseAMidBodyBOM(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, windowTable())
	tbl, err := eng.Table(tenant.Default, "win")
	require.NoError(t, err)
	defer tbl.Release()
	const cut = 64 // the record count a window is cut at, the default's 4096 at unit scale
	var body strings.Builder
	for i := 1; i <= 200; i++ {
		if i == cut {
			body.WriteString("\xEF\xBB\xBF")
		}
		fmt.Fprintf(&body, `{"id":%d,"s":"x"}`+"\n", i)
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	one, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{Now: now, Window: Limits{Bytes: 1 << 30, Records: 1 << 30}}, []byte(body.String()))
	require.NoError(t, err)
	require.NotNil(t, one.Refused, "the control: one call refuses the body")
	b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{Now: now, Window: Limits{Bytes: defaultLimits.Bytes, Records: cut}}, []byte(body.String()))
	require.NoError(t, err)
	assert.Equal(t, answer(one), answer(b))
}

// TestIngestRole_TimeLimit: past IngestOptions.TimeLimit the walk stops before
// its next window with ErrTimeLimit, and a context the caller ends keeps its
// own error. The first window always runs, so a body it holds whole is
// answered whatever the limit; with no limit, or one not reached, every window
// is read, as IngestWith reads them.
func TestIngestRole_TimeLimit(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, pairTable())
	var many strings.Builder
	for i := 1; i <= 20; i++ {
		fmt.Fprintf(&many, `{"a":"%d","b":"x"}`+"\n", i)
	}
	// Two records a window, one kept: about twenty windows, so a limit that
	// has passed is seen between two of them.
	small := Limits{Bytes: 1 << 30, Records: 2}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name  string
		ctx   context.Context
		body  string
		limit time.Duration
		want  error // nil: answered, every record accepted
		rows  int
	}{
		{"past the limit", context.Background(), many.String(), time.Nanosecond, ErrTimeLimit, 0},
		{"within the limit", context.Background(), many.String(), time.Minute, nil, 20},
		{"no limit", context.Background(), many.String(), 0, nil, 20},
		{"one window, past the limit", context.Background(), `{"a":"1","b":"x"}` + "\n", time.Nanosecond, nil, 1},
		{"the caller's context ended", canceled, many.String(), time.Minute, context.Canceled, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := eng.IngestRole(tt.ctx, tenant.Default, "pair", RoleShape{}, FormatJSONEachRow,
				IngestOptions{Window: small, TimeLimit: tt.limit}, []byte(tt.body))
			if tt.want != nil {
				require.ErrorIs(t, err, tt.want)
				if !errors.Is(tt.want, ErrTimeLimit) {
					assert.NotErrorIs(t, err, ErrTimeLimit)
				}
				assert.Empty(t, b.Rows)
				return
			}
			require.NoError(t, err)
			require.Len(t, b.Rows, tt.rows)
			for _, r := range b.Rows {
				assert.True(t, r.Accepted)
			}
		})
	}
}

// pairBody is n NDJSON records of pairTable.
func pairBody(n int) []byte {
	var b strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&b, `{"a":"%d","b":"x"}`+"\n", i)
	}
	return []byte(b.String())
}

// TestIngestRole_LongBodiesGiveSlotsBack: a one-window body is served while a
// longer one is being read on the only slot, however long that takes. Holding
// the slot to its end, the long body would refuse the others after slotWait.
func TestIngestRole_LongBodiesGiveSlotsBack(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, pairTable())
	eng.slots, eng.long = make(chan struct{}, 1), make(chan struct{}, 1)
	ingest := func(ctx context.Context, body []byte) (int, error) {
		b, err := eng.IngestRole(ctx, tenant.Default, "pair", RoleShape{}, FormatJSONEachRow,
			IngestOptions{Window: Limits{Bytes: 1 << 30, Records: 2}}, body)
		return len(b.Rows), err
	}
	// Never read to its end: it is canceled once it has outlasted the wait.
	long, one := pairBody(40_000), pairBody(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ingest(ctx, long)
		done <- err
	}()
	require.Eventually(t, func() bool { return len(eng.long) == 1 }, 5*time.Second, time.Millisecond)
	for start := time.Now(); time.Since(start) < 3*slotWait; {
		n, err := ingest(context.Background(), one)
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}
	require.Len(t, eng.long, 1, "the long body is still being read")
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	assert.Empty(t, eng.slots)
	assert.Empty(t, eng.long)
}

// TestCursor_ExactlyFullWindowIsTheLast: a body of exactly a window's records
// is one window, whatever closes it, and one more record makes it two.
func TestCursor_ExactlyFullWindowIsTheLast(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		format Format
		body   string
		last   bool
	}{
		{"ndjson", FormatJSONEachRow, "{}\n{}", true},
		{"ndjson, newline at the end", FormatJSONEachRow, "{}\n{}\r\n", true},
		{"array", FormatJSONEachRow, "[{},{}\n]\n", true},
		{"csv", FormatCSV, "1\n2\n", true},
		{"tsv", FormatTSV, "1\n2", true},
		{"ndjson, one more", FormatJSONEachRow, "{}\n{}\n{}", false},
		{"array, one more", FormatJSONEachRow, "[{},{},{}]", false},
		{"bytes the reader must judge", FormatJSONEachRow, "{}{}x", false},
		{"csv, one more", FormatCSV, "1\n2\n\n", false},
	}
	for _, tt := range tests {
		c, err := newCursor(tt.format, IngestOptions{Window: Limits{Bytes: 1 << 20, Records: 2}}, []byte(tt.body))
		require.NoError(t, err)
		_, last := c.next()
		assert.Equal(t, tt.last, last, tt.name)
	}
}

// TestIngestRole_LongBodiesAreCounted: with every long body's place taken,
// another is refused after the wait, while a one-window body is served, and
// neither keeps a slot. ErrLongBusy is an ErrBusy.
func TestIngestRole_LongBodiesAreCounted(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, pairTable())
	for range cap(eng.long) {
		eng.long <- struct{}{}
	}
	t.Cleanup(func() { assert.Empty(t, eng.slots) })
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	tests := []struct {
		name string
		ctx  context.Context
		body []byte
		want error
	}{
		{"long", context.Background(), pairBody(5), ErrLongBusy},
		{"long, the caller gone", canceled, pairBody(5), context.Canceled},
		{"one window", context.Background(), pairBody(2), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			start := time.Now()
			b, err := eng.IngestRole(tt.ctx, tenant.Default, "pair", RoleShape{}, FormatJSONEachRow,
				IngestOptions{Window: Limits{Bytes: 1 << 30, Records: 2}}, tt.body)
			require.ErrorIs(t, err, tt.want)
			if tt.want == nil {
				assert.Len(t, b.Rows, 2)
			}
			if errors.Is(tt.want, ErrLongBusy) {
				require.ErrorIs(t, err, ErrBusy)
				assert.GreaterOrEqual(t, time.Since(start), slotWait)
			}
		})
	}
}

// ingestAnswer is what a body paused by pauseBetweenWindows came to.
type ingestAnswer struct {
	rows int
	err  error
}

// pausedRecords is how many records that body has: enough windows that the slot
// is taken from it long before its last.
const pausedRecords = 2000

// pauseBetweenWindows starts reading a body, two records a window, and holds
// its engine's only parse slot between two of its windows until resume.
func pauseBetweenWindows(ctx context.Context, t *testing.T, eng *Engine, limit time.Duration) (resume func(), done <-chan ingestAnswer) {
	t.Helper()
	eng.slots = make(chan struct{}, 1)
	answers := make(chan ingestAnswer, 1)
	go func() {
		b, err := eng.IngestRole(ctx, tenant.Default, "pair", RoleShape{}, FormatJSONEachRow,
			IngestOptions{Window: Limits{Bytes: 1 << 30, Records: 2}, TimeLimit: limit}, pairBody(pausedRecords))
		answers <- ingestAnswer{len(b.Rows), err}
	}()
	// Slots go out in arrival order, so this wait gets the one the body gives
	// back after a window.
	require.Eventually(t, func() bool { return len(eng.slots) == 1 }, 5*time.Second, 50*time.Microsecond)
	require.NoError(t, take(ctx, eng.slots, 0, nil))
	require.Len(t, eng.long, 1, "the body is between two windows")
	return func() { <-eng.slots }, answers
}

// TestIngestRole_WaitsBetweenWindows: a body that has started waits for its
// next slot past slotWait, until it has waited as long as its time limit or
// the caller goes away. Either way it gives its place back.
func TestIngestRole_WaitsBetweenWindows(t *testing.T) {
	t.Parallel()
	const limit = 500 * time.Millisecond
	t.Run("until a slot frees", func(t *testing.T) {
		t.Parallel()
		resume, done := pauseBetweenWindows(context.Background(), t, testEngine(t, pairTable()), time.Minute)
		select {
		case got := <-done:
			t.Fatalf("answered without a slot: %+v", got)
		case <-time.After(3 * slotWait):
		}
		resume()
		got := <-done
		require.NoError(t, got.err)
		assert.Equal(t, pausedRecords, got.rows)
	})
	t.Run("until the time limit", func(t *testing.T) {
		t.Parallel()
		eng := testEngine(t, pairTable())
		start := time.Now()
		_, done := pauseBetweenWindows(context.Background(), t, eng, limit)
		got := <-done
		require.ErrorIs(t, got.err, ErrLongBusy)
		assert.Zero(t, got.rows)
		assert.GreaterOrEqual(t, time.Since(start), limit)
		assert.Empty(t, eng.long)
	})
	t.Run("until the caller goes away", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, done := pauseBetweenWindows(ctx, t, testEngine(t, pairTable()), limit)
		cancel()
		got := <-done
		require.ErrorIs(t, got.err, context.Canceled)
		assert.Zero(t, got.rows)
	})
}

// TestIngestRole_RecompiledBetweenWindows: a schema change between two of a
// body's windows is ErrRecompiled, not an outage, and the same body is read
// under the new schema the next time.
func TestIngestRole_RecompiledBetweenWindows(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, pairTable())
	resume, done := pauseBetweenWindows(context.Background(), t, eng, 0)
	changed := pairTable()
	changed.Columns = append(changed.Columns, discovery.Column{Name: "extra", Type: "String", Position: uint64(len(changed.Columns) + 1)})
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{changed})
	resume()
	got := <-done
	require.ErrorIs(t, got.err, ErrRecompiled)
	assert.False(t, IsUnavailable(got.err))
	assert.Zero(t, got.rows)

	b, err := eng.IngestRole(context.Background(), tenant.Default, "pair", RoleShape{}, FormatJSONEachRow, IngestOptions{}, pairBody(50))
	require.NoError(t, err)
	assert.Len(t, b.Rows, 50)
	assert.Contains(t, b.Columns, "extra")
}

// TestCallAnswer: what a parse call chtypes would not run is to the body.
func TestCallAnswer(t *testing.T) {
	t.Parallel()
	call := chtypes.CallError{Message: "no such thing", Reason: "option-not-implemented"}
	refused, internal := &RoleRefused{Cause: "c"}, &chtypes.InternalError{CallError: call}
	tests := []struct {
		name     string
		err      error
		declined string
		want     error // nil: no error
	}{
		{"unsupported is a decline", &chtypes.UnsupportedError{CallError: call}, "reason option-not-implemented", nil},
		{"a schema error is a refused call", &chtypes.SchemaError{CallError: call}, "", ErrCallRefused},
		{"a usage error is a refused call", &chtypes.UsageError{CallError: call}, "", ErrCallRefused},
		{"a role's refusal stays one", refused, "", refused},
		{"a library fault stays one", internal, "", internal},
	}
	for _, tt := range tests {
		b, err := (&Table{c: &compiled{}}).callAnswer(tt.err)
		assert.Equal(t, tt.declined, b.Declined, tt.name)
		if tt.want == nil {
			require.NoError(t, err, tt.name)
			continue
		}
		require.ErrorIs(t, err, tt.want, tt.name)
		require.ErrorIs(t, err, tt.err, "%s: the cause is kept", tt.name)
		assert.NotContains(t, err.Error(), "no such thing", "%s: but not its message", tt.name)
	}
}

// TestIngest_SpacedHeader: the space after a quoted name is not the name's, so no
// record after the first window goes to other columns and no header becomes a record.
func TestIngest_SpacedHeader(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "a", Type: "String", Position: 1}, {Name: "b", Type: "String", Position: 2}, {Name: "j", Type: "JSON", Position: 3},
	}})
	const many = 50 // into a second window
	records := strings.Repeat(`B,A,"{""x"":[1,""y"",2.0]}"`+"\n", many)
	for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{Window: Limits{Bytes: 1 << 20, Records: 40}}, []byte(`"b" , "a" , "j"`+"\n"+records))
		require.NoError(t, err)
		require.Nil(t, b.Refused)
		require.Empty(t, b.Declined)
		require.Len(t, b.Rows, many)
		for i, r := range b.Rows {
			require.Equal(t, `["A","B",{"x":[1,"y",2]}]`, strings.ReplaceAll(string(r.Line), " ", ""), "format %v, record %d: %s", format, i+1, r.Message)
			require.Equal(t, `{"x":[1,"y",2.0]}`, string(r.Source["j"]))
		}
	}
}

// TestShortHeader: a header is read again for every record judged by itself, so what
// a client pads it with must not be.
func TestShortHeader(t *testing.T) {
	t.Parallel()
	pad := strings.Repeat(" ", 1<<12)
	for _, tt := range []struct {
		format     Format
		head, want string
	}{
		{FormatCSVWithNames, "id,j\n", "id,j\n"},
		{FormatCSVWithNames, pad + "id" + pad + "," + pad + `"j ""x"` + "\r\n", `"id","j ""x"` + "\r\n"},
		{FormatCSV, "\xEF\xBB\xBF" + strings.Repeat("\n", 100) + "id,j\nUInt32,JSON\n", `"id","j"` + "\n" + `"UInt32","JSON"` + "\n"},
		{FormatCSV, "\"b\" , \"a \"\t,\"\" \r\n", `"b","a ",""` + "\r\n"},
		{FormatTSVWithNames, strings.Repeat("\n", 100) + `a\tb` + "\tj\n", `a\tb` + "\tj\n"},
		{FormatCSV, "", ""},
	} {
		assert.Equal(t, tt.want, string(shortHeader(tt.format, []byte(tt.head))), "%.40q", tt.head)
	}

	// Nor is it repeated before every later window.
	for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
		head := pad + "id," + pad + "j\n"
		c := &cursor{format: format, body: []byte(head + "1,2\n3,4\n")}
		c.advance(chtypes.BatchResult{Rows: []chtypes.RowResult{{InputSpan: &chtypes.Span{Off: uint64(len(head)), Len: 3}}}}, 0, 1, len(head)+4, &Table{c: &compiled{}})
		assert.Less(t, len(c.prefix), 40, "format %v", format)
	}

	// Nor before every record judged by itself.
	spans := chtypes.BatchResult{Rows: []chtypes.RowResult{{InputSpan: &chtypes.Span{Off: uint64(len(pad) + 5), Len: 3}}}}
	assert.Equal(t, "\"id\",\"j\"\n", string(headOf(FormatCSVWithNames, []byte(pad+"id,j\n1,2\n"), spans, nil)))

	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1}, {Name: "j", Type: "JSON", Position: 2},
	}})
	opts := IngestOptions{Window: Limits{Bytes: defaultLimits.Bytes, Records: 60}}
	records := strings.Repeat(`7,"{""a"":[1,""x"",2.0]}"`+"\n", 20) + strings.Repeat("8,{}\n", 60)
	plain, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSVWithNames, opts, []byte("id,j\n"+records))
	require.NoError(t, err)
	padded, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSVWithNames, opts, []byte("id"+pad+","+pad+"j\n"+records))
	require.NoError(t, err)
	require.Len(t, plain.Rows, 20+60)
	assert.NotNil(t, plain.Rows[0].Source)
	assert.Equal(t, plain, padded)
}

// TestIngest_NoRecords: a body without a record, only a header or nothing at all, has the
// same answer whatever the columns' types are.
func TestIngest_NoRecords(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{{Name: "id", Type: "UInt32"}, {Name: "v", Type: "UInt32"}}
	typed := []string{"Dynamic", "Array(Dynamic)", "Variant(Int64, String)", "JSON", "Map(String, JSON)"}
	onEachLine(t, columns, func(t *testing.T, eng *Engine, line string) {
		var schemas []*discovery.TableSchema
		for _, typ := range append([]string{"UInt32"}, typed...) {
			schemas = append(schemas, &discovery.TableSchema{Name: typ, Columns: []discovery.Column{columns[0], {Name: "v", Type: typ, Position: 2}}})
		}
		eng.Bind("none", line+".1.1", "UTC", schemas)
		for _, format := range []Format{FormatCSV, FormatTSV, FormatCSVWithNames, FormatTSVWithNames, FormatJSONEachRow} {
			for _, body := range []string{"", "id,v", "id,v\n", "id\tv", "id\tv\n", "v\n"} {
				judge := func(table string) Batch {
					b, err := eng.IngestRole(t.Context(), "none", table, RoleShape{}, format, IngestOptions{}, []byte(body))
					require.NoError(t, err)
					return b
				}
				want := judge("UInt32")
				for _, typ := range typed {
					assert.Equal(t, want, judge(typ), "%s, format %v: %q", typ, format, body)
				}
			}
		}
	})
}

// TestIngest_HeaderInLaterWindows: a header that ClickHouse detected is one for every
// window and for every record judged by itself, whatever the columns' types are, and no
// record is read as the types that can follow the names.
func TestIngest_HeaderInLaterWindows(t *testing.T) {
	t.Parallel()
	judge := func(t *testing.T, eng *Engine, format Format, body string, window Limits, rows int) {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{Window: window}, []byte(body))
		require.NoError(t, err)
		require.Nil(t, b.Refused, "%.40q", body)
		require.Len(t, b.Rows, rows, "%.40q", body)
		for i, row := range b.Rows {
			require.True(t, row.Accepted && !row.Declined, "%.40q, record %d: %s", body, i+1, row.Message)
		}
	}
	onEachLine(t, []discovery.Column{{Name: "id", Type: "UInt32"}, {Name: "g", Type: "Geometry"}}, func(t *testing.T, eng *Engine, _ string) {
		judge(t, eng, FormatCSV, "id,g\n"+strings.Repeat(`3,"(1,3)"`+"\n", 9), Limits{Records: 3, Bytes: 1 << 20}, 9)
		judge(t, eng, FormatTSV, "id\tg\n"+strings.Repeat("3\t(1,3)\n", 9), Limits{Records: 3, Bytes: 1 << 20}, 9)
	})
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "j", Type: "Map(String, JSON)"}}, func(t *testing.T, eng *Engine, _ string) {
		judge(t, eng, FormatCSV, "s\nx\n"+strings.Repeat("Date\n", 1100), Limits{}, 1101)
		judge(t, eng, FormatTSV, "s\nx\n"+strings.Repeat("Date\n", 1100), Limits{}, 1101)
	})
	// Nor is a record judged by itself read as a header.
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "v", Type: "Variant(Array(Dynamic), String)"}}, func(t *testing.T, eng *Engine, _ string) {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSV, IngestOptions{}, []byte("x,5\ns,v\nx,5\n"))
		require.NoError(t, err)
		require.Len(t, b.Rows, 3)
		assert.Equal(t, `["s", "v"]`, string(b.Rows[1].Line), b.Rows[1].Message)
	})
}
