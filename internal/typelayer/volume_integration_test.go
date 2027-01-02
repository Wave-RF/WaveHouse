//go:build integration

package typelayer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// Tests that take seconds for the number of their rows, bodies or values.

// TestJudgeAlone_RefusedAlone: a record that ClickHouse takes beside others and refuses
// as a body of its own is declined, wherever it is among them, and the others are not.
func TestJudgeAlone_RefusedAlone(t *testing.T) {
	t.Parallel()
	const types = "toString(arrayMap(x -> JSONAllPathsWithTypes(x), j.a[]))"
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "n", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: types},
		{Name: "ok", Type: "UInt8", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "throwIf(" + types + " = '" + `[{\'c\':\'String\'},{\'c\':\'String\'}]` + "', 'no')"},
	}, func(t *testing.T, eng *Engine, _ string) {
		const taken, refused = `{"j":{"a":[{"b":"x"},{"b":"2021-01-01"}]}}`, `{"j":{"a":[{"c":"x"},{"c":"2021-01-01"}]}}`
		want := ingestSource(t, eng, RoleShape{}, taken).Rows[0]
		require.NotNil(t, want.Line, want.Message)
		records := slices.Repeat([]string{taken}, maxApart+64)
		at := []int{3, 5*fewApart - 1, maxApart + 5}
		for _, i := range at {
			records[i] = refused
		}
		b := ingestSource(t, eng, RoleShape{}, strings.Join(records, "\n")+"\n")
		require.Nil(t, b.Refused)
		require.Len(t, b.Rows, len(records))
		for i, v := range b.Rows {
			if slices.Contains(at, i) {
				require.True(t, v.Declined, "record %d", i)
				require.Equal(t, "the record could not be read as it would be stored", v.Message)
			} else {
				require.Equal(t, want, v, "record %d", i)
			}
		}
	})
}

// TestRender_ListAdmitsWhatAParameterPerValueDid holds a list bound as one
// array to the list written out as a parameter per value, on each kind of
// column, over values that wrap, that are no canonical spelling, that no
// column reads and that need escaping.
func TestRender_ListAdmitsWhatAParameterPerValueDid(t *testing.T) {
	logtest.Silence()
	t.Parallel()
	schema, names, lines := listTable()
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "lists")
	require.NoError(t, err)
	defer tbl.Release()

	values := []string{
		"1", "-1", "0", "01", "+1", "1.0", " 1", "1 ", "1e0", "-0", "255", "256", "257", "18446744073709551615", "18446744073709551616", "18446744073709551617",
		"115792089237316195423570985008687907853269984665640564039457584007913129639937", "", "a", "abc", "a\\'b\t\n", "'1'", "1']", "['1']", "z','1", `z\',\'1`, "x", "NULL", `\N`, "a\x00", "é",
		"1.5", "1.505", "0.1", "nan", "true", "2026-06-21", "2026-06-21 04:00:00", "2026-06-21T04:00:00Z", "20260621", "1782014400",
		"61F0C404-5CB3-11E7-907B-A6006AD3DBA0", "::1", "127.0.0.1", "[1]",
	}
	verdicts := func() (out []string, admitted int) {
		for _, line := range lines {
			row, err := tbl.ParseRow(names, line)
			require.NoError(t, err)
			for _, col := range names {
				for _, v := range values {
					for _, list := range [][]string{{v}, {v, "1"}, {"2026-06-21", v, v}} {
						ok := row.Visible([]Predicate{{Column: col, Op: "in", Values: list}})
						if ok {
							admitted++
						}
						out = append(out, fmt.Sprintf("%s in %q: %v", col, list, ok))
					}
				}
			}
			row.Close()
		}
		return out, admitted
	}
	got, admitted := verdicts()
	require.Positive(t, admitted)
	for name, col := range tbl.cols {
		assert.Equal(t, name != "arr", col.list, "%s", name)
		col.list = false
		tbl.cols[name] = col
	}
	want, _ := verdicts()
	assert.Equal(t, want, got)
}

// TestVisible_LongLists: a list well past the 256 KiB of text the artifact
// compiles still answers, and one it cannot read withholds the row and says
// so in one line that does not repeat the list.
func TestVisible_LongLists(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelWarn)
	schema, names, lines := listTable()
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "lists")
	require.NoError(t, err)
	defer tbl.Release()
	row, err := tbl.ParseRow(names, lines[0])
	require.NoError(t, err)
	defer row.Close()

	list := make([]string, 20_000)
	for i := range list {
		list[i] = fmt.Sprint(uint64(18_000_000_000_000_000_000) + uint64(i))
	}
	assert.False(t, row.Visible([]Predicate{{Column: "lc", Op: "in", Values: list}}))
	list[len(list)-1] = "1"
	assert.True(t, row.Visible([]Predicate{{Column: "lc", Op: "in", Values: list}}))
	assert.True(t, row.Visible([]Predicate{{Column: "s", Op: "in", Values: list}}))
	assert.Empty(t, logs.String())

	// No UUID, and past the text limit on a type that takes a parameter per value.
	for _, col := range []string{"id", "arr"} {
		ok, reason := row.VisibleWithReason([]Predicate{{Column: col, Op: "in", Values: list}})
		assert.False(t, ok)
		assert.Equal(t, ReasonDecline, reason)
	}
	assert.Equal(t, 1, strings.Count(logs.String(), "will not compile"))
	assert.Less(t, len(logs.String()), 4096)
	assert.NotContains(t, logs.String(), list[0])
}

// TestReadRows_HasEveryAnswer: rows that a CHECK of the table refuses as the INSERT reads
// them are all found, however many there are, and no other row is lost to them. The
// parses that only name a column in a refusal are bounded.
func TestReadRows_HasEveryAnswer(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "d", Type: "Dynamic"},
		{Name: "doc", Type: "JSON(a Map(String, Float64))"},
		{Name: "ok", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "toString(throwIf(dynamicType(d) = 'Int64', 'no'))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		settings, _ := parseSettings(FormatCSV, IngestOptions{})
		c := &cursor{format: FormatCSV, first: settings, later: settings}
		rows := make([]*insertRow, 4096)
		for i := range rows {
			rows[i] = &insertRow{at: i, line: []byte(`[1.5, {"a":{}}]`)}
			if i%8 == 0 {
				rows[i].line = []byte(`[20, {"a":{}}]`)
			}
		}
		for i, read := range tbl.readRows(c, rows, nil, nil) {
			require.Equal(t, i%8 == 0, read.refused, i)
			require.Equal(t, i%8 != 0, read.Line != nil, i)
		}
		for range 2 * maxNaming {
			tbl.unreadColumn(c, []json.RawMessage{[]byte(`1.5`), []byte(`{"a":{"b":{"c":1}}}`)})
		}
		assert.Equal(t, maxNaming, c.naming)
	})
}

// TestIngest_NoRecordDecidesForAnother: ClickHouse takes one type for a JSON
// path from all the rows that it reads together, so a record judged beside
// others could have another value or pass another check than alone. The setting
// that keeps them apart is the judging calls' only: the INSERT's rows still share
// their types, as with any INSERT.
func TestIngest_NoRecordDecidesForAnother(t *testing.T) {
	t.Parallel()
	assert.NotContains(t, InsertSettings(), togetherSetting)
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "d", Type: "Dynamic"},
		{Name: "jkind", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "dynamicType(j.p)"},
		{Name: "dkind", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "dynamicType(d)"},
	}, func(t *testing.T, eng *Engine, line string) {
		pairs := [][2]string{
			{`"2021-01-01"`, `"2021-01-01 00:00:00"`},
			{`"2021-01-01 00:00:00"`, `"x"`},
			{`[9007199254740993]`, `[1.5]`},
			{`[true,"x"]`, `[1,"x"]`},
			{`[null]`, `[[1]]`},
			{`true`, `1`},
			{`1`, `1.5`},
			{`18446744073709551615`, `1.5`},
			{`18446744073709551614`, `-1`},
			{`18446744073709551616`, `1.5`},
			{`18446744073709551616`, `true`},
		}
		kinds := []string{"Date", "DateTime", "String", "Bool", "Int64", "UInt64", "Float64", "Array(Nullable(Int64))", "Array(Nullable(Float64))", "Array(Nullable(String))"}
		for _, pair := range pairs {
			for _, column := range []string{"j", "d"} {
				if column == "j" && line == "26.3" && pair[0] == `18446744073709551616` {
					continue // 26.3 takes it in a Dynamic only
				}
				if column == "d" && line == "26.3" && pair[0] == `18446744073709551616` {
					continue // the body is declined (TestIngest_LongIntegerInADynamic)
				}
				record := func(value string) string {
					if column == "j" {
						return `{"j":{"p":` + value + `}}`
					}
					return `{"d":` + value + `}`
				}
				verdicts := func(records ...string) (out [][]string) {
					out = make([][]string, len(records))
					for _, kind := range append([]string{""}, kinds...) {
						var checks []Predicate
						if kind != "" {
							checks = []Predicate{{Column: column + "kind", Op: "=", Values: []string{kind}}}
						}
						b := ingestSource(t, eng, RoleShape{}, strings.Join(records, "\n"), checks...)
						require.Len(t, b.Rows, len(records), "%v %v %v", b.Refused, b.Declined, records)
						for i, r := range b.Rows {
							out[i] = append(out[i], fmt.Sprintf("%s %s %s %s", kind, r.CheckReason, r.Line, sourceText(t, r)))
						}
					}
					return out
				}
				a, b := record(pair[0]), record(pair[1])
				both, turned := verdicts(a, b), verdicts(b, a)
				for i, alone := range [][][]string{verdicts(a), verdicts(b)} {
					assert.Equal(t, alone[0], both[i], "%s beside %s", pair, column)
					assert.Equal(t, alone[0], turned[1-i], "%s beside %s", pair, column)
				}
			}
		}
	})
}

// TestReadRows_BesideRefused: a row has the answer that it has alone, whichever rows
// ClickHouse reads with it: rows that it cannot read, and rows that a computed column
// or the table's CHECK refuses, which fail the whole INSERT.
func TestReadRows_BesideRefused(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "id", Type: "UInt32"},
		{Name: "s", Type: "LowCardinality(String)"},
		{Name: "ok", Type: "UInt8", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "throwIf(s = 'bad')"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		settings, _ := parseSettings(FormatCSV, IngestOptions{})
		read := func(lines []string) []readBack {
			c := &cursor{format: FormatCSV, first: settings, later: settings}
			rows := make([]*insertRow, len(lines))
			for i, line := range lines {
				rows[i] = &insertRow{at: i, line: []byte(line)}
			}
			return tbl.readRows(c, rows, nil, nil)
		}
		kinds := []string{`[7,"ok"]`, `["x","ok"]`, `[7,"bad"]`, `[7,"fine"]`}
		alone := map[string]readBack{}
		for i, line := range kinds {
			alone[line] = read([]string{line})[0]
			require.Equal(t, i == 1 || i == 2, alone[line].refused, line)
			require.Equal(t, i == 0 || i == 3, alone[line].Line != nil, line)
		}
		random := rand.New(rand.NewPCG(1, 9)) //nolint:gosec // the same rows in every run
		for range 200 {
			lines := make([]string, 2+random.IntN(7))
			for i := range lines {
				lines[i] = kinds[random.IntN(len(kinds))]
			}
			for i, got := range read(lines) {
				require.Equal(t, alone[lines[i]], got, "%d of %s", i, lines)
			}
		}
	})
}

// TestIngest_TooLargeForTheClientsText: a record too large to go with the client's text
// goes as exported when the INSERT stores that as the same types and values, and is
// refused when it would not.
func TestIngest_TooLargeForTheClientsText(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "d", Type: "Dynamic"},
		{Name: "n", Type: "Float64"},
		{Name: "p", Type: "String"},
		{Name: "u", Type: "Dynamic", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toDate('2020-01-02')"},
	}
	large := strings.Repeat("x", maxSourced)
	onEachLine(t, columns, func(t *testing.T, eng *Engine, line string) {
		for i, tt := range []struct {
			record  string
			refused bool
		}{
			{`{"j":{ "a" : 2, "b":"\u0078"},"d":2.50,"n":2.0,"p":"` + large + `"}`, false},
			{`{"j":{"a":2.0},"p":"` + large + `"}`, true},
			{`{"d":[1.0,2],"n":2.0,"p":"` + large + `"}`, true},
			{`{"j":{"a":2.0,"p":"` + large + `"}}`, true},
		} {
			if line != "26.3" && i < 3 {
				continue // 26.3 has the client's text of the most columns
			}
			rows := ingestSource(t, eng, RoleShape{}, `{"d":3.0}`+"\n"+tt.record+"\n"+`{"d":4.0}`).Rows
			name := tt.record[:min(len(tt.record), 40)]
			require.Len(t, rows, 3, name)
			assert.Equal(t, "3.0", string(rows[0].Source["d"]), name)
			assert.Equal(t, "4.0", string(rows[2].Source["d"]), name)
			assert.Empty(t, rows[1].Source, name)
			if assert.Equal(t, tt.refused, rows[1].Declined, "%s: %s", name, rows[1].Message); tt.refused {
				assert.Regexp(t, `^the record is too large to be stored as sent: \d{7} bytes, of at most 1024000$`, rows[1].Message)
			}
		}
	})
}

// TestIngest_DefaultIsKeptOrRefused: a value that a DEFAULT fills in is stored as the
// value that the stream shows, if as another type, or its record is refused.
func TestIngest_DefaultIsKeptOrRefused(t *testing.T) {
	t.Parallel()
	const kept, refused = true, false
	values := []struct {
		expr string
		kept bool
	}{
		{"5", kept},
		{"toUInt64(5)", kept},
		{"toUInt64(18446744073709551615)", kept},
		{"toInt64(-9223372036854775808)", kept},
		{"toInt128(5)", kept},
		{"toUInt256(5)", kept},
		{"2.0", kept},
		{"0.1", kept},
		{"18446744073709549568.0", kept},
		{"-9223372036854774784.0", kept},
		{"1e21", kept},
		{"-1e21", kept},
		{"-1.7976931348623157e308", kept},
		{"toFloat32(0.1)", kept},
		{"toDecimal64(5.25, 2)", kept},
		{"toDecimal128('1234567.89', 2)", kept},
		{"toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0')", kept},
		{"map('k', toUInt64(5))", kept},
		{"tuple(toUInt64(5), 'a')", kept},
		// Read back as a String.
		{"1e20", refused},
		{"18446744073709551616.0", refused},
		{"999999999999999868928.0", refused},
		{"-9223372036854775808.0", refused}, // written as -9223372036854776000
		{"-999999999999999868928.0", refused},
		{"toInt128('1000000000000000000000')", refused},
		{"toInt128('18446744073709551616')", refused},
		{"toInt256('-9223372036854775809')", refused},
		{"[toUInt128('18446744073709551616')]", refused},
		{"map('k', toUInt256('18446744073709551616'))", refused},
		// Read back as a float, which has fewer digits.
		{"toDecimal128('123456789012345678901.5', 1)", refused},
		{"toDecimal64('9007199254740993.5', 1)", refused},
		{"toDecimal64('0.12345678901234567', 17)", refused},
		{"[toDecimal128('123456789012345678901.5', 1)]", refused},
		{"tuple(toDecimal128('123456789012345678901.5', 1), 'a')", refused},
	}
	id := discovery.Column{Name: "id", Type: "UInt8", Position: 1}
	var tables []*discovery.TableSchema
	for i, v := range values {
		for typ, expr := range map[string]string{"Dynamic": v.expr, "Array(Dynamic)": "[CAST(" + v.expr + " AS Dynamic)]", "Map(String, Dynamic)": "map('k', CAST(" + v.expr + " AS Dynamic))"} {
			tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("%d %s", i, typ), Columns: []discovery.Column{id, {Name: "v", Type: typ, Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: expr}}})
		}
	}
	onEachLine(t, []discovery.Column{id}, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("defaults")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for _, table := range tables {
			var i int
			_, err := fmt.Sscanf(table.Name, "%d", &i)
			require.NoError(t, err)
			what := table.Columns[1].Type + " DEFAULT " + table.Columns[1].DefaultExpression
			b, err := eng.IngestRole(t.Context(), who, table.Name, RoleShape{}, FormatJSONEachRow, IngestOptions{}, []byte(`{"id":1}`))
			require.NoError(t, err, what)
			require.Nil(t, b.Refused, what)
			require.Empty(t, b.Declined, what)
			require.Len(t, b.Rows, 1, what)
			if !values[i].kept {
				assert.Nil(t, b.Rows[0].Line, "%s: %s", what, b.Rows[0].Line)
				assert.Equal(t, `column "v" holds a value that would be stored as another one`, b.Rows[0].Message, what)
				continue
			}
			if !assert.NotNil(t, b.Rows[0].Line, "%s: %s", what, b.Rows[0].Message) {
				continue
			}
			tbl := tableOf(t, eng, who, table.Name)
			res, err := exportFrom(tbl.c.schema, chtypes.JSONCompactEachRow, b.Rows[0].Line, tbl.withInference(InsertSettings(), true), nil, nil)
			require.NoError(t, err, what)
			require.Equal(t, chtypes.Accepted, res.Outcome, what)
			assert.JSONEq(t, string(b.Rows[0].Line), string(span(res, 0)), "%s: stored as shown", what)
		}
	})
}

// TestIngest_EveryRowReadsBack: the INSERT gets each value in a text that
// ClickHouse reads as the value it judged, whatever its own writer makes of it.
func TestIngest_EveryRowReadsBack(t *testing.T) {
	t.Parallel()
	var columns []discovery.Column
	for i, c := range misread {
		columns = append(columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: c.typ})
	}
	onEachLine(t, columns, func(t *testing.T, eng *Engine, line string) {
		for i, c := range misread {
			for _, value := range c.values {
				record := fmt.Sprintf(`{"c%d":%s}`, i, value)
				b := ingestSource(t, eng, RoleShape{}, record)
				if b.Refused != nil && line != "26.3" && value == `""` {
					continue // only 26.3 reads it as a Bool
				}
				require.Nil(t, b.Refused, "%s: %s", c.typ, record)
				require.Len(t, b.Rows, 1)
				if assert.NotNil(t, b.Rows[0].Line, "%s: %s: %s", c.typ, record, b.Rows[0].Message) {
					requireOneRow(t, eng, b.Columns, []byte(record), b.Rows[0])
				}
			}
		}
	})
}

// TestIngest_ManyToRefuse: of the 4,096 rows of a window, those that would be stored as
// another type are refused, however many they are, and no other.
func TestIngest_ManyToRefuse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, typ  string
		format     Format
		good, some string
	}{
		{"by the text", "Variant(Map(String, UInt8), Tuple(a Dynamic))", FormatJSONEachRow, `{"id":%d,"v":{"a":"y","c":"x"}}`, `{"id":%d,"v":{"a":1,"c":"x"}}`},
		{"in CSV", "Map(String, Dynamic)", FormatCSV, `%d,"{'k':1e400}"`, `%d,"{'k':21.0}"`},
	}
	for _, tt := range tests {
		for _, every := range []int{8, 512} {
			t.Run(fmt.Sprintf("%s, one in %d", tt.name, every), func(t *testing.T) {
				t.Parallel()
				var body strings.Builder
				for i := range 2 * 4096 {
					line := tt.good
					if i%every == 1 {
						line = tt.some
					}
					fmt.Fprintf(&body, line+"\n", i)
				}
				eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "id", Type: "UInt32", Position: 1}, {Name: "v", Type: tt.typ, Position: 2}}})
				b, err := tableOf(t, eng, tenant.Default, "src").Ingest(tt.format, []byte(body.String()))
				require.NoError(t, err)
				require.Len(t, b.Rows, 2*4096)
				for i, v := range b.Rows {
					require.Equal(t, i%every == 1, v.Declined, "record %d: %s", i, v.Message)
				}
			})
		}
	}
}

// TestIngest_TimesInManyColumns: a CSV or TSV record is read once more for the times in all
// of its columns, not once for each, and the column with one written in another way is named.
// It measures time, so it is not parallel to other tests.
func TestIngest_TimesInManyColumns(t *testing.T) { //nolint:tparallel // its time is compared
	const columns, rows = 60, 20
	table := &discovery.TableSchema{Name: "many"}
	for i := range columns {
		typ := "Array(JSON)"
		if i%2 == 1 {
			typ = "Map(String, JSON)"
		}
		table.Columns = append(table.Columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: typ, Position: uint64(i + 1)})
	}
	onEachLine(t, table.Columns, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("many")
		eng.Bind(who, line+".1.1", "UTC", []*discovery.TableSchema{table})
		judge := func(value string, other int) (out []RowVerdict, took time.Duration) {
			var body []byte
			for row := range rows {
				for i := range columns {
					v, sep := value, ","
					if row == 3 && i == other {
						v = "2021-01-01 00:00:00"
					}
					if i == columns-1 {
						sep = "\n"
					}
					field := `['{""k"":""` + v + `"",""p"":""` + strings.Repeat("a", 300) + `""}']`
					if i%2 == 1 {
						field = `{'m':` + field[1:len(field)-1] + `}`
					}
					body = append(body, `"`+field+`"`+sep...)
				}
			}
			start := time.Now()
			b, err := tableOf(t, eng, who, table.Name).Ingest(FormatCSV, body)
			took = time.Since(start)
			require.NoError(t, err)
			require.Len(t, b.Rows, rows)
			return b.Rows, took
		}
		for _, other := range []int{0, 1, 41} {
			out, _ := judge("2021-01-01T00:00:00Z", other)
			for i, v := range out {
				assert.Equal(t, i != 3, v.Accepted, "row %d: %s", i, v.Message)
			}
			assert.Equal(t, otherType(fmt.Sprintf(`column "c%d"`, other)), out[3])
		}
		least := func(value string) time.Duration {
			best := time.Hour
			for range 3 {
				out, took := judge(value, -1)
				for i, v := range out {
					require.True(t, v.Accepted, "row %d: %s", i, v.Message)
				}
				best = min(best, took)
			}
			return best
		}
		none, some := least("not a time"), least("2021-01-01T00:00:00Z")
		t.Logf("%v without a time, %v with one in each column", none, some)
		assert.Less(t, some, 6*none)
	})
}

// TestTypeComparison_Search: without the hashes, rows are looked for by halves, as long as
// maxRereads calls find them. After that a row says that it was not checked.
func TestTypeComparison_Search(t *testing.T) {
	t.Parallel()
	const n = 1024
	for _, others := range []int{1, 16, 256} {
		eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "d", Type: "Dynamic", Position: 1}}})
		tbl := tableOf(t, eng, tenant.Default, "src")
		require.Nil(t, tbl.c.alone.lazy(&tbl.c.alone.hashed, func() []colDecl { return []colDecl{{Name: "d", Type: "Nope"}} }))
		c, _ := newCursor(FormatJSONEachRow, IngestOptions{}, nil)
		c.later = c.settings()
		var rows []typedRow
		for i := range n {
			text := json.RawMessage("20")
			if i%(n/others) == n/others/2 {
				text = json.RawMessage("20.0")
			}
			rows = append(rows, textRow(i, []json.RawMessage{text}, []json.RawMessage{json.RawMessage("20")}))
		}
		out := Batch{Rows: make([]RowVerdict, n)}
		tbl.alike(c, "d").decline(rows, "d", out)
		unchecked := 0
		for i, v := range out.Rows {
			switch {
			case strings.Contains(v.Message, "not checked by itself"):
				unchecked++
			case i%(n/others) == n/others/2:
				assert.Equal(t, otherType(`column "d"`), v, "%d others: row %d", others, i)
			default:
				assert.Equal(t, RowVerdict{}, v, "%d others: row %d", others, i)
			}
		}
		assert.Equal(t, others == 256, unchecked > 0, "%d others", others)
	}
}

// TestIngest_ValueAloneOrAfterOthers: a CSV or TSV value has the answer that it gets as a
// body of its own, whatever the record before it holds.
func TestIngest_ValueAloneOrAfterOthers(t *testing.T) {
	t.Parallel()
	var tables []*discovery.TableSchema // one for each type: what one column needs, the others get too
	types := []string{"Dynamic", "Array(Dynamic)", "Map(String, Dynamic)", "Tuple(Dynamic, UInt8)", "Tuple(Array(Dynamic), UInt8)", "Variant(Array(Dynamic), String)", "Nullable(Tuple(Dynamic, UInt8))"}
	for i, typ := range types {
		tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{{Name: "v", Type: typ, Position: 1}}})
	}
	values := []string{
		"5", "true", "'x'", "[true]", "[1,'x']", "[1,[2]]", "1e3", "18446744073709551616",
		"[(1,2),(3,4,5)]", "{1:2,'a':3}", "[[1],(2)]", "[{'a':1},[2]]", "{'a':[1],'b':(2,3)}", "[(1),(2,3)]", "[1,2]", "['x','2021-01-01']", "{'a':1,'b':2.5}", "{1:'x'}", "(1,2)",
		"[[1]]", "[{'a':1}]", "{'a':[1]}", "[2.5]", `{"a":1}`,
	}
	befores := []string{"5", "true", "[[1]]", "[{'a':1}]", "{'a':[1]}"}
	forms := map[string][]string{ // of each type's CSV and TSV field
		types[0]: {`"%s"`, "%s"}, types[1]: {`"[%s]"`, "[%s]"}, types[2]: {`"{'k':%s}"`, "{'k':%s}"},
		types[3]: {`"%s",7`, "(%s,7)"}, types[4]: {`"[%s]",7`, "([%s],7)"}, types[5]: {`"%s"`, "%s"}, types[6]: {`"(%s,7)"`, "(%s,7)"},
	}
	onEachLine(t, tables[0].Columns, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("alone")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for i, typ := range types {
			for f, format := range []Format{FormatCSVWithNames, FormatTSVWithNames} {
				if line == "26.3" && format == FormatCSVWithNames && strings.HasPrefix(typ, "Nullable(Tuple(") {
					continue // two fields there
				}
				judge := func(values ...string) (answers []string) {
					body := "v\n"
					for _, value := range values {
						if format == FormatCSVWithNames {
							value = strings.ReplaceAll(value, `"`, `""`)
						}
						body += fmt.Sprintf(forms[typ][f], value) + "\n"
					}
					b, err := eng.IngestRole(t.Context(), who, tables[i].Name, RoleShape{}, format, IngestOptions{}, []byte(body))
					require.NoError(t, err)
					for _, row := range b.Rows {
						answers = append(answers, fmt.Sprint(row.Accepted, row.Declined, string(row.Line), sourceText(t, row)))
					}
					return answers
				}
				var taken, alone []string // the values that the type takes, and their answers
				for _, value := range values {
					if one := judge(value); len(one) == 1 {
						taken, alone = append(taken, value), append(alone, one[0])
					}
				}
				require.Greater(t, len(taken), 5, typ)
				for _, before := range befores {
					if !slices.Contains(taken, before) {
						continue
					}
					var body []string // before, a value, before, the next value, …
					for _, value := range taken {
						body = append(body, before, value)
					}
					answers := judge(body...)
					require.Len(t, answers, len(body), "%s, format %v: after %s", typ, format, before)
					for n, value := range taken {
						assert.Equal(t, alone[n], answers[2*n+1], "%s, format %v: %s after %s", typ, format, value, before)
					}
				}
			}
		}
	})
}

// TestIngest_GoodBesideRefused: a record beside others that are read by themselves, and
// beside one that is refused, has the answer that it gets as a body of its own.
func TestIngest_GoodBesideRefused(t *testing.T) {
	t.Parallel()
	tests := []struct {
		typ, good, refused string
	}{
		{"Tuple(JSON, UInt8)", `{"a":[["12:34:56",18446744073709551615],["2021-01-01T00:00:00Z"]]}`, `{"a":["2021-01-01",2.0]}`},
		{"Tuple(JSON(a Dynamic), UInt8)", `{"a":[{"a":"x","b":18446744073709551615},{"a":"2021-01-01T00:00:00Z"}]}`, `{"a":[1e3]}`},
		{"Tuple(JSON(max_dynamic_paths=1), UInt8)", `{"a":5,"b":"2021-01-01T00:00:00Z"}`, `{"b":"2021-01-01T00:00:00Z","a":5}`}, // the first path has the place
	}
	var tables []*discovery.TableSchema
	for i, tt := range tests {
		tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{{Name: "v", Type: tt.typ, Position: 1}}})
	}
	onEachLine(t, tables[0].Columns, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("beside")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for i, tt := range tests {
			judge := func(values ...string) []RowVerdict {
				body := "v\n"
				for _, value := range values {
					body += `"` + strings.ReplaceAll(value, `"`, `""`) + "\",7\n"
				}
				b, err := tableOf(t, eng, who, tables[i].Name).Ingest(FormatCSVWithNames, []byte(body))
				require.NoError(t, err)
				require.Len(t, b.Rows, len(values))
				return b.Rows
			}
			assert.True(t, judge(tt.good)[0].Accepted, tt.typ)
			for _, many := range []int{1, 100} {
				for n, v := range judge(append([]string{tt.refused}, slices.Repeat([]string{tt.good}, many)...)...) {
					assert.Equal(t, n > 0, v.Accepted, "%s: record %d, before %d: %s", tt.typ, n, many, v.Message)
				}
			}
		}
	})
}

// TestIngest_ManyPathsBesideATime: records whose JSON has keys of their own get the
// answers that each gets as a body of its own, however many calls that takes.
func TestIngest_ManyPathsBesideATime(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "j", Type: "Array(JSON)"}}, func(t *testing.T, eng *Engine, _ string) {
		record := func(key string, i int) string {
			time := []string{"2021-01-01 00:00:00", "2021-01-01T00:00:00Z", "2021-01-01", "x"}[i%4]
			return fmt.Sprintf(`"['{""%s"":""%s"",""b"":1,""c"":2}']"`+"\n", key, time)
		}
		judge := func(body string) []RowVerdict {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSV, IngestOptions{}, []byte(body))
			require.NoError(t, err)
			return b.Rows
		}
		var declined []bool
		for i := range 4 {
			declined = append(declined, judge(record("k", i))[0].Declined)
		}
		require.Contains(t, declined, true)
		require.Contains(t, declined, false)
		var body strings.Builder
		for i := range 5000 {
			body.WriteString(record(fmt.Sprintf("k%d", i%1500), i))
		}
		rows := judge(body.String())
		require.Len(t, rows, 5000)
		for i, r := range rows {
			require.Equal(t, declined[i%4], r.Declined, "record %d: %s", i, r.Message)
		}
	})
}

// TestPairLeaves_OneKeyManyTimes: a Map with one key sent many times takes about as long
// as one with as many keys. It measures time, so it is not parallel to other tests.
func TestPairLeaves_OneKeyManyTimes(t *testing.T) {
	const many = 60_000
	pair := func(key func(i int) string) time.Duration {
		var text strings.Builder
		for i := range many {
			fmt.Fprintf(&text, `,"%s":{}`, key(i))
		}
		own := []byte("{" + text.String()[1:] + "}")
		leaves, ok := readLeaves(own, true)
		require.True(t, ok)
		start := time.Now()
		read := pairLeaves(own, own, leaves, leaves)
		took := time.Since(start)
		for i := range read {
			require.Same(t, &leaves[i], read[i].leaf)
		}
		return took
	}
	apart := pair(func(i int) string { return fmt.Sprintf("k%d", i) })
	assert.Less(t, pair(func(int) string { return "k" }), 10*apart+time.Second)
}

// TestWithTimes_ManyDates: a cell costs the same per date however many it has. Were
// each looked for in the whole of the client's text, these would take minutes.
func TestWithTimes_ManyDates(t *testing.T) {
	t.Parallel()
	const dates = 1 << 15
	m := &sourceColumns{clocks: map[string]bool{"j": true}, places: map[string]*declared{"j": {value: true, below: true}}}
	year := strconv.Itoa(time.Now().UTC().Year())
	var keys, values strings.Builder
	for i := range dates {
		fmt.Fprintf(&keys, `"%s-01-01a%d":1.0,`, year, i)
		fmt.Fprintf(&values, `"k%d":"%s-01-01T00:00:00Z",`, i, year)
	}
	for name, tt := range map[string]struct{ cell, sent string }{
		"keys":               {`{` + keys.String() + `"z":1}`, `{` + keys.String() + `"z":1.0}`},
		"values of no place": {`{` + values.String() + `"z":1}`, `{"other":"` + strings.Repeat("x", 1<<19) + year + `","z":1.0}`},
	} {
		text, ok := m.withTimes(FormatJSONEachRow, "j", []byte(tt.cell), []byte(tt.sent))
		assert.True(t, ok, name)
		assert.Equal(t, len(tt.sent), len(text), name)
	}
}

// TestIngest_VariantPickedByDroppedValue: a key that is not stored can be what a member of
// a Variant is picked by. The record is refused then, and else goes without the key.
func TestIngest_VariantPickedByDroppedValue(t *testing.T) {
	t.Parallel()
	const refused = ""
	long := `"` + strings.Repeat("x", maxSourced) + `"`
	tests := []struct{ typ, sent, want string }{
		{"Variant(Map(String, UInt8), Tuple(a UInt8))", `{"a":1,"c":"x"}`, refused},
		{"Variant(Map(String, UInt8), Tuple(a UInt8))", `{"c":"x"}`, refused},
		{"Variant(Map(String, UInt8), Tuple(a UInt8))", `{"a":1,"c":{}}`, refused},
		{"Variant(Map(String, UInt8), Tuple(a UInt8))", `{"a":1,"c":[]}`, refused},
		{"Variant(Map(String, UInt8), Tuple(a UInt8))", `{"a":1,"c":` + long + `}`, refused},
		{"Variant(Map(String, UInt8), String, Tuple(a UInt8))", `{"a":1,"c":"x"}`, refused},
		{"Variant(Array(Map(String, UInt8)), Array(Tuple(a UInt8)))", `[{"a":1,"c":"x"}]`, refused},
		{"Map(String, Variant(Map(String, UInt8), Tuple(a UInt8)))", `{"k":{"a":1,"c":"x"}}`, refused},
		{"Tuple(x Variant(Map(String, UInt8), Tuple(a UInt8)), d Dynamic)", `{"x":{"a":1,"c":"x"},"d":2.0}`, refused},
		{"Tuple(x Variant(Map(String, UInt8), Tuple(a UInt8)), s String)", `{"x":{"a":1,"c":"x"},"s":` + long + `}`, refused},
		{"JSON(x Variant(Map(String, UInt8), Tuple(a UInt8)))", `{"x":{"a":1,"c":"x"}}`, refused},
		{"Variant(JSON(SKIP s), Map(String, UInt8))", `{"a":1,"s":"x"}`, refused},
		{"Variant(JSON, Map(String, UInt8))", `{"a":1,"s":{}}`, `{"a":1,"s":{}}`},
		{"Variant(Tuple(a UInt8), Tuple(b UInt8))", `{"a":"x","b":2}`, refused},
		{"Variant(Map(String, UInt8), Tuple(a Dynamic))", `{"a":2.0,"c":"x"}`, `{"a":2.0}`},
		{"Variant(Map(String, UInt8), Tuple(a Dynamic))", `{"a":"y","c":"x"}`, `{"a":"y"}`},
		{"Variant(Array(UInt8), Tuple(a Dynamic))", `{"a":2.0,"c":"x"}`, `{"a":2.0}`},
		{"Variant(JSON(SKIP s), Array(UInt8))", `{"a":2.0,"s":"x"}`, `{"a":2.0}`},
		{"Variant(JSON(SKIP s), String)", `{"a":2.0,"s":"x"}`, `{"a":2.0,"s":"x"}`}, // stored as the text it is
	}
	var columns []discovery.Column
	for i, tt := range tests {
		columns = append(columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: tt.typ})
	}
	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		for i, tt := range tests {
			b := ingestSource(t, eng, RoleShape{}, fmt.Sprintf(`{"c%d":%s}`, i, tt.sent))
			require.Nil(t, b.Refused, tt.typ)
			require.Len(t, b.Rows, 1, b.Declined)
			row, name := b.Rows[0], fmt.Sprintf("%s: %.40s", tt.typ, tt.sent)
			if !assert.Equal(t, tt.want != refused, row.Accepted && row.Line != nil, "%s: %s", name, row.Message) || tt.want == refused {
				continue
			}
			cell, own := row.Source[columns[i].Name]
			if !own {
				var cells []json.RawMessage
				require.NoError(t, json.Unmarshal(row.Line, &cells))
				cell = cells[slices.Index(b.Columns, columns[i].Name)]
			}
			assert.Equal(t, tt.want, string(cell), name)
		}
	})
}

// TestIngest_DroppedValuesAreNotKept: a value that the column's type drops is in no part
// of the event, whatever it stands beside, nor does it count for the record's size.
func TestIngest_DroppedValuesAreNotKept(t *testing.T) {
	t.Parallel()
	tests := []struct{ typ, sent, want string }{
		{"JSON(SKIP gone)", `{"gone":"gone","a":2.0}`, `{"a":2.0}`},
		{"JSON(SKIP gone)", `{ "a" : 2.0 , "gone" : {"gone":[1,null]} }`, `{ "a" : 2.0 }`},
		{"JSON(SKIP gone)", `{"gone":1,"a":2}`, ""},
		{"JSON(SKIP REGEXP 'go.*')", `{"a":2.0,"gone":"gone","b":{"c":1.0}}`, `{"a":2.0,"b":{"c":1.0}}`},
		{"JSON(SKIP a.gone)", `{"a.gone":1,"a.b":2.0,"c":{"d":3.0}}`, `{"a.b":2.0,"c":{"d":3.0}}`},
		{"JSON(SKIP gone, b UInt32)", `{"gone":7,"a":2.0}`, `{"a":2.0}`},
		{"JSON(SKIP gone, b UInt32)", `{"x.y":2.0,"gone":7}`, `{"x.y":2.0}`},
		{"JSON(a Array(JSON(SKIP gone)))", `{"a":[{"b":2.0,"gone":1},{"gone":"gone"}]}`, `{"a":[{"b":2.0},{}]}`},
		{"JSON(a Tuple(Dynamic, UInt8))", `{"a":[2.0,3,"gone"]}`, `{"a":[2.0,3]}`},
		{"JSON(a Point)", `{"a":[1.0,2.0,"gone"],"b":2.0}`, `{"a":[1.0,2.0],"b":2.0}`},
		{"Tuple(a Dynamic)", `{"a":2.0,"gone":"gone"}`, `{"a":2.0}`},
		{"Tuple(a Dynamic, m Map(Date, Dynamic))", `{"gone":"gone","m":{"2026-1-2":2.0},"a":1.0}`, `{"m":{"2026-01-02":2.0},"a":1.0}`},
		{"Array(Tuple(a Dynamic))", `[{"a":2.0},{"gone":"gone"}]`, `[{"a":2.0},{}]`},
		{"Map(String, JSON(SKIP gone))", `{"k":{"a":2.0,"gone":"gone"}}`, `{"k":{"a":2.0}}`},
		{"Map(String, Tuple(a Dynamic))", `{"k":{"a":2.0,"gone":1},"k":{"gone":1,"a":[3.0,1]}}`, `{"k":{"a":2.0},"k":{"a":[3.0,1]}}`},
		{"Tuple(m Map(String, Array(Dynamic)))", `{"gone":1,"m":{"k":[1.0,2],"k":[3.0]}}`, `{"m":{"k":[1.0,2],"k":[3.0]}}`},
		{"JSON(SKIP gone)", `{"z":1.0,"gone":1,"b":[{"a":2.0}],"b":{"c":3.0}}`, `{"z":1.0,"b":[{"a":2.0}],"b":{"c":3.0}}`},
		{"Map(DateTime, JSON(SKIP gone))", `{"2021-01-01 00:00:00":{"a":1,"gone":1},"2021-01-01T00:00:00Z":{"a":{"b":2}}}`, ""},
		{"Tuple(a Dynamic, b Dynamic)", `{"gone":1,"a":2.0}`, `{"a":2.0}`},
		{"Tuple(user Tuple(id UInt64), a Dynamic)", `{"user.id":"gone","user":{"id":7},"a":2.0}`, `{"user":{"id":7},"a":2.0}`},
		{"Array(Tuple(user Tuple(id UInt64), a Dynamic))", `[{"user.id":"gone","a":2.0},{"a":3.0,"user":{"id":7},"user.id":"gone"}]`, `[{"a":2.0},{"a":3.0,"user":{"id":7}}]`},
		{"Tuple(user Tuple(id UInt64), `user.id` String, a Dynamic)", `{"user.id":"kept","user":{"id":7,"id.x":"gone"},"a":2.0}`, `{"user.id":"kept","user":{"id":7},"a":2.0}`},
		{"JSON(b Tuple(a UInt8, b String))", `{"b":{"b":"y","b":"gone"},"n":2.0}`, `{"b":{"b":"y"},"n":2.0}`},
		{"JSON(b.c Array(Tuple(a UInt8, b String)))", `{"b":{"c":[{"b":"y","a":1,"b":"gone"}]},"n":2.0}`, `{"b":{"c":[{"b":"y","a":1}]},"n":2.0}`},
		{"JSON(b Map(String, Tuple(a UInt8, b String)))", `{"b":{"a.b":{"b":"y","b":"gone"},"a":{"b":"z","b.c":"gone"}},"n":2.0}`, `{"b":{"a.b":{"b":"y"},"a":{"b":"z"}},"n":2.0}`},
		{"JSON(SKIP gone, s String)", `{"s":{"kept":1,"b":2.0},"gone":1}`, `{"s":{"kept":1,"b":2.0}}`},
		{"JSON(a JSON(b Tuple(c UInt8, d String)))", `{"a":{"b":{"d":"y","d":"gone"}},"n":2.0}`, `{"a":{"b":{"d":"y"}},"n":2.0}`},
		{"JSON(a.b Tuple(c UInt8, d String))", `{"a.b":{"d":"y","d":"gone"},"n":2.0}`, `{"a.b":{"d":"y"},"n":2.0}`},
		{"Variant(String, Tuple(a Dynamic))", `{"a":2.0,"gone":1}`, `{"a":2.0}`},
		{"JSON(SKIP gone)", `{"gone":"` + strings.Repeat("gone", maxSourced/2) + `","a":2.0}`, `{"a":2.0}`},
	}
	var columns []discovery.Column
	for i, tt := range tests {
		columns = append(columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: tt.typ})
	}
	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		for i, tt := range tests {
			b := ingestSource(t, eng, RoleShape{}, fmt.Sprintf(`{"c%d":%s}`, i, tt.sent))
			require.Nil(t, b.Refused, tt.typ)
			require.Len(t, b.Rows, 1, b.Declined)
			row := b.Rows[0]
			require.True(t, row.Accepted, "%s: %s", tt.typ, row.Message)
			assert.Equal(t, tt.want, string(row.Source[columns[i].Name]), tt.typ)
			assert.NotContains(t, string(row.Line)+sourceText(t, row), "gone", tt.typ)
		}
	})
}

// TestSameText_LongPaths: a value costs the same however long its path is. Were
// it the path's length each, this text would take minutes.
func TestSameText_LongPaths(t *testing.T) {
	t.Parallel()
	const deep = 900
	open := strings.Repeat(`{"`+strings.Repeat("k", 1000)+`":`, deep) + "["
	shut := "]" + strings.Repeat("}", deep)
	numbers := strings.TrimSuffix(strings.Repeat("1.5,", 1<<16), ",")
	assert.True(t, (&sourceColumns{}).sameText("j", []byte(open+numbers+shut), []byte(open+" "+numbers+shut)))
}

// TestIngest_EveryBodyCanBeCut: no body, however broken, leads the walk to read
// its rest in one call, which only a build that places no records would.
func TestIngest_EveryBodyCanBeCut(t *testing.T) {
	t.Parallel()
	pieces := []string{"\n", "\r", "\ufeff", "[", "]", "{", "}", ",", ";", "\"", "'", "\\", "\t", " ", "\x00", "\xff", "null", "{}", "1", "[]"}
	onEachLine(t, windowTable().Columns[:2], func(t *testing.T, eng *Engine, _ string) {
		tbl, err := eng.Table(tenant.Default, "src")
		require.NoError(t, err)
		t.Cleanup(tbl.Release)
		windows := []Limits{{Bytes: 1 << 30, Records: 2}, {Bytes: 1, Records: 1 << 30}, {Bytes: 24, Records: 3}}
		var bodies, calls int
		walk := func(format Format, body string) {
			bodies++
			for _, lim := range windows {
				c, err := newCursor(format, IngestOptions{Window: lim}, []byte(body))
				require.NoError(t, err)
				for !c.done {
					b, err := tbl.ingestNext(c, nil)
					calls++
					require.NoError(t, err)
					require.False(t, c.whole, "%s, windows %+v: %q", format, lim, body)
					if b.Refused != nil || b.Declined != "" {
						break
					}
				}
			}
		}
		rnd := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: not security-sensitive
		for _, format := range slices.Sorted(maps.Keys(cutBodies)) {
			for _, body := range cutBodies[format] {
				walk(format, body)
				for range 60 {
					broken := body
					for range 1 + rnd.IntN(3) {
						i := rnd.IntN(len(broken) + 1)
						j := min(len(broken), i+rnd.IntN(4)*rnd.IntN(2))
						broken = broken[:i] + pieces[rnd.IntN(len(pieces))] + broken[j:]
					}
					walk(format, broken)
				}
			}
		}
		windows = []Limits{defaultLimits}
		walk(FormatJSONEachRow, strings.Repeat(" ", defaultLimits.Bytes+1)+"["+strings.Repeat(`{"id":1},`, defaultLimits.Records)+`{"id":2}]`)
		t.Logf("%d bodies, %d windows", bodies, calls)
	})
}

// TestIngest_UncuttableBodyIsReadUnderAMemoryLimit: a body that cannot be cut
// is read in one call, which either answers every record or is declined at its
// memory limit with none, also after windows that were answered.
func TestIngest_UncuttableBodyIsReadUnderAMemoryLimit(t *testing.T) {
	t.Parallel()
	onEachLine(t, windowTable().Columns, func(t *testing.T, eng *Engine, _ string) {
		tbl, err := eng.Table(tenant.Default, "src")
		require.NoError(t, err)
		t.Cleanup(tbl.Release)
		for _, tt := range []struct {
			name            string
			records, before int
			want            string // in Declined; "" when the body is answered
		}{
			{"a window's worth", 4096, 0, ""},
			{"many windows' worth", 1_000_000, 0, "reason call-memory-budget"}, // the macOS build holds over 200,000
			{"many windows' worth after a window", 1_000_000, 1, "reason call-memory-budget"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				c, err := newCursor(FormatJSONEachRow, IngestOptions{}, []byte(strings.Repeat(`{"id":1,"s":"x"}`+"\n", tt.records)))
				require.NoError(t, err)
				for range tt.before {
					b, err := tbl.ingestNext(c, nil)
					require.NoError(t, err)
					require.NotEmpty(t, b.Rows)
					require.False(t, c.done)
				}
				c.whole = true
				b, err := tbl.ingestNext(c, nil)
				require.NoError(t, err)
				assert.True(t, c.done)
				if tt.want == "" {
					assert.Len(t, b.Rows, tt.records)
					assert.Empty(t, b.Declined)
					return
				}
				assert.Contains(t, b.Declined, tt.want)
				assert.Empty(t, b.Rows)
			})
		}
	})
}

// TestIngest_DefaultWindowsFollowTheTablesWidth: on the default limits a body
// is cut by the table's own column count, on the plain path and on the role
// path the API runs, whatever the role may write. Each window reads its own
// clock, so the distinct now64(9) values in the rows count the windows.
func TestIngest_DefaultWindowsFollowTheTablesWidth(t *testing.T) {
	t.Parallel()
	const columns, records = 64, 1000
	cols := []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "t", Type: "DateTime64(9)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "now64(9)", Position: 2},
	}
	for i := len(cols); i < columns; i++ {
		cols = append(cols, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: "Nullable(String)", IsNullable: true, Position: uint64(i + 1)})
	}
	eng := testEngine(t, &discovery.TableSchema{Name: "wide", Columns: cols})
	var buf strings.Builder
	for i := range records {
		fmt.Fprintf(&buf, `{"id":%d}`+"\n", i)
	}
	body := []byte(buf.String())
	windows := func(b Batch, err error) int {
		require.NoError(t, err)
		require.Len(t, b.Rows, records)
		seen := map[string]bool{}
		for _, r := range b.Rows {
			require.True(t, r.Accepted, r.Message)
			seen[strings.Split(strings.Trim(string(r.Line), "[]"), ", ")[1]] = true
		}
		return len(seen)
	}
	plain := func(lim Limits) int {
		tbl, err := eng.Table(tenant.Default, "wide")
		require.NoError(t, err)
		defer tbl.Release()
		return windows(tbl.IngestWith(FormatJSONEachRow, IngestOptions{Window: lim}, body))
	}
	perWindow := defaultLimits.Cells / columns
	require.Less(t, perWindow, records, "the body must span windows")
	want := (records + perWindow - 1) / perWindow
	assert.Equal(t, want, plain(Limits{}), "IngestWith on the default limits")
	assert.Equal(t, 1, plain(Limits{Bytes: defaultLimits.Bytes, Records: defaultLimits.Records}), "the control: the same limits without the value cap")
	for name, shape := range map[string]RoleShape{
		"a role that writes every column":    {},
		"a role that writes one column only": {Columns: []string{"id"}},
	} {
		got := windows(eng.IngestRole(context.Background(), tenant.Default, "wide", shape, FormatJSONEachRow, IngestOptions{}, body))
		assert.Equal(t, want, got, "IngestRole, %s: the cap counts the table's columns", name)
	}
}

// TestIngest_LargeRecordsAreReadAlone: a record larger than a window is read by itself,
// and the small ones behind it come a capped window at a time. Each window reads its own
// clock, so the now64(9) values tell the windows apart.
func TestIngest_LargeRecordsAreReadAlone(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, windowTable())
	tbl, err := eng.Table(tenant.Default, "win")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	lim := Limits{Bytes: 4 << 10, Records: 64}
	const small = 1000
	pad := strings.Repeat("p", 6<<10)
	lines := func(large, line string) string {
		var b strings.Builder
		for i := 1; i <= 2; i++ {
			fmt.Fprintf(&b, large, i)
		}
		for i := 1; i <= small; i++ {
			fmt.Fprintf(&b, line, i)
		}
		return b.String()
	}
	ndjson := lines(`{"id":%d,"s":"`+pad+`"}`+"\n", `{"id":%d}`+"\n")
	array := "[" + strings.ReplaceAll(strings.TrimSpace(ndjson), "\n", ",") + "]"
	tests := []struct {
		name   string
		format Format
		body   string
	}{
		{"ndjson", FormatJSONEachRow, ndjson},
		{"array", FormatJSONEachRow, array},
		{"csv names", FormatCSVWithNames, "id,s\n" + lines("%d,"+pad+"\n", "%d,x\n")},
		{"tsv names", FormatTSVWithNames, "id\ts\n" + lines("%d\t"+pad+"\n", "%d\tx\n")},
		{"csv names, large ones all newlines", FormatCSVWithNames, "id,s\n" + lines(`%d,"`+strings.Repeat("\n", len(pad))+`"`+"\n", "%d,x\n")},
		{"tsv names, large ones all newlines", FormatTSVWithNames, "id\ts\n" + lines("%d\t"+strings.Repeat("\\\n", len(pad)/2)+"\n", "%d\tx\n")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := tbl.IngestWith(tt.format, IngestOptions{Window: lim}, []byte(tt.body))
			require.NoError(t, err)
			require.Len(t, b.Rows, small+2, answer(b))
			windows := map[string]int{}
			clock := func(r RowVerdict) string {
				return string(r.Line[bytes.LastIndex(r.Line, []byte(", "))+2:])
			}
			for _, r := range b.Rows {
				require.True(t, r.Accepted, r.Message)
				windows[clock(r)]++
			}
			for i, r := range b.Rows[:2] {
				assert.Equal(t, 1, windows[clock(r)], "records beside large record %d", i+1)
			}
			largest := slices.Max(slices.Collect(maps.Values(windows)))
			assert.LessOrEqual(t, largest, lim.Records)
			assert.Greater(t, largest, lim.Records/2, "the small records still fill their windows")
		})
	}
}

// TestIngest_RecordOfManyWindows: a record several times the size of the default window
// is judged by itself, whatever it holds and wherever in the body it stands, and the
// small ones around it are stored.
func TestIngest_RecordOfManyWindows(t *testing.T) {
	t.Parallel()
	const size, small = 12 << 20, 50
	cols := []discovery.Column{{Name: "id", Type: "UInt32", Position: 1}, {Name: "v", Type: "JSON", Position: 2}}
	eng := testEngine(t, &discovery.TableSchema{
		Name: "big", Columns: cols,
		DDL: "CREATE TABLE db.big (`id` UInt32, `v` JSON, CONSTRAINT c CHECK id != 999) ENGINE = MergeTree ORDER BY id",
	})
	tbl, err := eng.Table(tenant.Default, "big")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	var keys strings.Builder
	for i := 0; keys.Len() < size; i++ {
		fmt.Fprintf(&keys, `"k%d":%d,`, i, i)
	}
	text := `{"a":"` + strings.Repeat("x", size) + `"}`
	checks := []Predicate{{Column: "id", Op: ">", Values: []string{"0"}}}
	line := strings.Repeat(`{"id":1,"v":{"a":1}}`+"\n", small)
	for name, tt := range map[string]struct {
		before, record, after string
		want                  string // the record's answer, "" when it is stored
	}{
		"a text, first":         {"", text, line, ""},
		"a text, between":       {line, text, line, ""},
		"a text, last":          {line, text, "", ""},
		"an array, between":     {line, `{"a":[` + strings.Repeat("1,", size/2) + `1]}`, line, ""},
		"many keys, between":    {line, "{" + keys.String() + `"last":1}`, line, "too large to be stored as sent"},
		"one over, in an array": {"[" + strings.ReplaceAll(line, "\n", ","), text, "," + strings.TrimSuffix(strings.ReplaceAll(line, "\n", ","), ",") + "]", ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			c, err := newCursor(FormatJSONEachRow, IngestOptions{}, []byte(tt.before+`{"id":2,"v":`+tt.record+"}\n"+tt.after))
			require.NoError(t, err)
			var rows []RowVerdict
			for at := strings.Count(tt.before, "id"); !c.done; {
				b, err := tbl.ingestNext(c, checks)
				require.NoError(t, err)
				require.Empty(t, b.Declined)
				require.Nil(t, b.Refused)
				if from := len(rows); from <= at && at < from+len(b.Rows) {
					assert.Len(t, b.Rows, 1, "the window with the large record")
				}
				rows = append(rows, b.Rows...)
			}
			require.Len(t, rows, strings.Count(tt.before+tt.after, "id")+1)
			for i, r := range rows {
				if i == strings.Count(tt.before, "id") && tt.want != "" {
					assert.Contains(t, r.Message, tt.want)
					continue
				}
				assert.True(t, r.Accepted && r.CheckReason == "", "record %d: %s %s", i+1, r.CheckReason, r.Message)
			}
		})
	}
}

// TestIngest_HashesInTheSameCall: a body has the same answer whether the hashes of its
// values come with the table's own answer or from a call of their own, which they need
// where a value can be another than the one in the body, and for a role's check.
func TestIngest_HashesInTheSameCall(t *testing.T) {
	t.Parallel()
	const name = "v `) (" // of the column with the values
	column := func(name, typ, kind, expr string) discovery.Column {
		return discovery.Column{Name: name, Type: typ, HasDefault: kind != "", DefaultKind: kind, DefaultExpression: expr}
	}
	of := func(typ string, more ...discovery.Column) discovery.TableSchema {
		return discovery.TableSchema{Columns: append([]discovery.Column{{Name: "id", Type: "UInt32"}, {Name: name, Type: typ}}, more...)}
	}
	defined := of("Dynamic", column("n", "String", "MATERIALIZED", "concat(toString(id), ')')"),
		column("e", "UInt8", "EPHEMERAL", "1"), column("x", "UInt64", "DEFAULT", "(id + e) * 2"))
	defined.DDL = "CREATE TABLE db.defined (`id` UInt32 COMMENT ')', `v \\`) (` Dynamic, `n` String MATERIALIZED concat(toString(id), ')'), " +
		"`e` UInt8 EPHEMERAL 1, `x` UInt64 DEFAULT (id + e) * 2, INDEX i (id) TYPE minmax, CONSTRAINT c CHECK (id < 1000)) " +
		"ENGINE = MergeTree PARTITION BY (id % 2) ORDER BY (id) COMMENT 'the last ('"
	withDefault := of("Dynamic")
	withDefault.Columns[1] = column(name, "Dynamic", "DEFAULT", "7")
	tables := []struct {
		name   string
		schema discovery.TableSchema
		shape  RoleShape
		checks []Predicate
		mixed  string // a value that is read as a body of its own, "" where its hash needs another call
	}{
		{name: "dynamic", schema: of("Dynamic"), mixed: "[1,'x']"},
		{name: "array", schema: of("Array(Dynamic)"), mixed: "[1,'x']"},
		{name: "map", schema: of("Map(String, Dynamic)"), mixed: "{'a':[1,'x']}"},
		{name: "tuple", schema: of("Tuple(Dynamic, UInt8)"), mixed: "([1,2.5],7)"},
		{name: "variant", schema: of("Variant(Array(Dynamic), Int64, String)"), mixed: "[1,'x']"},
		{name: "several", schema: of("Dynamic", column("b", "Array(Dynamic)", "", ""), column("j", "JSON", "", "")), mixed: "[1,'x']"},
		{name: "defined", schema: defined, mixed: "[1,'x']"},
		{name: "granted", schema: of("Dynamic", column("b", "Dynamic", "", "")), shape: RoleShape{Columns: []string{"id", name}}, mixed: "[1,'x']"},
		{name: "default", schema: withDefault},
		{name: "filled", schema: of("Dynamic"), shape: RoleShape{Defaults: map[string]string{name: "5"}}},
		{name: "checked", schema: of("Dynamic"), checks: []Predicate{{Column: "id", Op: "<", Values: []string{"20"}}}},
	}
	values := []string{
		"5", "true", "[1,'x']", "[1,2.5]", "[true,2]", "[[1],(2)]", "[(1,2),(3,4,5)]", `{"a":[1,2.5,"x"]}`, `[{"a":1},{"a":"x"}]`, "[1,'2026-01-02']", "",
		"{'a':1,'b':2.5}", "{'a':[1,2.5],'b':[true]}", "{'a':[1],'b':(2,3)}", "(1,2)", "([1,2.5],7)", "([1,(2,3)],7)", "[1,", "[1,2.5]]",
	}
	onEachLine(t, tables[0].schema.Columns, func(t *testing.T, eng *Engine, line string) {
		const joined, apart = tenant.ID("joined"), tenant.ID("apart")
		var schemas []*discovery.TableSchema
		for _, tt := range tables {
			schema := tt.schema
			schema.Name, schema.Columns = tt.name, slices.Clone(schema.Columns)
			for i := range schema.Columns {
				schema.Columns[i].Position = uint64(i + 1)
			}
			schemas = append(schemas, &schema)
		}
		eng.Bind(joined, line+".1.1", "UTC", schemas)
		eng.Bind(apart, line+".1.1", "UTC", schemas)
		for _, tt := range tables {
			compiledOf := func(who tenant.ID) *compiled {
				tbl, err := eng.Table(who, tt.name)
				require.NoError(t, err)
				defer tbl.Release()
				return tbl.c
			}
			compiledOf(apart).hashed.once.Do(func() {}) // as if it did not compile
			seen := map[string]int{}
			judge := func(format Format, values ...string) (refused bool) {
				body := map[Format]string{FormatCSVWithNames: "\"" + name + "\",id\n", FormatTSVWithNames: name + "\tid\n"}[format]
				for i, value := range values {
					if format == FormatTSVWithNames {
						body += fmt.Sprintf("%s\t%d\n", value, i)
					} else {
						body += fmt.Sprintf("\"%s\",%d\n", strings.ReplaceAll(value, `"`, `""`), i)
					}
				}
				var answers []Batch
				for _, who := range []tenant.ID{joined, apart} {
					b, err := eng.IngestRole(t.Context(), who, tt.name, tt.shape, format, IngestOptions{}, []byte(body), tt.checks...)
					require.NoError(t, err)
					answers = append(answers, b)
				}
				assert.Equal(t, answers[1], answers[0], "%s, format %v: %q", tt.name, format, body)
				for _, row := range answers[0].Rows {
					seen[fmt.Sprintf("accepted %t, declined %t", row.Accepted, row.Declined)]++
				}
				return answers[0].Refused != nil
			}
			formats := []Format{FormatCSVWithNames, FormatTSVWithNames}
			if tt.mixed != "" {
				for _, format := range formats {
					judge(format, slices.Repeat([]string{tt.mixed}, 3)...)
				}
				assert.NotNil(t, compiledOf(joined).hashed.c, tt.name)
			}
			if tt.name == "several" { // whose rows are all read back (settle), with their hashes
				assert.Nil(t, compiledOf(joined).alone.hashed.c, tt.name)
			}
			for _, format := range formats {
				taken := slices.DeleteFunc(slices.Clone(values), func(value string) bool { return judge(format, value) })
				judge(format, slices.Repeat(taken, 2)...)
				judge(format, append(taken, "[1,")...)
			}
			assert.Greater(t, seen["accepted true, declined false"], 5, tt.name)
			assert.Equal(t, tt.mixed == "", compiledOf(joined).hashed.c == nil, tt.name)
		}
	})
}

// TestIngest_BlankRecordsAnywhere is TestIngest_BlankRecords for cells in every order of three.
func TestIngest_BlankRecordsAnywhere(t *testing.T) {
	t.Parallel()
	for typ, v := range map[string]string{"String": "a", "Nullable(Int64)": "7", "Dynamic": "20.0"} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			readsBlankRecords(t, typ, v, `,,,v,,,"v",,v,v,,v,"v",,"v",v,,"v","v",v,v,v,"v",v,"v","v","v",,`, 2, 3, 4, 5)
		})
	}
}

// TestIngest_CarriageReturnsBesideGoodRecords: a good record is accepted beside many that
// start with a carriage return, in one window and in several.
func TestIngest_CarriageReturnsBesideGoodRecords(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		for _, body := range []string{
			strings.Repeat(strings.Repeat("v,7\n", 38)+"v,\"null\"\r\n\rx,7\n", 100),
			strings.Repeat("v,7\n", 2000) + strings.Repeat("v,\"null\"\r\n\rx,7\n", 1000),
		} {
			for _, records := range []int{4096, 3000, 1000} {
				b := judgedIn(t, eng, FormatCSV, body, records)
				require.Len(t, b.Rows, 4000)
				left := map[string]int{}
				for _, r := range b.Rows {
					if !r.Accepted || r.Declined {
						left[r.Message]++
					}
				}
				assert.Empty(t, left, "%d records at once", records)
			}
		}
	})
}
