package typelayer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// misread are values that ClickHouse's reader takes for something else, or
// not at all, in the text its own writer gives them, on one line or on all.
var misread = []struct {
	typ    string
	values []string
}{
	{"JSON(a Dynamic)", []string{`{"a.b":1.0}`, `{"a":{"c":2.0}}`}},
	{"JSON(a Tuple(b Float64, c String))", []string{`{"a.b":1.0}`, `{"a.b":1.0,"a":{"c":2.0}}`}},
	{"JSON(a Map(String, Float64))", []string{`{"a.b":1.0}`, `{"a.b":1.0,"a":{"c":2.0}}`}},
	{"JSON(a JSON)", []string{`{"a.b":1.0}`, `{"a.b":1.0,"a":{"c":2.0}}`}},
	{"JSON(`a.b` Float64)", []string{`{"a":1e20}`, `{"a":-0.0}`}},
	{"Variant(Date, DateTime64(3), String)", []string{`20.0`, `0.1`, `1609459200.5`, `9223372036854775808`}},
	{"Variant(DateTime, String)", []string{`20.0`, `0.1`}},
	{"Variant(IPv4, String, UUID)", []string{`123456789012345678901234567890.0`}},
	{"Variant(UUID, String)", []string{`123456789012345678901234567890.0`}},
	{"Variant(Bool, Date, Float64, Int64, String)", []string{`-0`, `""`, `"true"`}},
	{"Variant(Bool, Float64)", []string{`-0`, `""`, `"true"`}},
	{"Variant(Bool, UInt8)", []string{`""`, `"true"`}},
	{"Variant(Array(Bool), Array(Float64))", []string{`[true,1.0]`}},
	{"Variant(Float64, UInt64)", []string{`20.0`, `20`, `9223372036854775808`}},
	{"Variant(Decimal(18, 2), Float64)", []string{`20.001`, `20.0`}},
	{"Variant(Int64, UInt64)", []string{`9223372036854775808`, `-0`}},
	{"Array(Variant(Float64, UInt64))", []string{`[20.0,20,1e3]`}},
	{"Tuple(a Variant(Float64, UInt64), b JSON)", []string{`{"a":20.0,"b":{"p":[true,1.0]}}`}},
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

// TestIngest_RowThatDoesNotReadBack: where there is no text of the client's to
// send, for a CSV field that is no JSON value or a DEFAULT, a value that ClickHouse
// would store as another, or could not read at all, is declined with its column's
// name.
func TestIngest_RowThatDoesNotReadBack(t *testing.T) {
	t.Parallel()
	const other, unread = "would be stored as another one", "ClickHouse did not read back"
	tests := []struct{ typ, value, want string }{
		{"Variant(Float64, String)", `true`, other},
		{"Variant(Float64, String)", `x`, ""},
		{"Variant(Decimal(18, 2), Float64)", `20.001`, other},
		{"JSON(a Map(String, Float64))", `{"a.b":1.0}`, ""},
		{"JSON(a Dynamic)", `{"a":{"c":2.0}}`, ""},
		{"Array(JSON(a Map(String, Float64)))", `['{"a.b":1.0}']`, unread},
		{"JSON(a Dynamic)", `{"a.b":1.0}`, ""},
		{"Array(Dynamic)", `[1.0]`, ""},
	}
	columns := []discovery.Column{{Name: "id", Type: "UInt32"}}
	for i, tt := range tests {
		columns = append(columns, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: tt.typ})
	}
	columns = append(columns, discovery.Column{Name: "dflt", Type: "Variant(Float64, String)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "if(id = 7, 'true', 'x')"},
		discovery.Column{Name: "doc", Type: "JSON(a Map(String, Float64))", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: `if(id = 8, '{"a.b":1.0}', '{}')`})
	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		for i, tt := range tests {
			// Between two that read back: one record does not decide for another.
			body := fmt.Sprintf("id,c%d\n1,\n2,%s\n3,\n", i, `"`+strings.ReplaceAll(tt.value, `"`, `""`)+`"`)
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSVWithNames, IngestOptions{}, []byte(body))
			require.NoError(t, err)
			require.Nil(t, b.Refused, "%s: %s", tt.typ, tt.value)
			require.Len(t, b.Rows, 3, b.Declined)
			for n, r := range b.Rows {
				bad := n == 1 && tt.want != ""
				assert.Equal(t, !bad, r.Line != nil, "%s: %s: record %d", tt.typ, tt.value, n+1)
				assert.Equal(t, bad, r.Declined, "%s: %s: record %d", tt.typ, tt.value, n+1)
				if bad {
					assert.Equal(t, fmt.Sprintf("column %q holds a value ", columns[i+1].Name), strings.SplitAfter(r.Message, "holds a value ")[0])
					assert.Contains(t, r.Message, tt.want)
				}
			}
		}
		b := ingestSource(t, eng, RoleShape{}, `{"id":1}`+"\n"+`{"id":7}`+"\n"+`{"id":7,"dflt":"true"}`+"\n"+`{"id":8}`+"\n"+`{"id":8,"doc":{"a.b":1.0}}`)
		require.Len(t, b.Rows, 5)
		assert.NotNil(t, b.Rows[0].Line)
		assert.True(t, b.Rows[1].Declined)
		assert.Contains(t, b.Rows[1].Message, `column "dflt" holds a value that `+other)
		assert.NotNil(t, b.Rows[2].Line, "sent, so in the client's own text")
		assert.Contains(t, b.Rows[3].Message, `column "doc" holds a value whose text `+unread)
		assert.NotNil(t, b.Rows[4].Line)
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

// TestIngest_LongIntegerInADynamic: on 26.3 the rows beside an integer past 64
// bits decide how the INSERT stores it in a Dynamic, so a check that could see
// which is refused. Without one, or on a later line, the record is taken, unless it
// follows a float or true and an expression of the table could see its type.
func TestIngest_LongIntegerInADynamic(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "id", Type: "UInt32"},
		{Name: "d", Type: "Dynamic"},
		{Name: "kind", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "dynamicType(d)"},
	}, func(t *testing.T, eng *Engine, line string) {
		const record = `{"id":7,"d":18446744073709551616}`
		reason := func(checks ...Predicate) string {
			b := ingestSource(t, eng, RoleShape{}, record, checks...)
			require.Len(t, b.Rows, 1, "%v %v", b.Refused, b.Declined)
			assert.Equal(t, b.Rows[0].CheckReason == "", b.Rows[0].Line != nil)
			return b.Rows[0].CheckReason
		}
		assert.Empty(t, reason())
		assert.Empty(t, reason(Predicate{Column: "id", Op: "=", Values: []string{"7"}}))
		want := ""
		if line == "26.3" {
			want = ReasonDecline
		}
		assert.Equal(t, want, reason(Predicate{Column: "kind", Op: "=", Values: []string{"String"}}))
		for _, before := range []string{"1.5", "true"} {
			b := ingestSource(t, eng, RoleShape{}, `{"id":1,"d":`+before+"}\n"+record)
			assert.Equal(t, line == "26.3", b.Declined != "", "after %s, with an expression that could see its type: %+v", before, b)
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

// TestIngest_NamedTupleFields: a record that leaves out fields of a tuple, or
// names others, is read under the INSERT's own settings, so a profile that sets
// them otherwise cannot refuse the row after its 200.
func TestIngest_NamedTupleFields(t *testing.T) {
	t.Parallel()
	pins := InsertSettings()
	assert.Equal(t, "1", pins["input_format_json_defaults_for_missing_elements_in_named_tuple"])
	assert.Equal(t, "1", pins["input_format_json_ignore_unknown_keys_in_named_tuple"])
	onEachLine(t, []discovery.Column{{Name: "t", Type: "Tuple(a Dynamic, b Int64)"}, {Name: "v", Type: "Variant(Tuple(a Float64, b Int64), UInt64)"}}, func(t *testing.T, eng *Engine, _ string) {
		for _, record := range []string{`{"t":{"a":2.0}}`, `{"t":{"b":2,"c":1}}`, `{"v":{"a":2.0}}`, `{"v":{"a":2.0,"b":1,"c":{"d":1.0}}}`, `{"t":{}}`} {
			b := ingestSource(t, eng, RoleShape{}, record)
			require.Nil(t, b.Refused, record)
			require.NotNil(t, b.Rows[0].Line, "%s: %s", record, b.Rows[0].Message)
			requireOneRow(t, eng, b.Columns, []byte(record), b.Rows[0])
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
			return tbl.readRows(c, rows, nil)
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

// TestReadLines: every line that is refused alone is found, and every other one is
// taken. A line without an answer is in neither, and hides no other. There are never
// many more calls than twice the lines, and few when few are refused.
func TestReadLines(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(2, 7)) //nolint:gosec // the same lines in every run
	run := func(lines [][]byte) (refused []int, taken map[int]bool, calls, size int) {
		taken = map[int]bool{}
		refused = readLines(lines, func(body []byte) (chtypes.BatchResult, error) {
			calls, size = calls+1, size+len(body)
			res := chtypes.BatchResult{Outcome: chtypes.Accepted}
			switch {
			case bytes.Contains(body, []byte("bad")):
				res.Outcome = chtypes.Rejected
			case bytes.Contains(body, []byte("undecided")):
				res.Outcome = chtypes.Unsupported
			}
			var at uint64
			for line := range bytes.Lines(body) {
				res.Rows = append(res.Rows, chtypes.RowResult{Outcome: chtypes.Accepted, InputSpan: &chtypes.Span{Off: at, Len: uint64(len(line))}})
				at += uint64(len(line))
			}
			return res, nil
		}, func(i int, _ chtypes.BatchResult, _ int) { taken[i] = true })
		return refused, taken, calls, size
	}
	for range 2000 {
		lines := make([][]byte, 1+random.IntN(60))
		bad := random.Float64()
		var want, unanswered []int
		for i := range lines {
			switch lines[i] = fmt.Appendf(nil, "%d ok", i); {
			case random.Float64() < bad:
				lines[i] = fmt.Appendf(nil, "%d bad", i)
				want = append(want, i)
			case random.IntN(20) == 0:
				lines[i] = fmt.Appendf(nil, "%d undecided", i)
				unanswered = append(unanswered, i)
			}
		}
		refused, taken, calls, _ := run(lines)
		require.Equal(t, want, refused, "%q", lines)
		require.Len(t, taken, len(lines)-len(want)-len(unanswered), "%q", lines)
		for _, i := range slices.Concat(want, unanswered) {
			require.False(t, taken[i], "%q", lines[i])
		}
		require.LessOrEqual(t, calls, 2*len(lines)+8, "%q", lines)
	}
	const many = 4096
	for _, tt := range []struct{ every, calls, reads int }{ // one refused of every so many, and what it takes at most
		{2*many + 2, 1, 1},
		{many, 26, 4},
		{512, 160, 6},
		{8, 3600, 8},
		{1, many + 12, 3},
	} {
		lines := make([][]byte, many)
		for i := range lines {
			if lines[i] = []byte("ok "); i%tt.every == tt.every/2 {
				lines[i] = []byte("bad")
			}
		}
		_, _, calls, size := run(lines)
		assert.LessOrEqual(t, calls, tt.calls, "calls, one of %d", tt.every)
		assert.LessOrEqual(t, size, tt.reads*4*many, "bytes read, one of %d", tt.every)
	}
	refused := readLines([][]byte{[]byte("a"), []byte("b")}, func([]byte) (chtypes.BatchResult, error) {
		return chtypes.BatchResult{Outcome: chtypes.Rejected}, errors.New("no answer")
	}, nil)
	assert.Empty(t, refused)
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
		for i, read := range tbl.readRows(c, rows, nil) {
			require.Equal(t, i%8 == 0, read.refused, i)
			require.Equal(t, i%8 != 0, read.Line != nil, i)
		}
		for range 2 * maxNaming {
			tbl.unreadColumn(c, []json.RawMessage{[]byte(`1.5`), []byte(`{"a":{"b":{"c":1}}}`)})
		}
		assert.Equal(t, maxNaming, c.naming)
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
