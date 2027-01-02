package typelayer

import (
	"bytes"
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
