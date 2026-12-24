package typelayer

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// listTable has one column per type, x among the names: the parameter of the
// lambda render writes over an integer list.
func listTable() (*discovery.TableSchema, []string, [][]byte) {
	cols := []discovery.Column{
		{Name: "x", Type: "UInt8"},
		{Name: "i64", Type: "Int64"},
		{Name: "u256", Type: "Nullable(UInt256)"},
		{Name: "lc", Type: "LowCardinality(UInt64)"},
		{Name: "s", Type: "String"},
		{Name: "ls", Type: "LowCardinality(Nullable(String))"},
		{Name: "fs", Type: "FixedString(3)"},
		{Name: "id", Type: "UUID"},
		{Name: "e", Type: "Enum8('a' = 1, 'b' = 2, '1' = 5)"},
		{Name: "d", Type: "Decimal(9, 2)"},
		{Name: "f", Type: "Float32"},
		{Name: "b", Type: "Bool"},
		{Name: "day", Type: "Date"},
		{Name: "ts", Type: "DateTime('Asia/Tokyo')"},
		{Name: "ms", Type: "Nullable(DateTime64(3))"},
		{Name: "ip", Type: "IPv6"},
		{Name: "arr", Type: "Array(UInt8)"},
	}
	names := make([]string, len(cols))
	for i := range cols {
		cols[i].Position = uint64(i + 1)
		names[i] = cols[i].Name
	}
	return &discovery.TableSchema{Name: "lists", Columns: cols}, names, [][]byte{
		[]byte(`[1,1,1,1,"1","1","1","61f0c404-5cb3-11e7-907b-a6006ad3dba0","1",1,1,true,"2026-06-21","2026-06-21 04:00:00","2026-06-21 04:00:00","::1",[1]]`),
		[]byte(`[255,-1,null,18446744073709551615,"a\\'b\t\n",null,"abc","00000000-0000-0000-0000-000000000000","a",1.5,0.1,false,"1970-01-01","2026-06-21 13:00:00",null,"::ffff:127.0.0.1",[]]`),
	}
}

// TestRender_ListAdmitsWhatAParameterPerValueDid holds a list bound as one
// array to the list written out as a parameter per value, on each kind of
// column, over values that wrap, that are no canonical spelling, that no
// column reads and that need escaping.
func TestRender_ListAdmitsWhatAParameterPerValueDid(t *testing.T) {
	logtest.Silence()
	schema, names, lines := listTable()
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "lists")
	require.NoError(t, err)
	defer tbl.Release()

	values := []string{
		"1", "-1", "0", "01", "+1", "1.0", " 1", "1 ", "1e0", "-0", "255", "256", "257", "18446744073709551615", "18446744073709551616", "18446744073709551617",
		"115792089237316195423570985008687907853269984665640564039457584007913129639937", "", "a", "abc", "a\\'b\t\n", "'1'", "1']", "['1']", "x", "NULL", `\N`, "a\x00", "é",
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

// TestVisible_LongLists: a list far past the 256 KiB of text the artifact
// compiles still answers, and one it cannot read withholds the row and says
// why in a line that does not repeat the list.
func TestVisible_LongLists(t *testing.T) {
	logs := logtest.Capture(t, slog.LevelError)
	schema, names, lines := listTable()
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "lists")
	require.NoError(t, err)
	defer tbl.Release()
	row, err := tbl.ParseRow(names, lines[0])
	require.NoError(t, err)
	defer row.Close()

	list := make([]string, 50_000)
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
	for line := range strings.Lines(logs.String()) {
		assert.Less(t, len(line), 4096)
	}
	assert.Contains(t, logs.String(), "Cannot parse")
	assert.Contains(t, logs.String(), "Max query size exceeded")
}
