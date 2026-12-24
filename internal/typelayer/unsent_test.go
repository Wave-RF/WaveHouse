package typelayer

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// askUnsent asks about the column name, of any stored value.
func askUnsent(name, typ string) *UnsentColumn {
	return &UnsentColumn{Name: name, Type: typ, Read: func(columns []string, line []byte) (string, bool) {
		var cells []json.RawMessage
		if err := json.Unmarshal(line, &cells); err != nil {
			return err.Error(), true
		}
		return string(cells[slices.Index(columns, name)]), true
	}}
}

func unsentRows(b Batch) []bool {
	out := make([]bool, len(b.Rows))
	for i, r := range b.Rows {
		out[i] = r.Unsent
	}
	return out
}

// TestIngest_UnsentColumn: which records left the column out, in every format,
// whatever sits around them: only those with no value for it, never one that
// sent the zero itself or an empty JSON string.
func TestIngest_UnsentColumn(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1},
		{Name: "s", Type: "String", Position: 2},
		{Name: "at", Type: "UUID", Position: 3, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateUUIDv4()"},
	}})
	const at = "6f1c1f0e-0000-4000-8000-000000000001"
	tests := []struct {
		name   string
		format Format
		body   string
		want   []bool
	}{
		{"JSON lines", FormatJSONEachRow, `{"id":7,"s":"a"}` + "\n" + `{"s":"b"}` + "\n" + `{"id":0,"s":"c"}` + "\n" + ` {"id":null,"s":"}\n{"} ` + "\n" + `{"id":"","s":"e"}`, []bool{false, true, false, true, false}},
		{"JSON array", FormatJSONEachRow, `[ {"id":0,"s":"a"} , {"s":"],["},{"id":null}, {"id":"0"} ]`, []bool{false, true, true, false}},
		{"one object", FormatJSONEachRow, `{"s":"b"}`, []bool{true}},
		{"CSV", FormatCSV, "0,a," + at + "\r\n,\"b\n,\"," + at + "\r\n\\N,c," + at + "\r\n5,d," + at, []bool{false, true, true, false}},
		{"CSV with a header found", FormatCSV, "s,id\na,0\nb,\n", []bool{false, true}},
		{"CSVWithNames", FormatCSVWithNames, "s,id\na,0\nb,\n", []bool{false, true}},
		{"CSVWithNames without the column", FormatCSVWithNames, "s\na\nb\n", []bool{true, true}},
		{"CSV in quotes", FormatCSV, "\"\",a," + at + "\n\"0\",b," + at + "\n,c," + at, []bool{false, false, true}},
		{"TSV", FormatTSV, "0\ta\t" + at + "\n\\N\tb\\\nb\t" + at + "\n", []bool{false, true}},
		{"TSVWithNames", FormatTSVWithNames, "s\tid\na\t0\nb\t\\N\n", []bool{false, true}},
	}
	for _, tt := range tests {
		for _, records := range []int{0, 2} { // the default window, and the smallest
			t.Run(fmt.Sprintf("%s/window=%d", tt.name, records), func(t *testing.T) {
				t.Parallel()
				opts := IngestOptions{Unsent: askUnsent("id", "UInt64")}
				if records > 0 {
					opts.Window = Limits{Records: records, Bytes: 1 << 20}
				}
				b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, tt.format, opts, []byte(tt.body))
				require.NoError(t, err)
				require.Nil(t, b.Refused)
				require.Empty(t, b.Declined)
				assert.Equal(t, tt.want, unsentRows(b))
				if slices.Contains(tt.want, true) {
					assert.Contains(t, string(b.Rows[slices.Index(tt.want, true)].Line), "[0, ", "the row keeps what ClickHouse stores")
				}
			})
		}
	}
}

// TestIngest_UnsentColumnKeepsTheRole: the second read is the role's own INSERT,
// so a column it may not write, or that its check fills, changes nothing.
func TestIngest_UnsentColumnKeepsTheRole(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1}, {Name: "org", Type: "String", Position: 2}, {Name: "secret", Type: "String", Position: 3},
	}})
	shape := RoleShape{Columns: []string{"id", "org"}, Defaults: map[string]string{"org": "acme"}}
	b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", shape, FormatJSONEachRow,
		IngestOptions{Unsent: askUnsent("id", "UInt64")}, []byte(`{"id":0}`+"\n"+`{"org":"acme"}`))
	require.NoError(t, err)
	assert.Equal(t, []bool{false, true}, unsentRows(b))
}

// TestIngest_UnsentColumnWithAString: an empty string is a value, but for an
// empty CSV field, which ClickHouse reads as none.
func TestIngest_UnsentColumnWithAString(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "String", Position: 1}, {Name: "s", Type: "String", Position: 2},
	}})
	for _, tt := range []struct {
		format Format
		body   string
		want   []bool
	}{
		{FormatJSONEachRow, `{"id":"","s":"a"}` + "\n" + `{"s":"b"}` + "\n" + `{"id":null}`, []bool{false, true, true}},
		{FormatCSV, "\"\",a\n,b\n\\N,c\n", []bool{false, true, true}},
		{FormatTSV, "\ta\n\\N\tb\n", []bool{false, true}},
	} {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, tt.format, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(tt.body))
		require.NoError(t, err)
		require.Nil(t, b.Refused)
		require.Empty(t, b.Declined)
		assert.Equal(t, tt.want, unsentRows(b), "format %d", tt.format)
	}
}

// TestIngest_UnsentColumnWithADefault: the stored value is the DEFAULT's,
// constant or computed, and the row keeps it.
func TestIngest_UnsentColumnWithADefault(t *testing.T) {
	t.Parallel()
	for typ, expr := range map[string]string{"UInt64": "7", "Nullable(UInt64)": "7", "UUID": "generateUUIDv4()", "String": "'unset'", "UInt32": "rand()"} {
		eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
			{Name: "id", Type: typ, Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: expr},
			{Name: "s", Type: "String", Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(id)"},
		}})
		sent := map[string]string{"UUID": `"6f1c1f0e-0000-4000-8000-000000000001"`, "String": `"unset"`}[typ]
		if sent == "" {
			sent = "7"
		}
		b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", typ)},
			[]byte(`{"id":`+sent+`}`+"\n"+`{"s":"x"}`+"\n"+`{}`))
		require.NoError(t, err)
		require.Empty(t, b.Declined)
		assert.Equal(t, []bool{false, true, true}, unsentRows(b), "%s DEFAULT %s", typ, expr)
		if expr == "7" {
			assert.Equal(t, `[7, "7"]`, string(b.Rows[2].Line))
		}
	}
}

// TestIngest_UnsentColumnTheTableRefuses: where a CHECK, or an expression over
// the column, refuses every value but a proper id, the second read does without
// them. The constraint stays in force, and so does the role's column list.
func TestIngest_UnsentColumnTheTableRefuses(t *testing.T) {
	t.Parallel()
	const id = "6f1c1f0e-0000-4000-8000-000000000001"
	generated := discovery.Column{Name: "id", Type: "String", Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"}
	page := discovery.Column{Name: "page", Type: "String", Position: 3}
	tests := []struct {
		name string
		ts   discovery.TableSchema
	}{
		{"CHECK", discovery.TableSchema{
			DDL:     "CREATE TABLE db.ids (`id` String DEFAULT toString(generateUUIDv4()), `raw` String EPHEMERAL, `page` String DEFAULT lower(raw), CONSTRAINT c CHECK length(id) = 36) ENGINE = MergeTree ORDER BY id",
			Columns: []discovery.Column{generated, {Name: "raw", Type: "String", Position: 2, HasDefault: true, DefaultKind: "EPHEMERAL"}, {Name: "page", Type: "String", Position: 3, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "lower(raw)"}},
		}},
		{"MATERIALIZED", discovery.TableSchema{
			Columns: []discovery.Column{generated, {Name: "u", Type: "UUID", Position: 2, HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "toUUID(id)"}, page},
		}},
	}
	bodies := []struct {
		format Format
		body   string
	}{
		{FormatJSONEachRow, `{"id":"` + id + `","page":"a"}` + "\n" + `{"page":"b"}` + "\n" + `{"id":null,"page":"c"}`},
		{FormatCSV, id + ",a\n,b\n\\N,c\n"},
		{FormatCSVWithNames, "page,id\na," + id + "\nb,\nc,\\N\n"},
		{FormatTSV, id + "\ta\n\\N\tb\n\\N\tc\n"},
		{FormatTSVWithNames, "page\tid\na\t" + id + "\nb\t\\N\nc\t\\N\n"},
	}
	for _, tt := range tests {
		tt.ts.Name = "ids"
		eng := testEngine(t, &tt.ts)
		for role, shape := range map[string]RoleShape{"any": {}, "restricted": {Columns: []string{"id", "page", "u"}, Defaults: map[string]string{"page": "x"}}} {
			for _, b := range bodies {
				t.Run(fmt.Sprintf("%s/%s/format=%d", tt.name, role, b.format), func(t *testing.T) {
					t.Parallel()
					opts := IngestOptions{Unsent: askUnsent("id", "String")}
					got, err := eng.IngestRole(t.Context(), tenant.Default, "ids", shape, b.format, opts, []byte(b.body))
					require.NoError(t, err)
					require.Nil(t, got.Refused)
					require.Empty(t, got.Declined)
					assert.Equal(t, []bool{false, true, true}, unsentRows(got))
				})
			}
		}
		refused, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(`{"id":"short","page":"a"}`))
		require.NoError(t, err)
		require.NotNil(t, refused.Refused, "%s is in force", tt.name)
	}
}

// TestIngest_UnsentColumnAsksTheTable: where the columns alone have no answer,
// the table itself is asked.
func TestIngest_UnsentColumnAsksTheTable(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1}, {Name: "s", Type: "String", Position: 2},
	}})
	tbl, err := eng.Table(tenant.Default, "ids")
	require.NoError(t, err)
	tbl.c.alone.compile = func() (*compiled, string) { return nil, "no" }
	tbl.Release()
	b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", "UInt64")}, []byte(`{"id":0}`+"\n"+`{"s":"a"}`))
	require.NoError(t, err)
	require.Empty(t, b.Declined)
	assert.Equal(t, []bool{false, true}, unsentRows(b))
}

// TestIngest_UnsentColumnWithNoAnswer: a body whose second read says nothing is
// declined, by a cause that names it, and never answered with a guess.
func TestIngest_UnsentColumnWithNoAnswer(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1}, {Name: "s", Type: "String", Position: 2},
	}})
	// Asked as a String, the column gets a value it cannot read.
	b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(`{"s":"a"}`))
	require.NoError(t, err)
	assert.Empty(t, b.Rows)
	assert.Contains(t, b.Declined, `chtypes could not say which records sent "id": `)
}

// TestCanAskUnsent holds each type's value to its use: ClickHouse reads it in
// every format, so a record that left the column out is told from one that
// sent what the column would store by itself.
func TestCanAskUnsent(t *testing.T) {
	t.Parallel()
	const nilUUID = "00000000-0000-0000-0000-000000000000"
	// json, csv and tsv send the type's zero; the CSV of a tuple is a field per
	// element.
	types := []struct{ typ, json, csv, tsv string }{
		{typ: "UInt8", json: "0"},
		{typ: "UInt256", json: "0"},
		{typ: "Int64", json: "0"},
		{typ: "Float64", json: "0"},
		{typ: "BFloat16", json: "0"},
		{typ: "Decimal(9, 0)", json: "0"},
		{typ: "Decimal(4, 4)", json: "0"},
		{typ: "Decimal(76, 40)", json: "0"},
		{typ: "Bool", json: "false"},
		{typ: "UUID", json: `"` + nilUUID + `"`, tsv: nilUUID},
		{typ: "IPv4", json: `"0.0.0.0"`, tsv: "0.0.0.0"},
		{typ: "IPv6", json: `"::"`, tsv: "::"},
		{typ: "Date", json: `"1970-01-01"`, tsv: "1970-01-01"},
		{typ: "Date32", json: `"1970-01-01"`, tsv: "1970-01-01"},
		{typ: "DateTime", json: `"1970-01-01 00:00:00"`, tsv: "1970-01-01 00:00:00"},
		{typ: "DateTime64(3, 'Asia/Tokyo')", json: `"1970-01-01T00:00:00Z"`, tsv: "1970-01-01T00:00:00Z"},
		{typ: "Time", json: `"00:00:00"`, tsv: "00:00:00"},
		{typ: "Time64(3)", json: `"00:00:00"`, tsv: "00:00:00"},
		{typ: "String", json: `""`, tsv: `-`},
		{typ: "FixedString(4)", json: `"\u0000"`, csv: "\"\x00\"", tsv: `\0`},
		{typ: "LowCardinality(UInt64)", json: "0"},
		{typ: "LowCardinality(String)", json: `""`, tsv: `-`},
		{typ: "SimpleAggregateFunction(max, UInt64)", json: "0"},
		{typ: `Enum8('it\'s, (one)' = 0, 'b\\' = 1)`, json: `"it's, (one)"`, tsv: "it's, (one)"},
		{typ: "Enum16('a' = 0, 'b' = 300)", json: `"a"`, tsv: "a"},
		{typ: "Array(UInt8)", json: "[]", csv: `"[]"`},
		{typ: "Array(Array(Nullable(String)))", json: "[]", csv: `"[]"`},
		{typ: `Array(Enum8('it\'s' = 0, 'b\\' = 1))`, json: "[]", csv: `"[]"`},
		{typ: "Array(Tuple(a Date, b Bool, c Decimal(4, 4)))", json: "[]", csv: `"[]"`},
		{typ: "Map(String, UInt8)", json: "{}", csv: `"{}"`},
		{typ: "Map(UInt64, Array(UUID))", json: "{}", csv: `"{}"`},
		{typ: "Tuple(UInt8, String)", json: `[0,""]`, csv: `0,""`, tsv: `(0,'')`},
		{typ: "Tuple(a UInt8, `b, (c` Tuple(IPv4, Bool))", json: `{"a":0,"b, (c":["0.0.0.0",false]}`, csv: `0,0.0.0.0,false`, tsv: `(0,('0.0.0.0',false))`},
		{typ: "Point", json: "[0,0]", csv: `0,0`, tsv: "(0,0)"},
		{typ: "MultiPolygon", json: "[]", csv: `"[]"`},
		{typ: "IntervalDay", json: "0"},
		{typ: "JSON", json: "{}", csv: `"{}"`},
		{typ: "JSON(a UInt32, max_dynamic_paths=8)", json: `{}`, csv: `"{}"`},
		{typ: "Dynamic", json: `""`, tsv: `-`},
		{typ: "Dynamic(max_types=4)", json: `0`},
		{typ: "Variant(String, UInt64)", json: `0`},
		{typ: "Variant(Array(UInt8), Date)", json: `[]`, csv: `"[]"`},
		{typ: "Array(Dynamic)", json: `[]`, csv: `"[]"`},
		{typ: "Map(String, Variant(UInt8, String))", json: `{}`, csv: `"{}"`},
	}
	for i, c := range types {
		t.Run(c.typ, func(t *testing.T) {
			t.Parallel()
			require.True(t, CanAskUnsent(c.typ))
			eng := testEngine(t, &discovery.TableSchema{Name: "one", Columns: []discovery.Column{{Name: "id", Type: c.typ, Position: 1}, {Name: "s", Type: "String", Position: 2}}})
			csv, tsv := cmp.Or(c.csv, c.json), cmp.Or(c.tsv, c.json)
			if tsv == "-" {
				tsv = "" // an empty TSV field is an empty string
			}
			for _, b := range []struct {
				format Format
				body   string
			}{
				{FormatJSONEachRow, `{"id":` + c.json + `,"s":"a"}` + "\n" + `{"s":"b"}` + "\n" + `{"id":null,"s":"c"}`},
				{FormatCSV, csv + ",a\n"},
				{FormatCSVWithNames, "s\na\n"},
				{FormatTSV, tsv + "\ta\n\\N\tb\n"},
			} {
				want := map[Format][]bool{FormatJSONEachRow: {false, true, true}, FormatCSV: {false}, FormatCSVWithNames: {true}, FormatTSV: {false, true}}[b.format]
				got, err := eng.IngestRole(t.Context(), tenant.Default, "one", RoleShape{}, b.format, IngestOptions{Unsent: askUnsent("id", c.typ)}, []byte(b.body))
				require.NoError(t, err)
				require.Nil(t, got.Refused, "%d format %d: %+v", i, b.format, got.Refused)
				require.Empty(t, got.Declined, "format %d", b.format)
				assert.Equal(t, want, unsentRows(got), "format %d", b.format)
			}
		})
	}
	for _, typ := range []string{"AggregateFunction(sum, UInt8)", "Array(AggregateFunction(sum, UInt8))"} {
		assert.False(t, CanAskUnsent(typ), typ)
	}
}
