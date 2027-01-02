package typelayer

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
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

// TestIngest_UnsentColumnWithAnyDefault: a DEFAULT may store any value for an
// id left out, the ones the second read gives the column included, and a record
// that sent that value is still told from it.
func TestIngest_UnsentColumnWithAnyDefault(t *testing.T) {
	t.Parallel()
	for typ, expr := range map[string]string{
		"UInt64":         "n",
		"Decimal(9, 2)":  "toDecimal32(n - 112, 2) / 100",
		"Bool":           "n % 2 = 1",
		"String":         "concat('\\x01no value ', toString(n - 113), '\\x01')",
		"FixedString(2)": "char(n - 112)",
		"Date":           "toDate(n - 1)",
		"IPv4":           "toIPv4(concat('0.0.0.', toString(n)))",
		"UUID":           "toUUID(concat('00000000-0000-0000-0000-000000000', toString(n)))",
		"Enum8('zero' = 0, 'one' = 1, 'two' = 2)": "CAST(115 - n, 'Enum8(\\'zero\\' = 0, \\'one\\' = 1, \\'two\\' = 2)')",
		"LowCardinality(Nullable(String))":        "concat('\\x01no value ', toString(n - 113), '\\x01')",
		"Array(UInt64)":                           "[n]",
		"Tuple(a UInt64, b Bool)":                 "tuple(n, n % 2 = 1)",
	} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
				{Name: "id", Type: typ, Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: expr},
				{Name: "n", Type: "UInt32", Position: 2},
			}})
			ask := askUnsent("id", typ)
			tbl, err := eng.Table(tenant.Default, "ids")
			require.NoError(t, err)
			values, err := tbl.unlikelyStored(ask)
			tbl.Release()
			require.NoError(t, err)
			require.NotEqual(t, values[0], values[1])

			left := `{"n":113}` + "\n" + `{"n":114}` + "\n"
			body := left + `{"n":113,"id":` + values[0] + `}` + "\n" + `{"n":114,"id":` + values[1] + `}` + "\n" + `{"n":113,"id":` + values[1] + `}` + "\n" + left
			for _, records := range []int{0, 2} {
				b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: ask, Window: Limits{Records: records, Bytes: 1 << 20}}, []byte(body))
				require.NoError(t, err)
				require.Nil(t, b.Refused, "%+v", b.Refused)
				require.Empty(t, b.Declined)
				stored := make([]string, len(b.Rows))
				for i, r := range b.Rows {
					stored[i], _ = ask.Read(b.Columns, r.Line)
				}
				assert.Equal(t, []string{values[0], values[1]}, stored[:2], "the DEFAULT stores the very values the second read gives")
				assert.Equal(t, []bool{true, true, false, false, false, true, true}, unsentRows(b))
			}
			csv, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatCSVWithNames, IngestOptions{Unsent: ask}, []byte("n\n113\n114\n115\n"))
			require.NoError(t, err)
			require.Empty(t, csv.Declined)
			assert.Equal(t, []bool{true, true, true}, unsentRows(csv))
		})
	}
}

// TestIngest_UnsentTimeInTheUsersZone: a DEFAULT may store the very value the second read
// gives a record without the column, whichever zone the user reads that value in.
func TestIngest_UnsentTimeInTheUsersZone(t *testing.T) {
	t.Parallel()
	const typ = "DateTime"
	first, _ := unlikely(typ, asQuoted, 0)
	for _, zones := range [][2]string{{"UTC", "UTC"}, {"UTC", "Asia/Tokyo"}, {"Asia/Tokyo", "UTC"}} {
		eng := testEngine(t)
		eng.Bind("acme", testServerVersion, zones[0], []*discovery.TableSchema{{Name: "ids", Timezone: zones[1], Columns: []discovery.Column{
			{Name: "id", Type: typ, Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: first},
			{Name: "n", Type: "UInt32", Position: 2},
		}}})
		body := `{"n":1}` + "\n" + `{"n":2,"id":"2026-06-21 04:00:00"}` + "\n" + `{"n":3}` + "\n"
		b, err := eng.IngestRole(t.Context(), "acme", "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", typ)}, []byte(body))
		require.NoError(t, err)
		require.Nil(t, b.Refused, "%+v", b.Refused)
		assert.Equal(t, []bool{true, false, true}, unsentRows(b), "%v", zones)
	}
}

// TestIngest_UnsentColumnLineEndings: whatever ends a line, the second read has
// the first one's records: "\n\r", a blank record after it, and "\r\n" in a TSV
// body, which may have it after any line but its first.
func TestIngest_UnsentColumnLineEndings(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "length(page)"},
		{Name: "page", Type: "String", Position: 2},
	}})
	for _, tc := range []struct {
		format Format
		body   string
		want   []bool
	}{
		{FormatCSVWithNames, "page\r\na\r\n\r\nb\r\n", []bool{true, true, true}},
		{FormatCSVWithNames, "page\r\na\r\n\r\n", []bool{true, true}},
		{FormatCSVWithNames, "page\na\n\nb", []bool{true, true, true}},
		{FormatCSVWithNames, "id,page\n\r5,a\n\r,b\n\r1,c\n\r", []bool{false, true, false}},
		{FormatCSVWithNames, "id,page\r\n5,a\r\n,b\r\n1,c", []bool{false, true, false}},
		{FormatTSV, "5\ta\n113\tb\r\n\\N\tc\r\n113\td\r", []bool{false, false, true, false}},
		{FormatTSV, "5\tx\r", []bool{false}},
		{FormatTSV, "\ufeff5\ta\n113\tb\r\n", []bool{false, false}},
		{FormatTSV, "id\tpage\n\\N\ta\n6\tb\r\n", []bool{true, false}},
		{FormatTSVWithNames, "id\tpage\n5\ta\r\n\\N\tb\r\n", []bool{false, true}},
	} {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, tc.format, IngestOptions{Unsent: askUnsent("id", "UInt64")}, []byte(tc.body))
		require.NoError(t, err)
		require.Empty(t, b.Declined, "%q", tc.body)
		assert.Equal(t, tc.want, unsentRows(b), "%q", tc.body)
	}
}

// TestIngest_UnsentColumnUnderADetectedHeader: a record of type names is one in
// the second read too, not the detected header's second row.
func TestIngest_UnsentColumnUnderADetectedHeader(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "String", Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"},
		{Name: "kind", Type: "String", Position: 2},
	}})
	check := Predicate{Column: "kind", Op: "!=", Values: []string{"secret"}}
	for format, body := range map[Format]string{
		FormatCSV: "id,kind\na,secret\nDate,String\n,x\n",
		FormatTSV: "id\tkind\na\tsecret\nDate\tString\n\\N\tx\n",
	} {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, format, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(body), check)
		require.NoError(t, err)
		require.Empty(t, b.Declined, "%q", body)
		require.Equal(t, []bool{false, false, true}, unsentRows(b), "%q: %+v", body, b.Rows)
		assert.Equal(t, ReasonFilter, b.Rows[0].CheckReason, "%q", body)
	}
}

// TestIngest_UnsentColumnOfOneValue: a column that can hold one value only
// tells no records apart, so none of them counts as sending an id.
func TestIngest_UnsentColumnOfOneValue(t *testing.T) {
	t.Parallel()
	for typ, value := range map[string]string{"Enum8('only' = 0)": `"only"`, "JSON(SKIP REGEXP '.*')": `{"a":1}`} {
		eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{{Name: "id", Type: typ, Position: 1}, {Name: "s", Type: "String", Position: 2}}})
		b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", typ)}, []byte(`{"id":`+value+`}`+"\n"+`{"s":"a"}`))
		require.NoError(t, err)
		require.Empty(t, b.Declined, typ)
		assert.Equal(t, []bool{true, true}, unsentRows(b), typ)
	}
}

// TestIngest_UnsentColumnOfAnUncuttableBody: the body read in one call is asked
// about like any window.
func TestIngest_UnsentColumnOfAnUncuttableBody(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "ids", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1}, {Name: "s", Type: "String", Position: 2},
	}})
	tbl, err := eng.Table(tenant.Default, "ids")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	c, err := newCursor(FormatCSVWithNames, IngestOptions{Unsent: askUnsent("id", "UInt64")}, []byte("s,id\na,0\nb,\nc,113\n"))
	require.NoError(t, err)
	c.whole = true
	b, err := tbl.ingestNext(c, nil)
	require.NoError(t, err)
	assert.True(t, c.done)
	require.Empty(t, b.Declined)
	assert.Equal(t, []bool{false, true, false}, unsentRows(b))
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
	compile := tbl.c.alone.compile
	tbl.c.alone.compile = func(cols []colDecl) (*compiled, string) {
		if len(cols) > 1 {
			return nil, "no"
		}
		return compile(cols)
	}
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
		{typ: `Enum8('a' = 0, 'b\tc\n\r\b\f\0' = 1)`, json: `"a"`, tsv: "a"},
		{typ: `Enum8('b\tc\n\r\b\f\0' = 0, 'a' = 1)`, json: `"b\tc\n\r\b\f\u0000"`, csv: "\"b\tc\n\r\b\f\x00\"", tsv: `b\tc\n\r\b\f\0`},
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
	schemas := make([]*discovery.TableSchema, len(types))
	for i, c := range types {
		schemas[i] = &discovery.TableSchema{Name: strconv.Itoa(i), Columns: []discovery.Column{{Name: "id", Type: c.typ, Position: 1}, {Name: "s", Type: "String", Position: 2}}}
	}
	eng := testEngine(t, schemas...)
	for i, c := range types {
		t.Run(c.typ, func(t *testing.T) {
			t.Parallel()
			require.True(t, CanAskUnsent(c.typ))
			for n := range 2 {
				_, ok := unlikely(c.typ, asJSON, n)
				require.True(t, ok)
			}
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
				got, err := eng.IngestRole(t.Context(), tenant.Default, strconv.Itoa(i), RoleShape{}, b.format, IngestOptions{Unsent: askUnsent("id", c.typ)}, []byte(b.body))
				require.NoError(t, err)
				require.Nil(t, got.Refused, "%d format %d: %+v", i, b.format, got.Refused)
				require.Empty(t, got.Declined, "format %d", b.format)
				assert.Equal(t, want, unsentRows(got), "format %d", b.format)
			}
		})
	}
	for _, typ := range []string{"AggregateFunction(sum, UInt8)", "Array(AggregateFunction(sum, UInt8))", `Enum8('a\q' = 0)`, `Enum8('a`} {
		assert.False(t, CanAskUnsent(typ), typ)
	}
}

// TestIngest_UnsentColumnBesideADefault: where a CHECK refuses the second
// read's value, the read keeps the DEFAULT another column needs, here for as
// many elements as its Nested group sends, and drops one that reads the id.
func TestIngest_UnsentColumnBesideADefault(t *testing.T) {
	t.Parallel()
	const id = "6f1c1f0e-0000-4000-8000-000000000001"
	ids := []discovery.Column{
		{Name: "id", Type: "String", Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"},
		{Name: "n.a", Type: "Array(String)", Position: 2},
		{Name: "n.b", Type: "Array(String)", Position: 3, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "arrayMap(x -> upper(x), `n.a`)"},
	}
	const ddl = "CREATE TABLE db.%s (`id` String DEFAULT toString(generateUUIDv4()), `n.a` Array(String), `n.b` Array(String) DEFAULT arrayMap(x -> upper(x), `n.a`), %sCONSTRAINT c CHECK length(id) = 36) ENGINE = MergeTree ORDER BY id"
	tables := []*discovery.TableSchema{
		{Name: "kept", DDL: fmt.Sprintf(ddl, "kept", ""), Columns: ids},
		{Name: "dropped", DDL: fmt.Sprintf(ddl, "dropped", "`u` UUID DEFAULT toUUID(id), "), Columns: append(slices.Clone(ids), discovery.Column{
			Name: "u", Type: "UUID", Position: 4, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toUUID(id)",
		})},
	}
	eng := testEngine(t, tables...)
	for _, table := range tables {
		for role, shape := range map[string]RoleShape{"any": {}, "restricted": {Columns: []string{"id", "n.a"}}} {
			for format, body := range map[Format]string{
				FormatJSONEachRow:  `{"id":"` + id + `","n.a":["x"]}` + "\n" + `{"n.a":["y","z"]}`,
				FormatCSVWithNames: "n.a,id\n['x']," + id + "\n\"['y','z']\",\n",
				FormatTSVWithNames: "n.a\tid\n['x']\t" + id + "\n['y','z']\t\\N\n",
			} {
				got, err := eng.IngestRole(t.Context(), tenant.Default, table.Name, shape, format, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(body))
				require.NoError(t, err)
				require.Nil(t, got.Refused, "%s, %s, format %d", table.Name, role, format)
				require.Empty(t, got.Declined, "%s, %s, format %d", table.Name, role, format)
				assert.Equal(t, []bool{false, true}, unsentRows(got), "%s, %s, format %d", table.Name, role, format)
			}
		}
	}
}

// TestIngest_UnsentColumnOutOfTime: what reads the column is looked for within a
// time limit. After it a body can go without an answer, never with a guess.
func TestIngest_UnsentColumnOutOfTime(t *testing.T) {
	t.Parallel()
	const id = "6f1c1f0e-0000-4000-8000-000000000001"
	eng := testEngine(t, &discovery.TableSchema{
		Name: "ids",
		DDL:  "CREATE TABLE db.ids (`id` String DEFAULT toString(generateUUIDv4()), `n.a` Array(String), `n.b` Array(String) DEFAULT `n.a`, `u` UUID DEFAULT toUUID(id), CONSTRAINT c CHECK length(id) = 36) ENGINE = MergeTree ORDER BY id",
		Columns: []discovery.Column{
			{Name: "id", Type: "String", Position: 1, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"},
			{Name: "n.a", Type: "Array(String)", Position: 2},
			{Name: "n.b", Type: "Array(String)", Position: 3, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "`n.a`"},
			{Name: "u", Type: "UUID", Position: 4, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toUUID(id)"},
		},
	})
	tbl, err := eng.Table(tenant.Default, "ids")
	require.NoError(t, err)
	tbl.c.alone.probing = 0
	tbl.Release()
	b, err := eng.IngestRole(t.Context(), tenant.Default, "ids", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: askUnsent("id", "String")}, []byte(`{"id":"`+id+`","n.a":["x"]}`+"\n"+`{"n.a":["y"]}`))
	require.NoError(t, err)
	assert.Empty(t, b.Rows)
	assert.Contains(t, b.Declined, `chtypes could not say which records sent "id": `)
}

// TestIngest_UnsentColumnBesideAnEphemeral: an EPHEMERAL column that only the
// id's DEFAULT reads takes no part once the id has another default, and one
// that reads a computed column adds no field to a positional line. One that
// nothing reads isn't computed, so its expression can't refuse a record: the
// CHECK leaves only the columns' types to say so.
func TestIngest_UnsentColumnBesideAnEphemeral(t *testing.T) {
	t.Parallel()
	eng := testEngine(
		t,
		&discovery.TableSchema{Name: "hashed", Columns: []discovery.Column{
			{Name: "a", Type: "String", Position: 1},
			{Name: "raw", Type: "String", Position: 2, HasDefault: true, DefaultKind: "EPHEMERAL", DefaultExpression: "concat(a, '!')"},
			{Name: "id", Type: "String", Position: 3, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "hex(MD5(raw))"},
		}},
		&discovery.TableSchema{Name: "computed", Columns: []discovery.Column{
			{Name: "raw", Type: "String", Position: 1, HasDefault: true, DefaultKind: "EPHEMERAL", DefaultExpression: "toString(m)"},
			{Name: "id", Type: "UInt64", Position: 2},
			{Name: "s", Type: "String", Position: 3},
			{Name: "m", Type: "UInt8", Position: 4, HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "1"},
		}},
		&discovery.TableSchema{
			Name: "unread",
			DDL:  "CREATE TABLE db.unread (`a` Nullable(String), `id` String DEFAULT toString(generateUUIDv4()), `raw` String EPHEMERAL concat(toString(a), '!'), CONSTRAINT c CHECK length(id) = 36) ENGINE = MergeTree ORDER BY id",
			Columns: []discovery.Column{
				{Name: "a", Type: "Nullable(String)", Position: 1},
				{Name: "id", Type: "String", Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"},
				{Name: "raw", Type: "String", Position: 3, HasDefault: true, DefaultKind: "EPHEMERAL", DefaultExpression: "concat(toString(a), '!')"},
			},
		},
	)
	for _, tt := range []struct {
		table, typ string
		format     Format
		body       string
		want       []bool
	}{
		{"hashed", "String", FormatJSONEachRow, `{"a":"x"}` + "\n" + `{"a":"y","raw":"z","id":""}`, []bool{true, false}},
		{"hashed", "String", FormatCSVWithNames, "a\nx\n", []bool{true}},
		{"unread", "String", FormatJSONEachRow, `{"a":null}` + "\n" + `{"id":"6f1c1f0e-0000-4000-8000-000000000001"}`, []bool{true, false}},
		// A line may end in one comma more than it has fields.
		{"computed", "UInt64", FormatCSV, ",0,\n0,,\n", []bool{true, false}},
	} {
		b, err := eng.IngestRole(t.Context(), tenant.Default, tt.table, RoleShape{}, tt.format, IngestOptions{Unsent: askUnsent("id", tt.typ)}, []byte(tt.body))
		require.NoError(t, err)
		require.Nil(t, b.Refused, tt.body)
		require.Empty(t, b.Declined, tt.body)
		assert.Equal(t, tt.want, unsentRows(b), tt.body)
	}
}

// TestWithoutReaders: an expression goes with what it reads, step by step, and
// a computed column goes whole. A name in a string, or an element's, is no read.
func TestWithoutReaders(t *testing.T) {
	t.Parallel()
	cols := []colDecl{
		{Name: "id", Type: "String", DefaultKind: "DEFAULT", DefaultExpression: "toString(generateUUIDv4())"},
		{Name: "u", Type: "UUID", DefaultKind: "DEFAULT", DefaultExpression: "toUUID(id)"},
		{Name: "v", Type: "String", DefaultKind: "EPHEMERAL", DefaultExpression: "toString(`u`)"},
		{Name: "w", Type: "String", DefaultKind: "ALIAS", DefaultExpression: "upper(v)"},
		{Name: "n.id", Type: "Array(String)"},
		{Name: "n.b", Type: "Array(String)", DefaultKind: "DEFAULT", DefaultExpression: "arrayMap(x -> concat('id', x), n.id)"},
		{Name: "raw", Type: "String", DefaultKind: "EPHEMERAL"},
		{Name: "one", Type: "UInt8", DefaultKind: "MATERIALIZED", DefaultExpression: "1"},
		{Name: "two", Type: "UInt8", DefaultKind: "EPHEMERAL", DefaultExpression: "one + 1"},
	}
	ts := &discovery.TableSchema{Name: "t"}
	for i, c := range cols {
		ts.Columns = append(ts.Columns, discovery.Column{
			Name: c.Name, Type: c.Type, Position: uint64(i + 1), HasDefault: c.DefaultKind != "", DefaultKind: c.DefaultKind, DefaultExpression: c.DefaultExpression,
		})
	}
	tbl, err := testEngine(t, ts).Table(tenant.Default, "t")
	require.NoError(t, err)
	defer tbl.Release()

	as := func(i int, kind string) colDecl {
		c := cols[i]
		c.DefaultKind = kind
		if kind == "" {
			c.DefaultExpression = ""
		}
		return c
	}
	assert.Equal(
		t,
		[]colDecl{cols[0], as(1, ""), as(2, ""), cols[4], cols[5], as(6, ""), cols[7], as(8, "DEFAULT")},
		withoutReaders(cols, "id", tbl.c.alone.reads),
	)
	assert.Equal(
		t,
		[]colDecl{as(0, ""), as(1, ""), as(2, ""), cols[4], as(5, ""), as(6, ""), as(8, "")},
		typesOnly(cols),
	)
}

// TestIngest_UnsentColumnOfAJSONType: an id that was sent is never taken for one left
// out, whatever the records beside it make of the types of its paths.
func TestIngest_UnsentColumnOfAJSONType(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "id", Type: "JSON", Position: 1}, {Name: "j", Type: "JSON", Position: 2},
	}})
	ask := &UnsentColumn{Name: "id", Type: "JSON", Read: func(columns []string, line []byte) (string, bool) {
		var cells []json.RawMessage
		if json.Unmarshal(line, &cells) != nil {
			return "", false
		}
		return string(cells[slices.Index(columns, "id")]), true
	}}
	body := `{"id":{"k":"2021-01-01"}}
{"id":{"k":"2021-01-01 00:00:00"}}
{"id":{"k":"2021-01-01"}}
{"id":{"a":[1,"x"]}}
{"id":{"a":["2021-01-01","2021-01-01 00:00:00"]}}
{"id":{"a":[9007199254740993,1.5]}}
{"j":{"n":1}}
{"j":{"a":[1,"x"]}}
`
	b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: ask}, []byte(body))
	require.NoError(t, err)
	require.Nil(t, b.Refused)
	require.Empty(t, b.Declined)
	require.Len(t, b.Rows, 8)
	for i, r := range b.Rows {
		assert.Equal(t, i >= 6, r.Unsent, "record %d: %s", i, r.Line)
	}
}

// TestIngest_UnsentIDOfARecordThatPassesAlone: a record that fails its check beside the
// others, and passes it as a body of its own, is asked for its id like any other: a
// missing one is not the column's zero or DEFAULT.
func TestIngest_UnsentIDOfARecordThatPassesAlone(t *testing.T) {
	t.Parallel()
	const at = `"j":{"p":[{"at":"2021-01-01T00:00:00Z"},{"at":"12:34:56"}]}` // a time of today, or a string
	for name, id := range map[string]discovery.Column{
		"zero":    {Name: "id", Type: "UInt64"},
		"default": {Name: "id", Type: "UInt64", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "5"},
	} {
		onEachLine(t, []discovery.Column{
			id,
			{Name: "j", Type: "JSON"},
			{Name: "kind", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: `if(position(toString(j), '"12:34:56"') > 0, 'string', 'time')`},
			{Name: "seen", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: `if(position(toString(j), '"12:34:56"') > 0, 'string', 'time')`},
		}, func(t *testing.T, eng *Engine, _ string) {
			tbl, err := eng.Table(tenant.Default, "src")
			require.NoError(t, err)
			defer tbl.Release()
			for want, settings := range map[string]map[string]string{"string": tbl.withInference(InsertSettings(), false), "time": tbl.withInference(InsertSettings(), true)} {
				res, err := exportFrom(tbl.c.schema, FormatJSONEachRow, []byte(`{`+at+"}\n"), settings, nil, nil)
				require.NoError(t, err, name)
				require.Contains(t, string(span(res, 0)), `"`+want+`"`, "%s: the record no longer shows what this test is about", name)
			}
			ask := &UnsentColumn{Name: "id", Type: "UInt64", Read: func(columns []string, line []byte) (string, bool) {
				var cells []json.RawMessage
				if json.Unmarshal(line, &cells) != nil {
					return "", false
				}
				return string(cells[slices.Index(columns, "id")]), true
			}}
			for _, records := range [][]string{
				{`{"id":7,` + at + `}`, `{` + at + `}`, `{"id":0,` + at + `}`, `{"id":5,` + at + `}`, `{"id":null,` + at + `}`},
				{`{` + at + `}`},
			} {
				body := `{"id":7,"j":{"p":"12:34:56","q":["x"]}}` + "\n" + strings.Join(records, "\n")
				b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{Unsent: ask}, []byte(body),
					Predicate{Column: "kind", Op: "=", Values: []string{"time"}})
				require.NoError(t, err, name)
				require.Nil(t, b.Refused, name)
				require.Empty(t, b.Declined, name)
				require.Len(t, b.Rows, 1+len(records), name)
				for i, record := range records {
					r := b.Rows[i+1]
					require.NotNil(t, r.Line, "%s, %s: %+v", name, record, r)
					assert.Equal(t, !strings.Contains(record, `"id"`) || strings.Contains(record, "null"), r.Unsent, "%s, %s: %s", name, record, r.Line)
				}
			}
		})
	}
}
