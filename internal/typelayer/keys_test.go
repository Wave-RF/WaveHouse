package typelayer

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestLiteralKeys: only an object's keys change, only their \u escapes, and only
// in the columns named.
func TestLiteralKeys(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, text string
		fields     int
		columns    []string // nil for a cell or a line of the export
		want, left string
	}{
		{name: "no key", text: `["\u00e9",{"a":"\u00e9"}]`},
		{name: "no escape", text: `[{"é\n\"b":1}]`},
		{name: "characters", text: `{"\u00e9":{"x\u0061\u4e2d\ud83d\ude00z" : "\u00e9"}}`, want: `{"é":{"xa中😀z" : "\u00e9"}}`},
		{name: "short escapes", text: `{"\u0022\u005c\u0008\u000c\u000a\u000d\u0009\u002f\n":1}`, want: `{"\"\\\b\f\n\r\t/\n":1}`},
		{name: "an escaped backslash before a u", text: `{"\\u00e9":1,"\\\u00e9":2}`, want: `{"\\u00e9":1,"\\é":2}`},
		{name: "the replacement character", text: `{"\ufffd":1}`, want: `{"�":1}`},
		{name: "a record's own keys stay", text: `{"\u00e9":1,"t":{"\u00e9":2}}`, fields: 1, columns: []string{"t"}, want: `{"\u00e9":1,"t":{"é":2}}`},
		{name: "another column stays", text: `{"s":{"\u00e9":1},"t":[{"\u00e9":2}]}`, fields: 1, columns: []string{"t"}, want: `{"s":{"\u00e9":1},"t":[{"é":2}]}`},
		{name: "a column's name escaped", text: `{"\u0074":{"\u00e9":2}}`, fields: 1, columns: []string{"t"}, want: `{"\u0074":{"é":2}}`},
		{name: "records of an array", text: `[{"t":{"\u00e9":1}},{"s":{"\u00e9":2}},{"t":{"\u00e9":3}}]`, fields: 2, columns: []string{"t"}, want: `[{"t":{"é":1}},{"s":{"\u00e9":2}},{"t":{"é":3}}]`},
		{name: "a control character", text: `{"t":{"\u0000\u00e9":1}}`, fields: 1, columns: []string{"t"}, want: `{"t":{"\u0000é":1}}`, left: "t"},
		{name: "half a surrogate pair", text: `{"s":{"\ud83d":1},"t":{"\ud83d\u0061":1}}`, fields: 1, columns: []string{"t"}, want: `{"s":{"\ud83d":1},"t":{"\ud83da":1}}`, left: "t"},
		{name: "a column that refuses them", text: `{"refused":{"\u00e9":1},"t":{"\u00e9":1}}`, fields: 1, columns: []string{"t"}, want: `{"refused":{"\u00e9":1},"t":{"é":1}}`, left: "refused"},
		{name: "escapes that decide no type", text: `{"picks":{"\u00e9\u0026\u003c\u0022\u005c\\u0041":1}}`, fields: 1, columns: []string{"t"}, want: `{"picks":{"é&<\"\\\\u0041":1}}`},
		{name: "one that can", text: `{"picks":{"\u00e9":1,"2020\u002d01-01":1}}`, fields: 1, columns: []string{"t"}, want: `{"picks":{"é":1,"2020\u002d01-01":1}}`, left: "picks"},
		{name: "not JSON", text: `{"t":{"\u00zz":1,"\u00e9`, fields: 1, columns: []string{"t"}, left: "t"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var columns map[string]keyRule
			for _, c := range tt.columns {
				if columns == nil {
					columns = map[string]keyRule{"picks": keyPicks, "refused": keyRefused}
				}
				columns[c] = keyWritten
			}
			if tt.want == "" {
				tt.want = tt.text
			}
			out, left := literalKeys([]byte(tt.text), tt.fields, nil, columns)
			assert.Equal(t, tt.want, string(out))
			assert.Equal(t, tt.left, left)
		})
	}
}

// TestIngest_KeysKeepTheirText: a field of an object has its value however the
// client wrote its key, in every form of a body, and so has the INSERT's line.
func TestIngest_KeysKeepTheirText(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{
		{Name: "id", Type: "UInt32"},
		{Name: "tup", Type: "Tuple(`é` Int64, `a&b` String)"},
		{Name: "arr", Type: "Array(Tuple(`é` Int64))"},
		{Name: "dyn", Type: "Dynamic"},
		{Name: "vari", Type: "Variant(Tuple(`é` Int64), String)"},
		{Name: "doc", Type: "JSON"},
		{Name: "m", Type: "Map(String, Dynamic)"},
		{Name: "s", Type: "String"},
	}
	const cells = `"tup":{"KEY":7,"a\u0026b":"x\u0026y"},"arr":[{"KEY":7}],"dyn":{"KEY":{"KEY":2.0}},"vari":{"KEY":7},"doc":{"KEY":2.0},"m":{"KEY":{"KEY":7}},"s":{"KEY":7}`
	escaped, plain := strings.ReplaceAll(cells, "KEY", `\u00e9`), strings.ReplaceAll(cells, "KEY", "é")
	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		stored := func(body string) []string {
			t.Helper()
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{Window: Limits{Bytes: 1 << 20, Records: 2}}, []byte(body))
			require.NoError(t, err)
			require.Nil(t, b.Refused, "%+v", b.Refused)
			require.Empty(t, b.Declined)
			var lines []string
			for _, r := range b.Rows {
				require.NotNil(t, r.Line, r.Message)
				doc := strings.ReplaceAll(string(r.Source["doc"]), `\u00e9`, "é") // a JSON column's text keeps its escapes
				lines = append(lines, string(r.Line)+string(r.Source["dyn"])+doc+string(r.Source["m"]))
			}
			return lines
		}
		want := stored(`{"id":1,` + plain + `}`)[0]
		require.Contains(t, want, `{"é":7,"a&b":"x&y"}`)
		// A String that is sent an object stores its text, escapes and all.
		want = strings.Replace(want, `"{\"é\":7}"`, `"{\"\\u00e9\":7}"`, 1)
		assert.Equal(t, []string{want}, stored(`{"id":1,`+escaped+`}`))
		assert.Equal(t, []string{want, want}, stored(`[{"id":1,`+escaped+`}, {"id":1,`+escaped+`}]`))
		// So does a later window.
		assert.Equal(t, slices.Repeat([]string{want}, 5), stored(strings.Repeat(`{"id":1,`+escaped+`}`+"\n", 5)))
	})
}

func TestColumnNames(t *testing.T) {
	t.Parallel()
	tbl := &Table{}
	tbl.WireColumns = []string{"page", "Two", "TWO", "É", "low", "LOW"}
	names := tbl.names(FormatJSONEachRow)
	for name, want := range map[string]string{
		"page": "page", "PAGE": "page", "pAge": "page", "Two": "Two", "TWO": "TWO", "two": "two", "tWo": "tWo",
		"É": "É", "é": "é", "low": "low", "LOW": "LOW", "Low": "low", "none": "none", "": "",
	} {
		assert.Equal(t, want, names.of(name), name)
	}
	assert.Equal(t, "PAGE", columnNames(nil).of("PAGE"))
}

// TestIngest_ColumnsInAnotherCase: a record is the same one with its columns' names in
// another case, where ClickHouse takes it, in every format that names them.
func TestIngest_ColumnsInAnotherCase(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "id", Type: "UInt32"},
		{Name: "tup", Type: "Tuple(a Int64, b String)"},
		{Name: "dyn", Type: "Dynamic"},
		{Name: "Doc", Type: "JSON"},
		{Name: "DOC", Type: "String"},
		{Name: "vari", Type: "Variant(Float64, Int64, String)"},
	}, func(t *testing.T, eng *Engine, line string) {
		ingest := func(role RoleShape, format Format, body string) Batch {
			t.Helper()
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", role, format, IngestOptions{Window: Limits{Bytes: 1 << 20, Records: 2}}, []byte(body))
			require.NoError(t, err)
			return b
		}
		own := RoleShape{Columns: []string{"id", "tup", "dyn", "Doc", "vari"}} // Doc is the only one of its name then
		const json = `{"id":1,"tup":{"\u0061":1,"b":"x"},"dyn":{"\u0061":[1,2.0]},"Doc":{"a":2.0},"vari":3.0}` + "\n"
		for format, body := range map[Format]string{
			FormatJSONEachRow:  strings.Repeat(json, 3),
			FormatCSVWithNames: "id,dyn,Doc,vari\n" + strings.Repeat(`1,"[1,2.0]","{""a"":2.0}",3.0`+"\n", 3),
			FormatTSVWithNames: "id\tdyn\tDoc\tvari\n" + strings.Repeat("1\t[1,2.0]\t{\"a\":2.0}\t3.0\n", 3),
		} {
			want := ingest(own, format, body)
			require.Len(t, want.Rows, 3, "%+v", want)
			require.NotEmpty(t, want.Rows[2].Source)
			other := strings.NewReplacer("id", "ID", "tup", "tUp", "dyn", "DYN", "Doc", "doc", "vari", "Vari").Replace(body)
			if got := ingest(own, format, other); line == "26.3" {
				assert.NotNil(t, got.Refused, other)
			} else {
				assert.Equal(t, want, got, other)
			}
			assert.NotNil(t, ingest(RoleShape{}, format, other).Refused, "two columns of the name doc: %s", other)
		}
	})
}

// TestIngest_KeysOfAnObjectAsText: where an object with no declared type is read as its
// text, that is the client's, with the keys as they were written.
func TestIngest_KeysOfAnObjectAsText(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{{Name: "d", Type: "Dynamic"}, {Name: "l", Type: "Array(Dynamic)"}, {Name: "m", Type: "Map(String, Dynamic)"}, {Name: "tup", Type: "Tuple(`é` Int64)"}}
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: columns, ObjectsAsText: true})
	b := ingestSource(t, eng, RoleShape{}, `{"d":{ "\u00e9" : 2.0, "\u0001":1},"l":[{"\u00e9":1}],"m":{"\u00e9":{"\u00e9":2.0}},"tup":{"\u00e9":7}}`)
	require.Nil(t, b.Refused, "%+v", b.Refused)
	require.Len(t, b.Rows, 1)
	assert.Equal(t, `["{ \"\\u00e9\" : 2.0, \"\\u0001\":1}", ["{\"\\u00e9\":1}"], {"é":"{\"\\u00e9\":2.0}"}, {"é":7}]`, string(b.Rows[0].Line), b.Rows[0].Message)
}

// TestIngest_KeySpellingsOfAnObjectAsText: whatever escapes its keys are sent with, the
// text that is stored of an object is the same JSON value.
func TestIngest_KeySpellingsOfAnObjectAsText(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{{Name: "d", Type: "Dynamic"}, {Name: "tup", Type: "Tuple(a Dynamic)"}, {Name: "v", Type: "Variant(Tuple(a Int64), String)"}}
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: columns, ObjectsAsText: true})
	// The row has an object as the client's own, or as a string of it.
	text := func(cell json.RawMessage) string {
		var s string
		if json.Unmarshal(cell, &s) != nil {
			return string(cell)
		}
		return s
	}
	for _, key := range []string{`\u0022`, `\u005c`, `\u002e`, `\u00e9`, `é`, `\ud83d\ude00`, `\u000a`, `x\u0022y\u005c`} {
		object := fmt.Sprintf(`{"%s":2.0,"é":"x"}`, key)
		b := ingestSource(t, eng, RoleShape{}, fmt.Sprintf(`{"d":%s,"tup":{"a":%[1]s},"v":{"a":%[1]s}}`, object))
		require.Nil(t, b.Refused, "%s: %+v", key, b.Refused)
		var row []json.RawMessage
		require.NoError(t, json.Unmarshal(storedLine(t, b.Columns, b.Rows[0]), &row), "%s: %s", key, b.Rows[0].Message)
		var tup struct{ A json.RawMessage }
		require.NoError(t, json.Unmarshal(row[1], &tup))
		assert.JSONEq(t, object, text(row[0]))
		assert.JSONEq(t, object, text(tup.A))
		assert.JSONEq(t, `{"a":`+object+`}`, text(row[2]))
	}
	for _, key := range []string{`\u0000`, `\ud800`} {
		for _, column := range []string{"tup", "v"} {
			b := ingestSource(t, eng, RoleShape{}, fmt.Sprintf(`{%q:{"a":{"%s":1}}}`, column, key))
			assert.True(t, b.Refused != nil || b.Rows[0].Declined, "%s in %s", key, column)
		}
	}
}

// TestIngest_KeyWithNoTextOfItsOwn: a key that JSON can only write as an escape
// declines its record, where fields are named, and no other record.
func TestIngest_KeyWithNoTextOfItsOwn(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{{Name: "id", Type: "UInt32"}, {Name: "dyn", Type: "Dynamic"}, {Name: "tup", Type: "Tuple(`a` Int64)"}, {Name: "doc", Type: "JSON"}, {Name: "m", Type: "Map(String, Int64)"}}
	onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
		for _, column := range []string{"dyn", "tup"} {
			bad := fmt.Sprintf(`{"id":2,%q:{"a":1,"\u0001":2}}`, column)
			for _, body := range []string{`{"id":1}` + "\n" + bad + "\n" + `{"id":3}`, `[{"id":1},` + bad + `,{"id":3}]`} {
				b := ingestSource(t, eng, RoleShape{}, body)
				require.Nil(t, b.Refused, "%+v", b.Refused)
				require.Len(t, b.Rows, 3)
				assert.NotNil(t, b.Rows[0].Line)
				assert.True(t, b.Rows[1].Declined)
				assert.Nil(t, b.Rows[1].Line)
				assert.Equal(t, fmt.Sprintf("column %q holds an object key with a control character or half a surrogate pair, which cannot be passed on as text", column), b.Rows[1].Message)
				assert.NotNil(t, b.Rows[2].Line)
			}
		}
		b := ingestSource(t, eng, RoleShape{}, `{"id":1,"doc":{"\u0001":1},"m":{"\u0001":1}}`)
		require.Len(t, b.Rows, 1)
		assert.Equal(t, `[1, null, {"a":0}, {"\u0001":1}, {"\u0001":1}]`, string(b.Rows[0].Line))
	})
}

// TestIngest_KeyThatPicksAMap: in a column whose keys are written out, one with an escape
// that can decide which Map a Variant picks declines its record.
func TestIngest_KeyThatPicksAMap(t *testing.T) {
	t.Parallel()
	columns := []discovery.Column{
		{Name: "a", Type: "Tuple(Variant(Map(DateTime, UInt8), Map(String, UInt8)), UInt8)"},
		{Name: "b", Type: "Array(Variant(Tuple(k UInt8), Map(LowCardinality(UInt8), UInt8)))"},
		{Name: "c", Type: "Tuple(Variant(UInt8, Map(LowCardinality(String), UInt8)), Map(FixedString(1), UInt8))"},
		{Name: "d", Type: "Tuple(Variant(Map(Enum8('é' = 1), UInt8), Map(String, UInt8)), UInt8)"},
	}
	eng := testEngine(t,
		&discovery.TableSchema{Name: "src", Columns: columns},
		// Only a Map among the Variant's types counts, and none whose keys can be any text.
		&discovery.TableSchema{Name: "beside", Columns: []discovery.Column{{Name: "v", Type: "Tuple(v Variant(UInt64, Map(FixedString(1), UInt8)), days Map(Date, UInt64), tags Map(String, String))"}}},
	)
	beside, err := eng.Table(tenant.Default, "beside")
	require.NoError(t, err)
	t.Cleanup(beside.Release)
	b, err := beside.Ingest(FormatJSONEachRow, []byte(`{"v":{"v":{"\u0031":1},"days":{"2020-01-0\u0031":1},"tags":{"c\u002B\u002B":"x"}}}`))
	require.NoError(t, err)
	require.Len(t, b.Rows, 1, "%+v", b.Refused)
	assert.Equal(t, `[{"v":{"1":1},"days":{"2020-01-01":1},"tags":{"c++":"x"}}]`, string(b.Rows[0].Line), b.Rows[0].Message)

	const picks = "a \\u escape, which decides the type that the object is stored as"
	for _, tt := range []struct{ record, want, refused string }{
		{`{"a":[{"2020-01-01 00:00:00":1},7]}`, `[[{"2020-01-01T00:00:00Z":1},7], [], [null,{}], [null,0]]`, ""},
		{`{"a":[{"\u00e9\u0026":1},7]}`, `[[{"é&":1},7], [], [null,{}], [null,0]]`, ""},
		{`{"a":[{"2020-01-01 00:00:0\u0030":1},7]}`, "", "a"},
		{`{"a":[{"2020-01-01T01:00:00+01:00":1},7]}`, `[[{"2020-01-01T00:00:00Z":1},7], [], [null,{}], [null,0]]`, ""},
		{`{"a":[{"2020-01-01T01:00:00\u002B01:00":1},7]}`, "", "a"}, // as some encoders write a plus
		{`{"b":[{"1":1},{"k":1}]}`, `[[null,0], [{"1":1},{"k":1}], [null,{}], [null,0]]`, ""},
		{`{"b":[{"\u0031":1}]}`, "", "b"},
		{`{"c":[{"\u0031":1},{"\u0031":1}]}`, `[[null,0], [], [{"1":1},{"1":1}], [null,0]]`, ""},
		{`{"d":[{"é":1},7]}`, `[[null,0], [], [null,{}], [{"é":1},7]]`, ""},
		{`{"d":[{"\u00e9":1},7]}`, "", "d"},
		{`{"a":[{"a\u0000b":1},7]}`, "", "a"}, // whatever the column
	} {
		b := ingestSource(t, eng, RoleShape{}, tt.record)
		require.Nil(t, b.Refused, "%s: %+v", tt.record, b.Refused)
		require.Len(t, b.Rows, 1, tt.record)
		assert.Equal(t, tt.want, string(b.Rows[0].Line), tt.record)
		if tt.refused != "" {
			why := picks
			if strings.Contains(tt.record, `\u0000`) {
				why = "a control character or half a surrogate pair, which cannot be passed on as text"
			}
			assert.Equal(t, fmt.Sprintf("column %q holds an object key with %s", tt.refused, why), b.Rows[0].Message)
		}
	}
}

// onEachLine runs f on the test version and on each other line that chtypes
// supports and this machine has a library of, against a table src of columns.
func onEachLine(t *testing.T, columns []discovery.Column, f func(t *testing.T, eng *Engine, line string)) {
	t.Helper()
	testEngine(t) // installs the test line
	for i := range columns {
		columns[i].Position = uint64(i + 1)
	}
	for _, version := range []string{testServerVersion, "26.3.1.1", "26.10.1.1"} {
		line := chversion.Line(version)
		t.Run(line, func(t *testing.T) {
			t.Parallel()
			eng, err := NewEngine(Config{})
			require.NoError(t, err)
			t.Cleanup(eng.Close)
			if version != testServerVersion && installedCause(eng.reg, line) != "" {
				t.Skip("no library of the line is installed")
			}
			eng.Bind(tenant.Default, version, "UTC", []*discovery.TableSchema{{Name: "src", Columns: columns}})
			require.Empty(t, eng.TenantCause(tenant.Default))
			f(t, eng, line)
		})
	}
}
