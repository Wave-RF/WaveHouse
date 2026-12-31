package typelayer

import (
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIngest_StoredAsAnotherType: ClickHouse reads some values from a CSV or TSV field
// as a type that the JSON text of the row does not give back. Such a record is declined
// and names the column, and the ones around it are not.
func TestIngest_StoredAsAnotherType(t *testing.T) {
	t.Parallel()
	quoted := func(field string) string { return `"` + strings.ReplaceAll(field, `"`, `""`) + `"` }
	onEachLine(t, []discovery.Column{
		{Name: "id", Type: "UInt32"},
		{Name: "d", Type: "Dynamic"},
		{Name: "l", Type: "Array(Dynamic)"},
		{Name: "s", Type: "LowCardinality(String)"},
		{Name: "m", Type: "Map(String, Dynamic)"},
		{Name: "v", Type: "Variant(String, Float64, Array(Int64), Tuple(Int64, Int64))"},
		{Name: "w", Type: "Variant(Array(Dynamic), Int64)"},
		{Name: "u", Type: "Dynamic", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateUUIDv4()"},
	}, func(t *testing.T, eng *Engine, line string) {
		type field struct{ d, l, m, v, w string }
		plain := field{"1", "[]", "{}", "x", "1"}
		with := func(set func(*field)) field { f := plain; set(&f); return f }
		for _, tt := range []struct {
			name string
			rec  field
			tsv  string // the column that declines it, "" for none
			csv  string
		}{
			{"plain", plain, "", ""},
			{"a tuple", with(func(f *field) { f.d = "(1,2)" }), "d", ""},
			{"a tuple of two types", with(func(f *field) { f.d = "('a',1.5)" }), "d", ""},
			{"tuples in an array", with(func(f *field) { f.d = "[(1,2),(3,4)]" }), "d", "d"},
			{"a map", with(func(f *field) { f.d = "{'a':1}" }), "d", "d"},
			{"infinity", with(func(f *field) { f.d = "inf" }), map[bool]string{false: "d"}[line == "26.3"], ""}, // 26.3 reads the text
			{"a column's name in another", with(func(f *field) { f.d, f.l = "l", "[1,(1,2)]" }), "l", "l"},
			{"a tuple in an array", with(func(f *field) { f.l = "[1,(1,2)]" }), "l", "l"},
			{"a whole float in an array", with(func(f *field) { f.l = "[2.0,'x']" }), "l", "l"},
			{"a map in a map", with(func(f *field) { f.m = "{'k':{'a':1}}" }), "m", "m"},
			{"a tuple in a Variant's array", with(func(f *field) { f.w = "[1,(1,2)]" }), "w", "w"},
			{"an array", with(func(f *field) { f.d = "[1,2]" }), "", ""},
			{"numbers", with(func(f *field) { f.d = "2.50" }), "", ""},
			{"a date and time", with(func(f *field) { f.d = "2026-01-02 03:04:05" }), "", ""},
			{"JSON", with(func(f *field) { f.d = `{"a":[1,"x",2.0]}` }), "", ""},
		} {
			for format, column := range map[Format]string{FormatTSV: tt.tsv, FormatTSVWithNames: tt.tsv, FormatCSV: tt.csv, FormatCSVWithNames: tt.csv} {
				var body strings.Builder
				csv := separated(format) == FormatCSV
				body.WriteString(map[Format]string{FormatCSVWithNames: "s,w,v,m,l,d,id\n", FormatTSVWithNames: "s\tw\tv\tm\tl\td\tid\n"}[format])
				for i, r := range []field{plain, plain, tt.rec, plain, plain} {
					cells := []string{fmt.Sprint(i), r.d, r.l, "s", r.m, r.v, r.w, ""}
					if format == FormatCSVWithNames || format == FormatTSVWithNames {
						cells = []string{"s", r.w, r.v, r.m, r.l, r.d, fmt.Sprint(i)}
					}
					if csv {
						for k := range cells {
							if cells[k] != "" {
								cells[k] = quoted(cells[k])
							}
						}
						body.WriteString(strings.Join(cells, ",") + "\n")
					} else {
						if cells[len(cells)-1] == "" {
							cells[len(cells)-1] = `\N`
						}
						body.WriteString(strings.Join(cells, "\t") + "\n")
					}
				}
				b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{}, []byte(body.String()))
				what := fmt.Sprintf("%s, %v", tt.name, format)
				require.NoError(t, err, what)
				require.Nil(t, b.Refused, what)
				require.Empty(t, b.Declined, what)
				require.Len(t, b.Rows, 5, what)
				for i, r := range b.Rows {
					if i != 2 || column == "" {
						assert.NotNil(t, r.Line, "%s, record %d: %s", what, i+1, r.Message)
						continue
					}
					assert.True(t, r.Declined, "%s: %s", what, r.Line)
					assert.Equal(t, fmt.Sprintf(`column %q holds a value that would be stored as another type`, column), r.Message, what)
				}
			}
		}
	})
}

// TestCompareTypes_NoAnswer: where ClickHouse does not say which types a window's rows
// hold, no row is taken for the same, and where it does not hash them, the ones that
// differ are still found.
func TestCompareTypes_NoAnswer(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "id", Type: "UInt32"}, {Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		const body = "1\t1\n2\tx\n3\t(1,2)\n4\t2.5\n5\tx\n"
		accepted := func() (ids []int) {
			b, err := tbl.Ingest(FormatTSV, []byte(body))
			require.NoError(t, err)
			require.Len(t, b.Rows, 5)
			for i, r := range b.Rows {
				if r.Line != nil {
					ids = append(ids, i+1)
				} else {
					assert.Contains(t, r.Message, "would be stored as another type")
				}
			}
			return ids
		}
		unanswered := func(l *lazyTable) {
			require.Nil(t, tbl.c.alone.lazy(l, func() []colDecl { return []colDecl{{Name: "d", Type: "Nope"}} }))
		}
		unanswered(&tbl.c.alone.hashed)
		assert.Equal(t, []int{1, 2, 4, 5}, accepted())
		tbl.c.alone.typed = lazyTable{}
		unanswered(&tbl.c.alone.typed)
		assert.Empty(t, accepted())

		c, _ := newCursor(FormatTSV, IngestOptions{}, nil)
		c.later, c.whole = c.settings(), true
		one := []json.RawMessage{json.RawMessage("1")}
		assert.True(t, tbl.alike(c, "d").same([]typedRow{textRow(0, one, one)}))
		assert.False(t, tbl.alike(c, "none").same([]typedRow{textRow(0, one, one)}), "two reads without an answer are not the same")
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

// TestTypeComparison_Hashes: the hashes tell a value from one of another type that is
// written alike, wherever it is, and from no value written as it is.
func TestTypeComparison_Hashes(t *testing.T) {
	t.Parallel()
	in := func(format string) [2]string {
		return [2]string{fmt.Sprintf(format, "20"), fmt.Sprintf(format, "20.0")}
	}
	tests := []struct {
		typ           string
		texts         [2]string
		differs, same byte
	}{
		{"Dynamic", in("%s"), otherValue, sameValue},
		{"Dynamic", in("[%s, \"x\"]"), otherValue, sameValue},
		{"Dynamic", in(`[1, [%s, "x"]]`), otherValue, sameValue},
		{"Dynamic", in(`{"a": %s, "b": [1]}`), otherValue, sameValue},
		{"Dynamic(max_types=1)", in("%s"), otherValue, sameValue},
		{"Array(Dynamic)", in("[null, %s]"), otherValue, sameValue},
		{"Map(String, Dynamic)", in(`{"k": %s, "n": null}`), otherValue, sameValue},
		{"Tuple(a Dynamic, b UInt8)", in(`{"a": %s, "b": 1}`), otherValue, sameValue},
		{"Nullable(Tuple(Dynamic, UInt8))", in("[%s, 1]"), otherValue, sameValue},
		{"Variant(Int64, Float64, String)", in("%s"), otherValue, sameValue},
		{"Array(Variant(Int64, Float64))", in("[%s, null]"), otherValue, sameValue},
		{"Variant(Map(String, UInt8), Tuple(a Dynamic))", [2]string{`{"a": 1}`, `{"a": "x"}`}, otherText, sameValue},
		{"JSON", in(`{"a": %s}`), otherValue, sameValue},
		{"JSON", in(`{"b": [{"c": %s}, null]}`), otherValue, sameValue},
		{"JSON(max_dynamic_paths=1)", in(`{"a": 1, "b": %s}`), otherValue, notTold},
		{"JSON(a Dynamic)", in(`{"a": %s}`), otherValue, sameValue},
		{"JSON(max_dynamic_paths=1)", [2]string{`{"b": 1, "c": 2}`, `{"a": 1, "b": 1, "c": 2.0}`}, otherText, notTold},
		{"JSON(max_dynamic_types=1)", in(`{"a": %s}`), otherValue, sameValue},
		{"Array(JSON)", in(`[{"a": %s}, {"b": 1}]`), otherValue, sameValue},
		{"Tuple(j JSON, n Nullable(UInt8))", in(`{"j": {"a": %s}, "n": null}`), otherValue, sameValue},
	}
	onEachLine(t, []discovery.Column{{Name: "id", Type: "UInt32"}}, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("hashes")
		var tables []*discovery.TableSchema
		for i, tt := range tests {
			tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{{Name: "v", Type: tt.typ, Position: 1}}})
		}
		eng.Bind(who, line+".1.1", "UTC", tables)
		for i, tt := range tests {
			tbl := tableOf(t, eng, who, tables[i].Name)
			c, _ := newCursor(FormatJSONEachRow, IngestOptions{}, nil)
			c.later = c.settings()
			one, other, null := []json.RawMessage{json.RawMessage(tt.texts[0])}, []json.RawMessage{json.RawMessage(tt.texts[1])}, []json.RawMessage{json.RawMessage("null")}
			rows := []typedRow{textRow(0, one, other), textRow(1, one, one), textRow(2, other, one), textRow(3, other, other), textRow(4, null, null)}
			same, differs := told{answer: tt.same}, told{tt.differs, "v"}
			assert.Equal(t, []told{differs, same, differs, same, same}, tbl.alike(c, "v").hashed(rows), "%s: %s", tt.typ, tt.texts)
		}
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

// TestIngest_RecordLikeAHeader: a record whose fields are the names of the columns is
// compared as a record.
func TestIngest_RecordLikeAHeader(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		for format, body := range map[Format]string{FormatCSV: "s,d\n", FormatTSV: "s\td\n"} {
			b, err := tbl.IngestWith(format, IngestOptions{StrictPositional: true}, []byte(body))
			require.NoError(t, err)
			require.Nil(t, b.Refused)
			require.Len(t, b.Rows, 1)
			assert.JSONEq(t, `["s","d"]`, string(b.Rows[0].Line), "%v: %s", format, b.Rows[0].Message)
		}
	})
}

// TestIngest_KeyTwiceBesideATime: when a Map has one key twice, as sent or because two of
// its keys are one time, nobody can say which exported time each of the client's is. So a
// column with a declared time there goes as exported: if that stores the same, else the
// record is declined, and the ones around it are not. A key sent twice elsewhere leaves
// the client's text as it is, and one that the column drops is in no text.
func TestIngest_KeyTwiceBesideATime(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "v", Type: "Tuple(t DateTime, d Dynamic)"},
		{Name: "m", Type: "Map(DateTime, Dynamic)"},
		{Name: "w", Type: "Tuple(t DateTime, j JSON)"},
		{Name: "k", Type: "Tuple(t DateTime, m Map(String, Dynamic))"},
		{Name: "l", Type: "Map(String, Tuple(t DateTime, d Dynamic))"},
		{Name: "a", Type: "Map(String, Array(Variant(DateTime, Array(Dynamic))))"},
		{Name: "o", Type: "Variant(DateTime, Map(String, Dynamic))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		const declined = "declined"
		var body strings.Builder
		var want [][2]string
		for _, tt := range [][3]string{
			{"v", `{"t":"2026-01-01T00:00:00Z","d":20.0}`, `{"t":"2026-01-01T00:00:00Z","d":20.0}`},
			{"v", `{"t":"2026-01-01 00:00:00","d":20.0,"x":1,"x":2}`, `{"t":"2026-01-01T00:00:00Z","d":20.0}`},
			{"v", `{"x":1,"x":2,"t":"2026-01-01T00:00:00Z","d":{"r":1.0}}`, `{"t":"2026-01-01T00:00:00Z","d":{"r":1.0}}`},
			{"m", `{"2026-01-01 00:00:00":1.0,"2026-01-01T00:00:00Z":2.5}`, declined},
			{"m", `{"2026-01-01 00:00:00":1.5,"2026-01-01T00:00:00Z":2.5}`, ""},
			{"w", `{"t":1,"j":{"a":"x"},"x":1,"x":2}`, ""},
			{"w", `{"t":1,"j":{"a":"2026-01-01 00:00:00"},"x":1,"x":2}`, `{"t":"1970-01-01T00:00:01Z","j":{"a":"2026-01-01 00:00:00"}}`},
			{"k", `{"m":{"a":20.0,"a":1}}`, `{"m":{"a":20.0,"a":1}}`},
			{"k", `{"t":"2026-01-01 00:00:00","m":{"a":1,"a":[20.0]}}`, `{"t":"2026-01-01T00:00:00Z","m":{"a":1,"a":[20.0]}}`},
			{"l", `{"a":{"t":"2026-01-01 00:00:00","d":20.0},"a":{"d":1}}`, declined},
			{"l", `{"a":{"t":"2026-01-01 00:00:00","d":2.5},"a":{"d":1}}`, ""},
			{"l", `{"a":{"t":"2026-01-01 00:00:00","d":20.0},"b":{"d":1}}`, `{"a":{"t":"2026-01-01T00:00:00Z","d":20.0},"b":{"d":1}}`},
			{"a", `{"a":["2026-01-01 00:00:00",[20.0]],"a":[]}`, declined},
			{"a", `{"a":[[20.0]],"a":[]}`, `{"a":[[20.0]],"a":[]}`},
			{"o", `{"a":20.0,"a":1}`, `{"a":20.0,"a":1}`},
		} {
			fmt.Fprintf(&body, "{%q:%s}\n", tt[0], tt[1])
			want = append(want, [2]string{tt[0], tt[2]})
		}
		b := ingestSource(t, eng, RoleShape{}, body.String())
		require.Len(t, b.Rows, len(want), "%v %s", b.Refused, b.Declined)
		for i, r := range b.Rows {
			switch column, text := want[i][0], want[i][1]; text {
			case declined:
				assert.Equal(t, fmt.Sprintf("column %q holds a value that would be stored as another type", column), r.Message, "record %d", i+1)
			case "":
				assert.NotNil(t, r.Line, "record %d: %s", i+1, r.Message)
				assert.Empty(t, r.Source, "record %d", i+1)
			default:
				assert.Equal(t, text, string(r.Source[column]), "record %d: %s", i+1, r.Message)
			}
		}
	})
}

// TestRefusedTexts: every text that ClickHouse does not read is found, whether its reader
// skips it or stops at it, as at a time out of range.
func TestRefusedTexts(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		const read, skipped, stops = "{\"x\":\n1}", `{"x":1,"x":2}`, `{"x":18446744073709551615,"x":"1920-01-01 00:00:00"}`
		for _, tt := range []struct {
			texts []string
			want  []int
		}{
			{[]string{read}, nil},
			{[]string{stops}, []int{0}},
			{[]string{read, stops, read, skipped, stops, stops, read}, []int{1, 3, 4, 5}},
			{[]string{skipped, read, stops}, []int{0, 2}},
		} {
			var texts []json.RawMessage
			for _, text := range tt.texts {
				texts = append(texts, json.RawMessage(text))
			}
			assert.Equal(t, tt.want, tbl.refusedTexts(&cursor{later: InsertSettings()}, "d", texts), tt.texts)
		}
	})
}

// TestRefusedTexts_WithoutTheTablesExpressions: the texts are read as values of their
// column alone. A DEFAULT, a MATERIALIZED column or a CHECK of the table that refuses
// every row here has no say.
func TestRefusedTexts_WithoutTheTablesExpressions(t *testing.T) {
	t.Parallel()
	const throws = "throwIf(dynamicType(d) != 'None')"
	d := discovery.Column{Name: "d", Type: "Dynamic", Position: 1}
	for _, tt := range []struct {
		name, ddl string
		columns   []discovery.Column
	}{
		{"DEFAULT", "`x` UInt8 DEFAULT " + throws, []discovery.Column{d, {Name: "x", Type: "UInt8", Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: throws}}},
		{"MATERIALIZED", "`x` UInt8 MATERIALIZED " + throws, []discovery.Column{d, {Name: "x", Type: "UInt8", Position: 2, HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: throws}}},
		{"CHECK", "CONSTRAINT c CHECK " + throws + " = 0", []discovery.Column{d}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: tt.columns, DDL: "CREATE TABLE db.src (`d` Dynamic, " + tt.ddl + ") ENGINE = MergeTree ORDER BY tuple()"})
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{}, []byte(`{"d":1}`))
			require.NoError(t, err)
			require.NotNil(t, b.Refused, "the table takes no such row")
			texts := []json.RawMessage{json.RawMessage(`1`), json.RawMessage(`{"x":1,"x":2}`), json.RawMessage(`"a"`)}
			assert.Equal(t, []int{1}, tableOf(t, eng, tenant.Default, "src").refusedTexts(&cursor{later: InsertSettings()}, "d", texts))
		})
	}
}

// TestIngest_FieldOfAnArrayWithoutBrackets: ClickHouse reads a CSV field without brackets
// as an array too. It goes as the array it is, and no other column of the row loses the
// client's text for it.
func TestIngest_FieldOfAnArrayWithoutBrackets(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "l", Type: "Array(Dynamic)"},
		{Name: "w", Type: "Variant(Array(Float64), UInt8)"},
	}, func(t *testing.T, eng *Engine, _ string) {
		for _, tt := range []struct{ line, want string }{
			{`"{""n"":20.0}","[20]","[20]"`, `{"j":{"n":20.0}}`},
			{`"{""n"":20.0}","20","[20]"`, `{"j":{"n":20.0}}`},
			{`"{""n"":20.0}","20.0","[20]"`, `{"j":{"n":20.0},"l":[20.0]}`},
			{`"{""n"":20.0}","1.0,2","[20]"`, `{"j":{"n":20.0},"l":[1.0,2]}`},
			{`"{""n"":20.0}","[{""x"":1,""x"":2}]","[20]"`, `{"j":{"n":20.0}}`}, // which the INSERT would refuse as an object
			{`"{""n"":20.0}","[{""x"":18446744073709551615,""x"":""1920-01-01 00:00:00""}]","[20]"`, `{"j":{"n":20.0}}`},
			{`"{""n"":20.0}","[]","20"`, `{"j":{"n":20.0}}`},
			{`"{""n"":2.0,""b"":1e20}","1","20"`, `{"j":{"n":2.0,"b":1e20}}`},
		} {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSV, IngestOptions{StrictPositional: true}, []byte(tt.line+"\n"))
			require.NoError(t, err)
			require.Len(t, b.Rows, 1, "%s: %v %s", tt.line, b.Refused, b.Declined)
			require.NotNil(t, b.Rows[0].Line, "%s: %s", tt.line, b.Rows[0].Message)
			assert.Equal(t, tt.want, sourceText(t, b.Rows[0]), tt.line)
		}
	})
}

// TestDropUnread: a row that ClickHouse refuses loses only the texts that it refuses. It
// is declined when that is none of them, and when nothing compares what is stored without.
func TestDropUnread(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "j", Type: "JSON"}, {Name: "v", Type: "Variant(Float64, Array(UInt8))"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		run := func(format Format, j, v string) (left string, message string) {
			c, _ := newCursor(format, IngestOptions{}, nil)
			c.later = c.settings()
			row := &insertRow{judged: []byte(`[{"n":20},[1]]`), source: map[string]json.RawMessage{"j": json.RawMessage(j), "v": json.RawMessage(v)}, own: map[string]clientText{}, other: map[string]bool{}}
			out := Batch{Rows: make([]RowVerdict, 1)}
			if len(tbl.dropUnread(c, []*insertRow{row}, out)) == 1 {
				left = string(row.line)
			}
			return left, out.Rows[0].Message
		}
		left, message := run(FormatCSV, `{"n":20.0}`, `{"no":1}`)
		assert.Equal(t, `[{"n":20.0},[1]]`, left, message)
		left, message = run(FormatJSONEachRow, `{"n":20.0}`, `{"no":1}`)
		assert.Empty(t, left)
		assert.Contains(t, message, `column "v" holds a value that would be stored as another type`)
		left, message = run(FormatCSV, `[1]`, `[1]`)
		assert.Empty(t, left)
		assert.Contains(t, message, `column "j" holds a value that would be stored as another type`)
		left, message = run(FormatCSV, `{"n":20.0}`, `[1]`)
		assert.Empty(t, left)
		assert.Contains(t, message, "the row holds a value whose text ClickHouse did not read back")
	})
}

// TestIngest_FieldsOfATuple: a CSV line has a field for each element of a Tuple column,
// and the columns after it are stored as they were sent all the same.
func TestIngest_FieldsOfATuple(t *testing.T) {
	t.Parallel()
	cols := []discovery.Column{
		{Name: "t", Type: "Tuple(a UInt8, b Tuple(UInt8, String))"},
		{Name: "p", Type: "Point"},
		{Name: "s", Type: "SimpleAggregateFunction(anyLast, Tuple(Array(UInt8), UInt8))"},
		{Name: "j", Type: "JSON"},
		{Name: "d", Type: "Dynamic"},
	}
	const fields = `1,2,"x",1.5,2.5,"[1,2]",3,"{""a"":20.0,""b"":[1.0]}",20.0` + "\n"
	onEachLine(t, cols, func(t *testing.T, eng *Engine, _ string) {
		for _, tt := range []struct {
			format Format
			body   string
			rows   int
		}{
			{FormatCSV, fields + fields, 2},
			{FormatCSV, "t,p,s,j,d\n" + fields, 1},
			{FormatCSVWithNames, "t,p,s,j,d\n" + fields + fields, 2},
			{FormatCSVWithNames, "t,p,s,j,d\n" + `, ,,"{""a"":20.0,""b"":[1.0]}",20.0` + "\n", 1},
			{FormatCSVWithNames, "t,p,s,j,d\n" + `1,\N,5,\N,"[]",\N,"{""a"":20.0,""b"":[1.0]}",20.0` + "\n", 1},
			{FormatCSVWithNames, "s,j,t,d\n" + `,"{""a"":20.0,""b"":[1.0]}",1,2,"",20.0` + "\n", 1},
			{FormatCSVWithNames, "j,d,p\n" + `"{""a"":20.0,""b"":[1.0]}",20.0,1.5,2.5` + "\n", 1},
			{FormatCSVWithNames, "p,j,d\n" + `1.5,2.5,"{""a"":20.0,""b"":[1.0]}",20.0,` + "\n" + `,"{""a"":20.0,""b"":[1.0]}",20.0, ` + "\n" + `,"{""a"":20.0,""b"":[1.0]}",20.0,`, 3},
			{FormatTSV, "(1,(2,'x'))\t(1.5,2.5)\t([1,2],3)\t" + `{"a":20.0,"b":[1.0]}` + "\t20.0\n", 1},
		} {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, tt.format, IngestOptions{}, []byte(tt.body))
			require.NoError(t, err)
			require.Nil(t, b.Refused, tt.body)
			require.Len(t, b.Rows, tt.rows, tt.body)
			for _, row := range b.Rows {
				require.True(t, row.Accepted && !row.Declined, "%s: %s", tt.body, row.Message)
				assert.Equal(t, `{"a":20.0,"b":[1.0]}`, string(row.Source["j"]), tt.body)
				assert.Equal(t, `20.0`, string(row.Source["d"]), tt.body)
			}
		}
	})
}

// TestIngest_EmptyLine: an empty line of a body with one column is a record with that
// column left out.
func TestIngest_EmptyLine(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		for _, format := range []Format{FormatCSVWithNames, FormatTSVWithNames} {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{}, []byte("d\n5\n\n6\n"))
			require.NoError(t, err)
			require.Len(t, b.Rows, 3, "%v", format)
			for i, row := range b.Rows {
				assert.True(t, row.Accepted && !row.Declined, "%v, record %d: %s", format, i+1, row.Message)
			}
		}
	})
}

// TestTakeOwn_UnknownFields: a record whose fields cannot be matched to the columns is
// declined, not stored as exported.
func TestTakeOwn_UnknownFields(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "j", Type: "JSON", Position: 1}}})
	tbl := tableOf(t, eng, tenant.Default, "src")
	for _, format := range []Format{FormatJSONEachRow, FormatCSV, FormatTSV} {
		c, err := newCursor(format, IngestOptions{}, nil)
		require.NoError(t, err)
		assert.Contains(t, tbl.takeOwn(c, nil, &insertRow{judged: []byte(`[{"a":1}]`)}, nil), "cannot be told apart", "%v", format)
	}
	for _, record := range [][]textField{{{}, {"x", false}}, {{}, {"", true}}, {{}, {}, {}}} {
		assert.Nil(t, tbl.c.source.columnsOf(FormatCSV, []string{"j"}, record), "%v", record)
	}
	assert.Nil(t, tbl.c.source.columnsOf(FormatTSV, []string{"j"}, make([]textField, 2)))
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

// TestIngest_WaysToSendATuple: whichever way ClickHouse takes a Tuple in CSV, left out,
// in part or as a NULL, the field after it is the next column's.
func TestIngest_WaysToSendATuple(t *testing.T) {
	t.Parallel()
	types := []string{"Tuple(a UInt8, b Tuple(UInt8, String))", "Tuple(String, UInt8)", "Tuple(UInt8, String)", "Nullable(Tuple(String, UInt8))", "Point", "SimpleAggregateFunction(anyLast, Tuple(Array(UInt8), UInt8))"}
	cols := []discovery.Column{{Name: "j", Type: "JSON"}}
	for i, typ := range types {
		cols = append(cols, discovery.Column{Name: fmt.Sprintf("c%d", i), Type: typ})
	}
	onEachLine(t, cols, func(t *testing.T, eng *Engine, _ string) {
		for i, typ := range types {
			taken := 0
			for _, sent := range []string{``, ` `, `\N`, ` \N `, `"\N"`, `,`, `\N,\N`, `,,`, `"",5`, `5,`, `5,\N`, `\N,5`, `1,,`, `1,2,`, `"5",""`, `"\N",5`, `"(1,2)"`} {
				b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatCSVWithNames, IngestOptions{}, fmt.Appendf(nil, "c%d,j\n%s,\"{\"\"a\"\":1.0}\"\n", i, sent))
				require.NoError(t, err)
				if b.Refused != nil {
					continue
				}
				require.Len(t, b.Rows, 1)
				assert.Equal(t, `{"a":1.0}`, string(b.Rows[0].Source["j"]), "%s, %s: %s", typ, sent, b.Rows[0].Message)
				taken++
			}
			assert.Greater(t, taken, 2, typ)
		}
	})
}

// TestIngest_TimesInFields: a time at a path of a JSON that has no type is taken from a
// field of a CSV or TSV record only as WaveHouse writes it, whichever records are beside
// it: written in another way, a direct INSERT can store it as a text. Where else the
// record has a time, or that spelling of one, says nothing.
func TestIngest_TimesInFields(t *testing.T) {
	t.Parallel()
	tests := []struct {
		typ    string
		format Format
		record string // of T, a time at a key that no other record has
	}{
		{"Array(JSON)", FormatCSV, `"['{""kN"":""T""}']"`},
		{"Array(JSON)", FormatTSV, `['{"kN":"T"}']`},
		{"Array(JSON(max_dynamic_paths=1))", FormatCSV, `"['{""kN"":""T""}']"`},
		{"Array(JSON(max_dynamic_paths=1))", FormatTSV, `['{"a":1,"kN":"T"}']`},
		{"Map(String, JSON(max_dynamic_paths=1))", FormatCSV, `"{'k':'{""a"":1,""kN"":""T""}'}"`},
		{"Tuple(JSON, UInt8)", FormatCSV, `"{""kN"":""T""}",7`},
		{"Tuple(JSON, UInt8)", FormatTSV, `('{"kN":"T"}',7)`},
		{"Tuple(n UInt8, j JSON(max_dynamic_paths=1))", FormatCSV, `7,"{""a"":1,""kN"":""T""}"`},
		{"Tuple(Array(JSON), UInt8)", FormatCSV, `"['{""kN"":""T""}','{""kN"":""T""}']",7`},
		{"Tuple(Tuple(JSON, UInt8), UInt8)", FormatCSV, `"{""kN"":""T""}",7,8`},
		{"Tuple(Map(String, JSON), UInt8)", FormatCSV, `"{'k':'{""kN"":""T""}'}",8`},
		// beside E, that time as it is exported, where it is stored in another way or not at all
		{"Array(JSON(a DateTime64(3)))", FormatCSV, `"['{""a"":""E"",""kN"":""T""}']"`},
		{"Array(JSON(a DateTime64(3)))", FormatTSV, `['{"a":"E","kN":"T"}']`},
		{"Array(JSON(SKIP s))", FormatCSV, `"['{""s"":{""kN"":""E""},""kN"":""T""}']"`},
		{"Tuple(DateTime64(3), JSON)", FormatTSV, `('E','{"kN":"T"}')`},
		{"Tuple(JSON(a DateTime64(3)), UInt8)", FormatCSV, `"{""a"":""E"",""kN"":""T""}",7`},
		{"Tuple(Array(DateTime64(3)), JSON)", FormatCSV, `"['E']","{""kN"":""T""}"`},
		{"Array(JSON(SKIP s))", FormatTSV, `['{"s":"E","k.N":\n["T"]}']`},
		{"Array(JSON(SKIP s))", FormatTSV, `['{"s":"E","kN":\t"T"}']`},
		{"Array(JSON(a Tuple(t Dynamic), SKIP s))", FormatCSV, `"['{""s"":{""t"":""E""},""a"":[""T""],""kN"":1}']"`},
		{"Tuple(JSON(a Tuple(t Dynamic), b DateTime64(3)), UInt8)", FormatCSV, `"{""b"":""E"",""a"":[""T""],""kN"":1}",7`},
		{"Array(JSON(a Tuple(Dynamic), SKIP s))", FormatCSV, `"['{""s"":[""E""],""a"":{""zz"":""T""},""kN"":1}']"`},
		{"Array(JSON(SKIP s))", FormatCSV, `"['{""s"":[""E""],""a.[bN"":""T""}']"`},
		{"Array(JSON(SKIP s))", FormatCSV, `"['{""s"":{""kN"":""E""},""kN""` + "\t" + `:""T""}']"`},
		// beside another time, number or text that is not stored as it was sent
		{"Tuple(DateTime, JSON)", FormatTSV, `('2022-02-02 00:00:00','{"kN":["T"]}')`},
		{"Tuple(Array(DateTime), JSON)", FormatCSV, `"['2022-02-02 00:00:00']","{""kN"":[""T""]}"`},
		{"Array(JSON(a Array(DateTime)))", FormatCSV, `"['{""a"":[""2022-02-02 00:00:00""],""kN"":[""T""]}']"`},
		{"Tuple(String, JSON)", FormatCSV, `it's 5,"{""kN"":[""T""]}"`},
		{"Tuple(FixedString(4), JSON)", FormatCSV, `a1,"{""kN"":[""T""]}"`},
		{"Tuple(Enum8('' = 0, 'a1' = 1), JSON)", FormatCSV, `1,"{""kN"":[""T""]}"`},
		{"Array(JSON)", FormatCSV, `"['{""kN"":[""T""],""tags"":[""caf\\u00e9 9""]}']"`},
		{"Array(JSON(a.kN Decimal(9, 1), b.kN UInt64))", FormatCSV, `"['{""a"":{""kN"":""1.50""},""b"":{""kN"":""15""},""kN"":""T""}']"`},
		{"Array(JSON(a.kN UUID, SKIP s))", FormatCSV, `"['{""a"":{""kN"":""61F0C404-5CB3-11E7-907B-A6006AD3DBA0""},""s"":{""kN"":""9a""},""kN"":""T""}']"`},
	}
	never := []struct { // refused with T as it is exported too
		typ    string
		format Format
		record string
	}{
		{"Array(JSON)", FormatCSV, `"['{""kN"":""T ""}']"`},
		{"Array(JSON)", FormatTSV, `['{"kN":" T"}']`},
		{"Tuple(JSON, UInt8)", FormatCSV, `"{""kN"":""T ""}",7`},
		{"Array(JSON(a.k DateTime64(3)))", FormatCSV, `"['{""a"":{""k"":""E""},""k"":""2021-01-01 00:00:00"",""kN"":1}']"`},
		{"Array(JSON(a.k DateTime64(3)))", FormatCSV, `"['{""a"":{""k"":""S.000000000Z""},""k"":""S.000Z"",""kN"":1}']"`},
	}
	tests = append(tests, never...)
	var tables []*discovery.TableSchema
	for i, tt := range tests {
		tables = append(tables, &discovery.TableSchema{Name: fmt.Sprintf("t%d", i), Columns: []discovery.Column{{Name: "v", Type: tt.typ, Position: 1}}})
	}
	onEachLine(t, tables[0].Columns, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("fields")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for i, tt := range tests {
			for at, taken := range map[string]bool{"2021-01-01T00:00:00Z": true, "2021-01-01 00:00:00": false, "2021-01-01T00:00:00": false} {
				var body strings.Builder
				for n := range 3 {
					body.WriteString(strings.NewReplacer("T", at, "N", strconv.Itoa(n), "S", "2021-01-01T00:00:00", "E", "2021-01-01T00:00:00Z").Replace(tt.record) + "\n")
				}
				b, err := tableOf(t, eng, who, tables[i].Name).IngestWith(tt.format, IngestOptions{StrictPositional: true}, []byte(body.String()))
				require.NoError(t, err)
				require.Len(t, b.Rows, 3, "%s: %+v", tt.typ, b.Refused)
				taken := taken && i < len(tests)-len(never)
				for n, v := range b.Rows {
					assert.Equal(t, taken, v.Accepted, "%s, %s, %s, record %d: %s %s", tt.typ, tt.format, at, n, v.Line, v.Message)
				}
			}
		}
	})
}

// TestIngest_TimesInManyColumns: a CSV or TSV record is read once more for the times in all
// of its columns, not once for each, and the column with one written in another way is named.
func TestIngest_TimesInManyColumns(t *testing.T) {
	t.Parallel()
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

// TestIngest_InferredTypeBesideADefault: a record is judged by the DEFAULT that it gets for
// an empty field or for one it does not have too, which the comparison of its types does
// not know.
func TestIngest_InferredTypeBesideADefault(t *testing.T) {
	t.Parallel()
	table := func(name, value string) *discovery.TableSchema {
		return &discovery.TableSchema{Name: name, Columns: []discovery.Column{
			{Name: "v", Type: "Dynamic", Position: 1},
			{Name: "w", Type: "Dynamic", Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: value},
		}}
	}
	tables := []*discovery.TableSchema{table("same", "toDateTime('2021-01-01 00:00:00', 'UTC')"), table("other", "toUInt128('18446744073709551616')")}
	tests := []struct {
		table, body string
		want        string // none when the record is refused
	}{
		{"same", "v,w\n2.0,\n", `[2, "2021-01-01T00:00:00Z"]`},
		{"same", "v\n2.0\n", `[2, "2021-01-01T00:00:00Z"]`},
		{"same", "v,w\n2.0,5\n", "[2, 5]"},
		{"other", "v,w\n2.0,\n", ""},
		{"other", "v\n2.0\n", ""},
		{"other", "v,w\n2.0,5\n", "[2, 5]"},
	}
	onEachLine(t, tables[0].Columns, func(t *testing.T, eng *Engine, line string) {
		const who = tenant.ID("defaults")
		eng.Bind(who, line+".1.1", "UTC", tables)
		for _, tt := range tests {
			b, err := tableOf(t, eng, who, tt.table).Ingest(FormatCSVWithNames, []byte(tt.body))
			require.NoError(t, err, tt.body)
			require.Len(t, b.Rows, 1, tt.body)
			row := b.Rows[0]
			assert.Equal(t, tt.want, string(row.Line), "%s: %s: %s", tt.table, tt.body, row.Message)
			if tt.want != "" {
				assert.Equal(t, "2.0", string(row.Source["v"]), "%s: %s", tt.table, tt.body)
			}
		}
	})
}
