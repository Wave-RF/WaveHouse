package typelayer

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// headerColumns has columns whose names are another's escaped, in another case, or with a
// character that a header can only spell with an escape or a quote.
var headerColumns = []discovery.Column{
	{Name: "id", Type: "UInt32"},
	{Name: "A", Type: "String"},
	{Name: "B", Type: "LowCardinality(String)"},
	{Name: "x41", Type: "String"},
	{Name: "x42", Type: "String"},
	{Name: "D", Type: "Dynamic"},
	{Name: "t", Type: "Tuple(a UInt8, b String)"},
	{Name: "one,two", Type: "String"},
	{Name: "it's", Type: "String"},
	{Name: `say "hi"`, Type: "String"},
	{Name: `back\slash`, Type: "String"},
	{Name: "B\rC", Type: "Dynamic"},
	{Name: "two", Type: "String"},
	{Name: "Two", Type: "String"},
	{Name: "\uFEFFy", Type: "String"},
	{Name: "y", Type: "String"},
	{Name: "\uFEFFz", Type: "String"},
	{Name: "e", Type: "Enum8('a\\'b' = 0, '\"' = 1)"},
}

const (
	notPlain = "the header does not name a column plainly: "
	marked   = "the body begins with a byte order mark before its header: send header=present in its Content-Type"
)

type headerCase struct {
	name     string
	format   Format
	header   string   // of CSV, or TSV, without its line end
	fields   []string // of each record
	first    []string // of the first one, where it is another
	declined string   // why it is
	refused  bool     // as an INSERT refuses it
	record   bool     // the header is taken for one
	columns  []string // the role's, all for nil
}

func headerCases() (cases []headerCase) {
	all := func(name, header string, fields []string, as headerCase) {
		for _, format := range []Format{FormatCSV, FormatCSVWithNames, FormatTSV, FormatTSVWithNames} {
			tc := as
			tc.name, tc.format, tc.header, tc.fields = name, format, header, fields
			if separated(format) == FormatTSV {
				tc.header = strings.NewReplacer(",", "\t", `"`, "").Replace(header)
			}
			cases = append(cases, tc)
		}
	}
	all("plain", "id,A", []string{"#", "v#"}, headerCase{})
	all("other order", "x42,id", []string{"v#", "#"}, headerCase{})
	all("every name in quotes", `"id","A","B"`, []string{"#", "v#", "w"}, headerCase{})
	all("records of type names", "A,B", []string{"Date", "String"}, headerCase{first: []string{"v", "w"}})
	all("records of the columns' types", "A,x41", []string{"String", "String"}, headerCase{first: []string{"v", "w"}})
	all("records of the names", "A,B", []string{"A", "B"}, headerCase{})
	all("a type with quotes in it", "id,e", []string{"#", "1"}, headerCase{})
	all("a first record of other types", "A,x41", []string{"v#", "w"}, headerCase{first: []string{"v", "Date"}})
	all("name given twice", "id,A,A", []string{"#", "v", "w"}, headerCase{refused: true})

	add := func(name string, format Format, header string, fields []string, as headerCase) {
		as.name, as.format, as.header, as.fields = name, format, header, fields
		cases = append(cases, as)
	}
	for format, sep := range map[Format]string{FormatCSV: ",", FormatTSV: "\t"} {
		add("types after the names", format, "id"+sep+"A\nUInt32"+sep+"String", []string{"#", "v#"}, headerCase{})
		add("other types after the names", format, "id"+sep+"A\nUInt32"+sep+"Date", []string{"#", "v#"}, headerCase{refused: true})
	}
	for _, format := range []Format{FormatTSV, FormatTSVWithNames} {
		for _, tt := range []struct{ name, header, unclear string }{
			{"escapes that spell other columns", `\x41` + "\t" + `\x42`, `\x41`},
			{"an escaped Dynamic", "A\t" + `\x44`, `\x44`},
			{"an escape at the end", "x41\tx4" + `\x32`, `x4\x32`},
			{"an escape that ClickHouse leaves out", "A\tB" + `\N`, `B\N`},
			{"an escaped backslash", "A\t" + `back\\slash`, `back\\slash`},
			{"an escape of the same letter", "A\t" + `it\'s`, `it\'s`},
		} {
			add(tt.name, format, tt.header, []string{"v#", "w"}, headerCase{declined: notPlain + tt.unclear})
		}
		add("a comma in a name", format, "A\tone,two", []string{"v#", "w"}, headerCase{})
		add("quotes in a name", format, "A\tsay \"hi\"\tit's", []string{"v#", "w", "x"}, headerCase{})
		add("a carriage return in a name", format, "A\tB\rC", []string{"v#", "20.0"}, headerCase{})
		add("a carriage return", format, "A\tB\r", []string{"v#", "w"}, headerCase{refused: true})
	}
	for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
		add("doubled quotes", format, `A,"say ""hi"""`, []string{"v#", "w"}, headerCase{declined: notPlain + `say "hi"`})
		add("quotes in a bare name", format, `A,say "hi"`, []string{"v#", "w"}, headerCase{declined: notPlain + `say "hi"`})
		add("a bare single quote", format, `A,it's`, []string{"v#", "w"}, headerCase{declined: notPlain + `it's`})
		add("a single quote in quotes", format, `A,"it's"`, []string{"v#", "w"}, headerCase{})
		add("a comma in quotes", format, `A,"one,two"`, []string{"v#", "w"}, headerCase{})
		add("a backslash", format, `A,back\slash`, []string{"v#", "w"}, headerCase{})
		add("spaces around the names", format, ` id , "A" `, []string{"#", "v#"}, headerCase{})
		add("a carriage return in a bare name", format, "A,B\rC", []string{"v#", "20.0"}, headerCase{declined: notPlain + "B\rC"})
		add("a carriage return in quotes", format, "A,\"B\rC\"", []string{"v#", "20.0"}, headerCase{})
		add("carriage returns", format, "id,A\r", []string{"#", "v#"}, headerCase{})
		add("a Tuple in several fields", format, "id,t,A", []string{"#", "1", "x", "v#"}, headerCase{})
	}
	for format, sep := range map[Format]string{FormatCSV: ",", FormatTSV: "\t", FormatCSVWithNames: ",", FormatTSVWithNames: "\t"} {
		for _, tt := range []struct {
			name, field string
			columns     []string
			refused     bool // with header=present
		}{
			{"before a header, text first", "A", []string{"A", "x41"}, false},
			{"before a header, a number first", "A", []string{"id", "A", "x41"}, false},
			{"in the first name, text first", "z", []string{"\uFEFFz", "x41"}, true},
			{"in the first name, a number first", "z", []string{"id", "\uFEFFz", "x41"}, true},
			{"before a header, or in the first name, text first", "y", []string{"y", "\uFEFFy", "x41"}, false},
			{"before a header, or in the first name, a number first", "y", []string{"id", "y", "\uFEFFy", "x41"}, false},
		} {
			as := headerCase{columns: tt.columns, refused: tt.refused}
			if format == separated(format) {
				as.declined = marked
			}
			add("a byte order mark "+tt.name, format, "\uFEFF"+tt.field+sep+"x41", []string{"v#", "w"}, as)
		}
	}
	for format, sep := range map[Format]string{FormatCSV: ",", FormatTSV: "\t"} {
		add("a byte order mark and no header, text first", format, "\uFEFFv0"+sep+"w", []string{"v#", "w"}, headerCase{columns: []string{"A", "x41"}, record: true})
		add("a byte order mark and no header, a number first", format, "\uFEFF7"+sep+"w", []string{"#", "w"}, headerCase{columns: []string{"id", "x41"}, record: true})
		add("a byte order mark before half a header", format, "\uFEFFA"+sep+"w", []string{"v#", "w"}, headerCase{columns: []string{"A", "x41"}, record: true})
	}
	for format, sep := range map[Format]string{FormatCSVWithNames: ",", FormatTSVWithNames: "\t"} {
		add("the only column of a name in another case", format, "ID"+sep+"a", []string{"#", "v#"}, headerCase{})
		add("two columns of a name in other cases", format, "id"+sep+"TWO", []string{"#", "v#"}, headerCase{refused: true})
		add("one of two in its own case", format, "id"+sep+"two", []string{"#", "v#"}, headerCase{})
		add("the role's column of two", format, "id"+sep+"two", []string{"#", "v#"}, headerCase{columns: []string{"id", "Two"}})
		add("a column under two names", format, "A"+sep+"a", []string{"v#", "w"}, headerCase{refused: true})
		add("an element of a Tuple", format, "id"+sep+"t.a", []string{"#", "1"}, headerCase{refused: true})
		add("no column", format, "id"+sep+"zz", []string{"#", "1"}, headerCase{refused: true})
		add("no name", format, "id"+sep, []string{"#", "1"}, headerCase{refused: true})
	}
	return cases
}

// body is tc's header and n records.
func (tc headerCase) body(n int) string {
	sep := ","
	if separated(tc.format) == FormatTSV {
		sep = "\t"
	}
	var b strings.Builder
	b.WriteString(tc.header + "\n")
	for i := range n {
		fields := tc.fields
		if i == 0 && tc.first != nil {
			fields = tc.first
		}
		b.WriteString(strings.ReplaceAll(strings.Join(fields, sep), "#", fmt.Sprint(i+1)) + "\n")
	}
	return b.String()
}

// TestIngest_Header: a header is taken only where each of its names is plainly a column's,
// and then every part of the body is read under it, as one call reads the whole.
func TestIngest_Header(t *testing.T) {
	t.Parallel()
	onEachLine(t, headerColumns, func(t *testing.T, eng *Engine, line string) {
		for _, tc := range headerCases() {
			if line == "26.3" && strings.Contains(tc.name, "case") || line == "26.3" && tc.columns != nil {
				continue // from 26.5
			}
			name := fmt.Sprintf("%s, format %v", tc.name, tc.format)
			var whole Batch
			for i, window := range []Limits{{}, {Bytes: 1 << 20, Records: 3}} {
				b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{Columns: tc.columns}, tc.format, IngestOptions{Window: window}, []byte(tc.body(9)))
				require.NoError(t, err)
				switch {
				case tc.declined != "":
					assert.Equal(t, tc.declined, b.Declined, name)
					assert.Empty(t, b.Rows, name)
				case tc.refused:
					assert.NotNil(t, b.Refused, name)
				default:
					require.Empty(t, b.Declined, name)
					require.Nil(t, b.Refused, "%s: %v", name, b.Refused)
					records := 9
					if tc.record {
						records++
					}
					require.Len(t, b.Rows, records, name)
					for _, r := range b.Rows {
						require.NotNil(t, r.Line, "%s: %s", name, r.Message)
					}
				}
				if i == 0 {
					whole = b
				}
				assert.Equal(t, whole, b, name)
			}
		}
	})
}

// TestIngest_HeaderPadding: a header is read again for every later window and for every
// record judged by itself, so one that a client has padded is read only once, and what would
// need it again is declined with a message that says so.
func TestIngest_HeaderPadding(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1}, {Name: "j", Type: "JSON", Position: 2}, {Name: "d", Type: "Dynamic", Position: 3},
	}})
	judge := func(pad, window int, rest string) Batch {
		return judgedIn(t, eng, FormatCSVWithNames, "id"+strings.Repeat(" ", pad)+rest, window)
	}
	records := ",j\n" + strings.Repeat(`7,"{""a"":[1,""x"",2.0]}"`+"\n", 20) + strings.Repeat("8,{}\n", 60)
	plain := judge(0, 30, records)
	require.Len(t, plain.Rows, 80)
	assert.NotNil(t, plain.Rows[0].Source)
	assert.Equal(t, plain, judge(maxPadding-100, 30, records))
	assert.Contains(t, judge(maxPadding+100, 30, records).Declined, padded)
	once := judge(maxPadding+100, 100, ",j\n"+strings.Repeat("8,{}\n", 60))
	assert.Empty(t, once.Declined)
	assert.Len(t, once.Rows, 60)

	const alone = ",d\n7,null\n8,9\n"
	assert.True(t, judge(maxPadding-100, 100, alone).Rows[0].Accepted)
	once = judge(maxPadding+100, 100, alone)
	require.Len(t, once.Rows, 2)
	assert.Equal(t, RowVerdict{Declined: true, Message: padded}, once.Rows[0])
	assert.True(t, once.Rows[1].Accepted)
}

// TestIngest_BlankRecords: in a table of one column a blank line is a record, whatever line
// ends the body has and wherever a window of it starts.
func TestIngest_BlankRecords(t *testing.T) {
	t.Parallel()
	readsBlankRecords(t, "String", "a", `v,,"v",,v,"v"`, 2, 3)
}

// readsBlankRecords asserts that each of cells, lines with v for a value of typ or blank ones,
// is a record of its own, and the same one in windows of each of sizes records.
func readsBlankRecords(t *testing.T, typ, v, cells string, sizes ...int) {
	onEachLine(t, []discovery.Column{{Name: "s", Type: typ}}, func(t *testing.T, eng *Engine, _ string) {
		cells := strings.Split(cells, ",")
		for _, ends := range [][]string{{"\n"}, {"\r\n"}, {"\n\r"}, {"\r\n", "\n"}} {
			for _, header := range []string{"", "s", `"s"`, "s|" + typ} {
				var body strings.Builder
				for i, line := range append(strings.FieldsFunc(header, func(r rune) bool { return r == '|' }), cells...) {
					body.WriteString(strings.ReplaceAll(line, "v", v) + ends[i%len(ends)])
				}
				for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
					if format == FormatCSVWithNames && (header == "" || strings.Contains(header, "|")) {
						continue
					}
					whole := judgedIn(t, eng, format, body.String(), 100)
					require.Len(t, whole.Rows, len(cells), "%v %q: %s", format, body.String(), whole.Declined)
					for i, r := range whole.Rows {
						require.NotNil(t, r.Line, "%v %q: record %d: %s", format, body.String(), i+1, r.Message)
					}
					for _, records := range sizes {
						require.Equal(t, whole, judgedIn(t, eng, format, body.String(), records), "%v %q, %d records at once", format, body.String(), records)
					}
				}
			}
		}
	})
}

func judgedIn(t *testing.T, eng *Engine, format Format, body string, records int) Batch {
	b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{Window: Limits{Bytes: defaultLimits.Bytes, Records: records}}, []byte(body))
	require.NoError(t, err)
	return b
}

// TestIngest_EmptyLastElement: ClickHouse reads an empty last element of a CSV Tuple on into
// the next line, so a record that ends with one is answered with the line that follows it, also
// where it is larger than a window.
func TestIngest_EmptyLastElement(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("y", 60)
	for _, typ := range []string{"Tuple(a UInt8, b String)", "Tuple(a UInt8, b Nullable(String))", "Tuple(a UInt8, b Dynamic)", "Point", "String", "Nullable(String)"} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "t", Type: typ}}, func(t *testing.T, eng *Engine, _ string) {
				tuple := strings.HasPrefix(typ, "Tuple(") || typ == "Point"
				for _, format := range []Format{FormatCSV, FormatCSVWithNames, FormatTSV} {
					for _, next := range []string{"b,3,7\n", "7\n", "b,3,\n"} {
						body := long + ",3,\n" + next
						if !tuple {
							body = strings.ReplaceAll(body, ",3,", ",")
						}
						//exhaustive:ignore
						switch format {
						case FormatTSV:
							body = strings.ReplaceAll(body, ",", "\t")
						case FormatCSVWithNames:
							body = "s,t\n" + body
						}
						var want Batch
						for i, limits := range []Limits{{}, {Bytes: 30, Records: 100}, {Bytes: 30, Records: 1}} {
							b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, format, IngestOptions{Window: limits}, []byte(body))
							require.NoError(t, err)
							if i == 0 {
								want = b
								refused, message := tuple && format != FormatTSV && next != "7\n", "Expected end of line"
								if typ == "Point" {
									refused, message = refused || format == FormatTSV, ""
								}
								require.Equal(t, refused, b.Refused != nil && strings.Contains(b.Refused.Message, message), "%v %q", format, body)
							}
							assert.Equal(t, want, b, "%v %q, window %+v", format, body, limits)
						}
					}
				}
			})
		})
	}
}

// TestIngest_CarriageReturns: a carriage return in a value stays in it, also where the value
// starts with it and the record before ends in a line feed, and so does one that ClickHouse
// refuses.
func TestIngest_CarriageReturns(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}, {Name: "d", Type: "Dynamic"}}, func(t *testing.T, eng *Engine, _ string) {
		for body, second := range map[string]string{
			"v,null\nv,\"7\"\r\n\rx,null\na\rb,20.0\n\r\r,null\n": `["v", "7"]map[]`, "v,null\nv,7\n\r\rx,null\na\rb,20.0\n\r\r,null\n": `["v", 7]map[]`,
		} {
			for _, header := range []string{"", "s,d\n", "s,d\r\n", "\"s\",\"d\"\n", "s,\"d\"\r\n"} {
				for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
					if format == FormatCSVWithNames && header == "" {
						continue
					}
					for _, records := range []int{100, 1, 2, 3} {
						var rows []string
						for _, r := range judgedIn(t, eng, format, header+body, records).Rows {
							rows = append(rows, fmt.Sprintf("%s%s", r.Line, r.Source))
						}
						assert.Equal(t, []string{`["v", "null"]map[]`, second, `["\rx", "null"]map[]`, `["a\rb", 20]map[d:20.0]`, `["\r", "null"]map[]`}, rows, "%v %q, %d records at once", format, header+body, records)
					}
				}
			}
		}
	})
	onEachLine(t, []discovery.Column{{Name: "s", Type: "String"}}, func(t *testing.T, eng *Engine, _ string) {
		for _, tail := range []string{"\r\n\rx\r\n", "\r\n\r\n\rx\r\n", "\r\n\r"} {
			for _, header := range []string{"s\r\n", "s\r\nString\r\n"} {
				format := FormatCSVWithNames
				if strings.Contains(header, "String") {
					format = FormatCSV
				}
				for _, records := range []int{100, 2, 3, 4, 5} {
					b := judgedIn(t, eng, format, header+strings.Repeat("\"v\"\r\n", 3)+tail, records)
					if assert.NotNil(t, b.Refused, "%q, %d records at once", header+tail, records) {
						assert.EqualValues(t, 117, b.Refused.Code)
					}
				}
			}
		}
	})
}

// TestIngest_BlanksAtTheEndOfABody: ClickHouse keeps the blanks after a CSV field that the
// body ends with, and drops them where a line end follows. A record that is judged by itself
// keeps them too.
func TestIngest_BlanksAtTheEndOfABody(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "d", Type: "Dynamic"}, {Name: "s", Type: "String"}}, func(t *testing.T, eng *Engine, _ string) {
		for body, want := range map[string][]string{
			"null,s ":                 {`["null", "s "]`},
			"null,s \n":               {`["null", "s"]`},
			"null,s \r\n":             {`["null", "s"]`},
			"null,\"s\" ":             {`["null", "s"]`},
			"7,s \t":                  {`[7, "s \t"]`},
			"7,a \nnull,b \nnull,s\t": {`[7, "a"]`, `["null", "b"]`, `["null", "s\t"]`},
			"\"[1,'x']\",s ":          {`["[1,'x']", "s "]`},
			"s,d\ny,7\nz,null ":       {`[7, "y"]`, `["null ", "z"]`},
		} {
			format, header := FormatCSVWithNames, "d,s\n"
			if strings.HasPrefix(body, "s,d\n") {
				header = ""
			}
			for _, records := range []int{100, 1, 2, 3} {
				lines := func(format Format, body string) (rows []string) {
					for _, r := range judgedIn(t, eng, format, body, records).Rows {
						rows = append(rows, string(r.Line)+r.Message)
					}
					return rows
				}
				assert.Equal(t, want, lines(format, header+body), "%q, %d records at once", header+body, records)
				assert.Equal(t, want, lines(FormatCSV, body), "%q, %d records at once", body, records)
			}
		}
	})
}

// TestAppendRecord_CarriageReturns: a CSV record put behind another keeps the carriage
// return that it starts with, and the other its value, whatever that one's line end is.
func TestAppendRecord_CarriageReturns(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "a", Type: "String"}, {Name: "b", Type: "String"}}, func(t *testing.T, eng *Engine, _ string) {
		lines := func(body []byte) (rows []string) {
			for _, r := range judgedIn(t, eng, FormatCSVWithNames, string(body), 100).Rows {
				rows = append(rows, string(r.Line))
			}
			return rows
		}
		for _, last := range []string{"7", "7\n", "7\r\n", "7\n\r", "7\r\r\n", "7 \r\n", `"7"`, "\"7\"\n", "\"7\"\r\n", "\"7\" \r\n", "\"7\"\n\r", "\"7\r\"\r\n", "\n", "\r\n", "7,\r\n"} {
			for first, second := range map[string]string{"v,": "\rx,8\n", "\rv,": "\r\rx,8\r\n"} {
				before, _ := appendRecord(FormatCSV, []byte("a,b\n"), []byte(first+last))
				body, start := appendRecord(FormatCSV, slices.Clone(before), []byte(second))
				assert.True(t, bytes.HasPrefix(body[start:], []byte(second)), "%q", body)
				one, two := lines(before), lines(append([]byte("a,b\n\r"), second...))
				if assert.Equal(t, []int{1, 1}, []int{len(one), len(two)}, "%q", body) {
					assert.Equal(t, append(one, two...), lines(body), "%q", body)
				}
			}
		}
	})
}

// TestIngest_LaterWindowsStartAtTheirRecord: a body is declined when ClickHouse does not
// read the first record of a later window right after the header that we repeat: a line of
// the header would be stored as a record, or a record would be lost as one of the header.
func TestIngest_LaterWindowsStartAtTheirRecord(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "id", Type: "String"}, {Name: "a", Type: "Nullable(String)"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		for _, tt := range []struct {
			name, header, later, prefix string
			format                      Format
		}{
			{"a line of the header is a record", "id\ta\n", "v\tw\n", "x\ta\n", FormatTSV},
			{"so is one after the types", "id,a\n", "v,w\n", "id,a\nString,Nullable(String)\nv,w\n", FormatCSV},
			{"a record is the types", "id\ta\n", "String\tNullable(String)\n", "id\ta\n", FormatTSV},
			{"a record is the types", "id,a\n", "String,Nullable(String)\n", "id,a\n", FormatCSV},
			{"a record is the names", "id\ta\n", "id\ta\n", "", FormatTSVWithNames},
			{"a record is the names", "", "id,a\n", "", FormatCSV},
		} {
			c, err := newCursor(tt.format, IngestOptions{Window: Limits{Bytes: 1 << 20, Records: 4}}, []byte(tt.header+strings.Repeat(tt.later, 9)))
			require.NoError(t, err)
			if tt.header == "" {
				c.first = c.later // its first record is one
			}
			_, err = tbl.ingestNext(c, nil)
			require.NoError(t, err)
			require.False(t, c.done, tt.name)
			c.prefix, c.later = []byte(tt.prefix), map[string]string{}
			b, err := tbl.ingestNext(c, nil)
			require.NoError(t, err)
			assert.Contains(t, b.Declined, "where the part before it ended", tt.name)
			assert.Empty(t, b.Rows, tt.name)
		}
	})
}
