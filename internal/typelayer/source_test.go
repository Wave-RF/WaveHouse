package typelayer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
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

// sourceEngine serves one table with a column of every source type, a plain
// one either side of them, and a DEFAULT of one.
func sourceEngine(t testing.TB) *Engine {
	return testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "a", Type: "String", Position: 1},
		{Name: "j", Type: "JSON", Position: 2},
		{Name: "d", Type: "Dynamic", Position: 3},
		{Name: "v", Type: "Variant(Float64, String, UInt64)", Position: 4},
		{Name: "l", Type: "Array(Dynamic)", Position: 5},
		{Name: "f", Type: "Float64", Position: 6},
		{Name: "dd", Type: "Dynamic", Position: 7, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "20.0::Dynamic"},
		{Name: "z", Type: "String", Position: 8},
	}})
}

func ingestSource(t testing.TB, eng *Engine, shape RoleShape, body string, checks ...Predicate) Batch {
	t.Helper()
	b, err := eng.IngestRole(t.Context(), tenant.Default, "src", shape, FormatJSONEachRow, IngestOptions{}, []byte(body), checks...)
	require.NoError(t, err)
	return b
}

// sourceText renders a row's Source with sorted names.
func sourceText(t testing.TB, r RowVerdict) string {
	t.Helper()
	if r.Source == nil {
		return ""
	}
	b, err := json.Marshal(r.Source)
	require.NoError(t, err)
	return string(b)
}

// TestIngest_SourceIsTheSentText: a cell travels in the client's own text only
// where ClickHouse would write a value in it otherwise, and only when the record
// sent it.
func TestIngest_SourceIsTheSentText(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	tests := []struct{ name, record, want string }{
		{"a float with no fraction", `{"d":20.0}`, `{"d":20.0}`},
		{"in every source column", `{"j":{"p":1e3},"d":-3.0,"v":5.0,"l":[1.0,2]}`, `{"d":-3.0,"j":{"p":1e3},"l":[1.0,2],"v":5.0}`},
		{"past the integers", `{"d":1e20}`, `{"d":1e20}`},
		{"nested, in another order", `{"j":{"b":"x","a":[{"q":2.0,"p":2.50},{"q":-0.0}]},"d":7}`, `{"j":{"b":"x","a":[{"q":2.0,"p":2.50},{"q":-0.0}]}}`},
		{"white space stays behind", "{\"j\": {\"p\" :\n 2.0} }", `{"j":{"p":2.0}}`},
		{"a key with a dot is a path", `{"j":{"a.b":2.0,"a":{"c":3.0},"d.e":{"f":4.0}}}`, `{"j":{"a.b":2.0,"a":{"c":3.0},"d.e":{"f":4.0}}}`},
		{"a key in another spelling", `{"j":{"\u0061":2.0}}`, `{"j":{"\u0061":2.0}}`},
		{"beside a date", `{"j":{"at":"2026-01-02 03:04:05","n":2.0}}`, `{"j":{"at":"2026-01-02 03:04:05","n":2.0}}`},
		{"beside a null and a default", `{"j":{"x":null,"n":2.0},"d":null}`, `{"j":{"x":null,"n":2.0}}`},
		{"objects in arrays in objects", `{"d":{"a":[[1.0,2.5],[3.0]],"b":{"c":[{"d":4.0}]}}}`, `{"d":{"a":[[1.0,2.5],[3.0]],"b":{"c":[{"d":4.0}]}}}`},
		{"a number in a string that a Variant reads as one", `{"v":"20.0","d":"20.0"}`, `{"v":"20.0"}`},
		{"a date alone", `{"j":{"at":"2026-01-02 03:04:05"},"d":"2026-01-02"}`, `{"j":{"at":"2026-01-02 03:04:05"}}`},
		{"a fraction", `{"j":{"p":2.5},"d":2.5e-7,"v":0.1}`, ""},
		{"from 1e21 up", `{"d":1e21}`, ""},
		{"integers", `{"j":{"p":20},"d":-7,"v":18446744073709551615}`, ""},
		{"text", `{"j":{"p":"v 2.0","\"q\\":"3.0"},"d":"20.0"}`, ""},
		{"a plain float column", `{"f":20.0}`, ""},
		{"null and left out", `{"j":{},"d":null,"a":"20.0"}`, ""},
		{"another name for the same column", `{"\u0064":20.0}`, `{"d":20.0}`},
		{"beside a cell that is read as text", `{"v":[1, 2.0],"l":[2.0,{ }],"d":20.0}`, `{"d":20.0,"l":[2.0,"{ }"]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b := ingestSource(t, eng, RoleShape{}, tt.record)
			require.Nil(t, b.Refused)
			require.Len(t, b.Rows, 1)
			assert.Equal(t, tt.want, sourceText(t, b.Rows[0]))
			if b.Rows[0].Source != nil {
				requireOneRow(t, eng, b.Columns, []byte(tt.record), b.Rows[0])
			}
		})
	}
}

// TestSameText: the client's text is left out only where the exported one has it
// for each value.
func TestSameText(t *testing.T) {
	t.Parallel()
	m := &sourceColumns{variants: map[string]bool{"v": true}}
	for _, tt := range []struct {
		name, sent, cell string
		same             bool
	}{
		{"in another order", `{"b":1,"a":[2,"x"]}`, `{"a":[2,"x"],"b":1}`, true},
		{"a float with no fraction", `{"b":1.0}`, `{"b":1}`, false},
		{"another spelling of a number", `{"b":2.50}`, `{"b":2.5}`, false},
		{"another spelling of a text", `{"b":"\u0061\/"}`, `{"b":"a/"}`, true},
		{"a time", `{"b":"2021-01-01 00:00:00"}`, `{"b":"2021-01-01T00:00:00Z"}`, false},
		{"a dotted key", `{"a.b":1,"a":{"c":2}}`, `{"a":{"b":1,"c":2}}`, true},
		{"a key in another spelling", `{"\u0061":2}`, `{"a":2}`, true},
		{"a key twice", `{"a":1,"a":2}`, `{"a":1}`, false},
		{"a null", `{"a":null,"b":2}`, `{"b":2}`, true},
		{"an empty object", `{"a":{},"b":2}`, `{"b":2}`, true},
		{"a null in an array", `{"a":[null,1]}`, `{"a":[1]}`, false},
		{"an empty array", `{"a":[]}`, `{}`, false},
		{"a value the column drops", `{"skipped":1,"b":2}`, `{"b":2}`, false},
		{"a path the column fills in", `{"b":2}`, `{"a":0,"b":2}`, true},
		{"a number for a bool", `[true]`, `[1]`, false},
		{"a string for a number", `{"a":"20"}`, `{"a":20}`, false},
		{"an object sent as text", `{"o":"{\"a\":1}"}`, `{"o":{"a":1}}`, false},
		{"a key that spells an array's place", `{"1":1}`, `[1]`, false},
		{"no JSON", `{"a":1`, `{"a":1}`, false},
		{"nothing", ``, `1`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.same, m.sameText("j", []byte(tt.cell), []byte(tt.sent)))
		})
	}
	assert.False(t, m.sameText("v", []byte(`"a/"`), []byte(`"a\/"`)), "a Variant picks its member by the bytes")
	assert.True(t, m.sameText("v", []byte(`"a"`), []byte(`"a"`)))

	m = &sourceColumns{jsons: map[string]bool{"j": true, "c": true}, capped: map[string]bool{"c": true}}
	other := func(column string, more int) bool {
		rest := strings.Repeat(",1", more)
		return m.sameText(column, []byte(`{"a":[1`+rest+`],"b":2}`), []byte(`{"b":2,"a":[1`+rest+`]}`))
	}
	assert.True(t, other("j", 0))
	assert.False(t, other("c", 0), "the first path has the column of its own")
	assert.False(t, other("j", manyPaths))
	assert.True(t, m.sameText("c", []byte(`{"a":{"b":1,"c":2}}`), []byte(`{"a.b":1,"a":{"c":2}}`)))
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

// TestSameValue: a number is the same one only as a number with every digit, except
// that 26.3 can read a float as its neighbor in the last digit.
func TestSameValue(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, judged, read string
		same, on263        bool
	}{
		{"another spelling", `[1.50,{"a":100}]`, `[1.5,{"a":1e2}]`, true, true},
		{"a negative zero", `-0`, `0`, true, true},
		{"the last digit of a float", `0.123456789012345`, `0.12345678901234501`, false, true},
		{"another number", `1.5`, `1.6`, false, false},
		{"a number read as a string", `100000000000000000000`, `"100000000000000000000"`, false, false},
		{"a string read as a number", `"5"`, `5`, false, false},
		{"digits that a float drops", `123456789012345678901.5`, `123456789012345680000`, false, false},
		{"the last digit of a Decimal", `0.12345678901234567`, `0.12345678901234568`, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			same, moves := (&sourceColumns{}).sameValue("d", []byte(tt.judged), []byte(tt.read))
			assert.Equal(t, tt.same, same)
			assert.False(t, moves)
			same, moves = (&sourceColumns{inexact: true}).sameValue("d", []byte(tt.judged), []byte(tt.read))
			assert.Equal(t, tt.on263, same, "26.3")
			assert.False(t, moves)
		})
	}
}

// TestWithTimes: a time that does not say its day, and a number for a time, go as
// exported, a Map's key as well as a value, and the rest of their cell as the client's.
func TestWithTimes(t *testing.T) {
	t.Parallel()
	m := &sourceColumns{clocks: map[string]bool{"j": true}, places: map[string]*declared{"j": {value: true, below: true}}}
	year := strconv.Itoa(time.Now().UTC().Year())
	exported := `"` + year + `-12-25T08:00:00Z"`
	for _, tt := range []struct{ name, sent, cell, want string }{
		{"named", `{"a":"25 Dec ` + year + `","b":2.0}`, `{"a":` + exported + `,"b":2}`, `{"a":` + exported + `,"b":2.0}`},
		{"two digits", `{"a":"25/12/` + year[2:] + `"}`, `{"a":` + exported + `}`, `{"a":` + exported + `}`},
		{"no year", `{"b":2.0,"a":"Dec 25 08:00:00"}`, `{"a":` + exported + `,"b":2}`, `{"b":2.0,"a":` + exported + `}`},
		{"no date", `["08:00:00",2.0,"8:00:00"]`, `[` + exported + `,2,` + exported + `]`, `[` + exported + `,2.0,` + exported + `]`},
		{"alone", `"Dec 25"`, exported, exported},
		{"a value below an object at its own path", `{"a":{"b":"Dec 25"},"a":2.0}`, `{"a":{"b":` + exported + `},"a":2}`, `{"a":{"b":` + exported + `},"a":2.0}`},
		{"a number", `[20.0,2.0]`, `["1970-01-01T00:00:20Z",2]`, `["1970-01-01T00:00:20Z",2.0]`},
		{"a number for a time of day", `[20,"x"]`, `["00:00:20","x"]`, `["00:00:20","x"]`},
		{"a year for a fraction", `{"a":"Dec 25 08:00:00.` + year + `"}`, `{"a":` + exported + `}`, `{"a":` + exported + `}`},
		{"a year for a zone", `{"a":"25 Dec 08:00:00+` + year + `"}`, `{"a":` + exported + `}`, `{"a":` + exported + `}`},
		{"a year for a time", `{"a":"25 Dec-` + year + `"}`, `{"a":` + exported + `}`, `{"a":` + exported + `}`},
		{"a year last", `{"a":"08:00:00 25 Dec ` + year + `"}`, `{"a":` + exported + `}`, `{"a":` + exported + `}`},
		{"a day alone", `["` + year + `-12-25"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"a day first", `["` + year + `/12/25 08:00:00"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"RFC 3339", `["` + year + `-12-25T10:00:00+02:00"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"a fraction", `["` + year + `-12-25 08:00:00.000"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"slashes", `["25/12/` + year + `","25\/12\/` + year + ` 08:00"]`, `[` + exported + `,` + exported + `]`, `[` + exported + `,` + exported + `]`},
		{"RFC 1123", `["Fri, 25 Dec ` + year + ` 08:00:00 GMT"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"the month first", `["Dec 25, ` + year + ` 08:00:00"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"a default", `{"b":"2021-01-01"}`, `{"a":"1970-01-01T00:00:00Z","b":"2021-01-01T00:00:00Z"}`, `{"b":"2021-01-01T00:00:00Z"}`},
		{"a word after it", `["` + year + `-12-25 08:00:00ZZ"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"a word before it", `["x ` + year + `-12-25"]`, `[` + exported + `]`, `[` + exported + `]`},
		{"a value and an object at one key", `{"a":"Dec 25 08:00:00","a.b":2.0}`, `{"a":` + exported + `,"a":{"b":2}}`, `{"a":` + exported + `,"a.b":2.0}`},
		{"an object and a value at one key", `{"a":{"b":2.0},"a":"Dec 25 08:00:00"}`, `{"a":{"b":2},"a":` + exported + `}`, `{"a":{"b":2.0},"a":` + exported + `}`},
		{"a tuple sent as an array", `["Dec 25","12",2.0]`, `{"a":` + exported + `,"b":"12","c":2}`, `[` + exported + `,"12",2.0]`},
		{"a tuple sent as an array, with its last element left out", `["Dec 25",2.0]`, `{"a":` + exported + `,"b":2,"c":null}`, `[` + exported + `,2.0]`},
		{"a tuple sent as an array of too many", `["Dec 25",2.0,1]`, `{"a":` + exported + `,"b":2}`, `[` + exported + `,2.0,1]`},
		{"a tuple sent as an object, in another order", `{"2":2.0,"1":"Dec 25"}`, `["1970-01-01T00:00:02Z",` + exported + `]`, `{"2":"1970-01-01T00:00:02Z","1":` + exported + `}`},
		{"digits beside the time", `["` + year + `-12-25 08:00:00","12",2.0]`, `[` + exported + `,"12",2]`, `[` + exported + `,"12",2.0]`},
		{"a month in an array in an array", `[["Dec",2.0],1.0]`, `[[` + exported + `,2],1]`, `[[` + exported + `,2.0],1.0]`},
		{"a tuple sent as an object of too many", `{"1":"Dec 25","2":2.0,"3":1}`, `[` + exported + `,2]`, `{"1":` + exported + `,"2":2.0,"3":1}`},
		{"a key", `{"Dec 25" : 2.0}`, `{` + exported + `:2}`, `{` + exported + `:2.0}`},
		{"a key of a month alone", `{"Dec":2.0}`, `{` + exported + `:2}`, `{` + exported + `:2.0}`},
		{"a key and a word after it", `{"1 Dec 99 08:00:00ZZ":2.0}`, `{` + exported + `:2}`, `{` + exported + `:2.0}`},
		{"a key with its year beside it", `{"Dec 25":` + year + `}`, `{` + exported + `:` + year + `}`, `{` + exported + `:` + year + `}`},
		{"a key and a time below it", `{"Dec 25":{"a":"Dec 25","b":2.0}}`, `{` + exported + `:{"a":` + exported + `,"b":2}}`, `{` + exported + `:{"a":` + exported + `,"b":2.0}}`},
		{"a key below another key", `{"` + year + `-12-25 08:00:00":{"Dec 25":2.0,"12":1.0}}`, `{` + exported + `:{` + exported + `:2,"12":1}}`, `{` + exported + `:{` + exported + `:2.0,"12":1.0}}`},
		{"a key that is not stored", `{"Dec 25":null,"` + year + `-12-26":2.0}`, `{"` + year + `-12-26":2,"a":` + exported + `}`, `{"Dec 25":null,"` + year + `-12-26":2.0}`},
		{"a key with a dot", `{"x.` + year + `-12-25":2.0,"a":"Dec 25"}`, `{"x":{"` + year + `-12-25":2},"a":` + exported + `}`, `{"x.` + year + `-12-25":2.0,"a":` + exported + `}`},
		{"one key twice", `{"Dec 25":{"x":1.0},"25 Dec":{"y":2.0}}`, `{` + exported + `:{"x":1},` + exported + `:{"y":2}}`, ""},
		{"a key with its year", `{"25 Dec ` + year + ` 08:00":2.0}`, `{` + exported + `:2}`, `{` + exported + `:2.0}`},
		{"a key and its value's keys", `{"` + year + `-12-25 08:00:00":{"k1":2.0}}`, `{` + exported + `:{"k1":2}}`, `{` + exported + `:{"k1":2.0}}`},
		{"a key ClickHouse leaves", `{"Dec 25":2.0,"` + year + `-12-25":1}`, `{"Dec 25":2,"` + year + `-12-25":1}`, `{"Dec 25":2.0,"` + year + `-12-25":1}`},
	} {
		text, ok := m.withTimes(FormatJSONEachRow, "j", []byte(tt.cell), []byte(tt.sent))
		assert.Equal(t, tt.want != "", ok, tt.name)
		assert.Equal(t, tt.want, string(text), tt.name)
	}
	text, ok := m.withTimes(FormatJSONEachRow, "d", []byte(exported), []byte(`"Dec 25"`))
	assert.True(t, ok)
	assert.Equal(t, `"Dec 25"`, string(text), "no column to read a date with no year in")
	for _, format := range []Format{FormatCSV, FormatTSV} {
		text, ok := m.withTimes(format, "d", []byte(`["{\"a\":\"x\"}","[1]",2]`), []byte(`[{"a":"x"},[1],2.0]`))
		assert.True(t, ok)
		assert.Equal(t, `["{\"a\":\"x\"}","[1]",2.0]`, string(text), "%s: an object or array read as a String", format)
	}

	// A JSON type's own paths: the others keep the client's text.
	for _, tt := range []struct{ typ, sent, cell, want string }{
		{"JSON(a DateTime, max_dynamic_paths=8, SKIP s)", `{"a":"T","b":"T","n":1.0}`, `{"a":E,"b":E,"n":1}`, `{"a":E,"b":"T","n":1.0}`},
		{"JSON(a.b DateTime64(3))", `{"a":{"b":"T","c":"T"},"b":"T"}`, `{"a":{"b":E,"c":E},"b":E}`, `{"a":{"b":E,"c":"T"},"b":"T"}`},
		{"JSON(a.b DateTime64(3))", `{"a.b":"T","a":{"c":"T"}}`, `{"a":{"b":E,"c":E}}`, `{"a.b":E,"a":{"c":"T"}}`},
		{"JSON(`a b` Date32)", `{"a b":"T","a":"T"}`, `{"a b":E,"a":E}`, `{"a b":E,"a":"T"}`},
		{"JSON(a Array(Tuple(t DateTime, x Dynamic)))", `{"a":[["T",1.0],["T",2.0]],"b":["T"]}`, `{"a":[{"t":E,"x":1},{"t":E,"x":2}],"b":[E]}`, `{"a":[[E,1.0],[E,2.0]],"b":["T"]}`},
		{"Array(JSON(a DateTime))", `[{"a":"T","b":"T"},{"b":"T","a":"T"}]`, `[{"a":E,"b":E},{"a":E,"b":E}]`, `[{"a":E,"b":"T"},{"b":"T","a":E}]`},
		{"Array(Array(JSON(a DateTime)))", `[[{"a":"T","b":"T"}]]`, `[[{"a":E,"b":E}]]`, `[[{"a":E,"b":"T"}]]`},
		{"Tuple(x JSON(a DateTime))", `{"x":{"a":"T","b":"T"}}`, `{"x":{"a":E,"b":E}}`, `{"x":{"a":E,"b":"T"}}`},
		{"Tuple(t DateTime, j JSON)", `{"j":{"b":"T"},"t":"T"}`, `{"t":E,"j":{"b":E}}`, `{"j":{"b":"T"},"t":E}`},
		{"Tuple(t DateTime, d Dynamic)", `["T","T"]`, `{"t":E,"d":E}`, `[E,"T"]`},
		{"Array(Tuple(DateTime, JSON))", `[["T",{"b":"T"}],["T",{"b":"T"}]]`, `[[E,{"b":E}],[E,{"b":E}]]`, `[[E,{"b":"T"}],[E,{"b":"T"}]]`},
		{"Nested(t DateTime, j JSON)", `[{"t":"T","j":{"b":"T"}}]`, `[{"t":E,"j":{"b":E}}]`, `[{"t":E,"j":{"b":"T"}}]`},
		{"Map(String, JSON(t DateTime))", `{"k":{"b":"T","t":"T"},"t":{"b":"T"}}`, `{"k":{"t":E,"b":E},"t":{"t":E,"b":E}}`, `{"k":{"b":"T","t":E},"t":{"b":"T"}}`},
		{"Map(DateTime, JSON)", `{"T":{"b":"T","n":1.0}}`, `{E:{"b":E,"n":1}}`, `{E:{"b":"T","n":1.0}}`},
		{"Variant(JSON, DateTime)", `{"b":"T"}`, `{"b":E}`, `{"b":"T"}`},
		{"Variant(JSON, DateTime)", `"T"`, `E`, `E`},
		{"Variant(JSON, Array(Nullable(DateTime)))", `["T"]`, `[E]`, `[E]`},
		{"JSON(a DateTime, a.b LowCardinality(DateTime))", `{"a":"T","a.b":"T","a.c":"T"}`, `{"a":E,"a":{"b":E,"c":E}}`, `{"a":E,"a.b":E,"a.c":"T"}`},
		{"JSON(SKIP DateTime)", `{"SKIP":"T"}`, `{"SKIP":E}`, `{"SKIP":"T"}`},
		{"JSON(a Array(Tuple(t DateTime, x Dynamic)))", `{"a":[["T","T"]]}`, `{"a":[{"t":E,"x":E}]}`, `{"a":[[E,"T"]]}`},
		{"Tuple(SimpleAggregateFunction(anyLast, Array(DateTime)), Dynamic)", `[["T"],"T"]`, `[[E],E]`, `[[E],"T"]`},
		{"JSON(a String)", `{"a":"T","b":"T"}`, `{"a":"T","b":E}`, `{"a":"T","b":"T"}`},
	} {
		texts := strings.NewReplacer("E", exported, "T", year+"-12-25 08:00:00")
		m := newSourceColumns("26.8.1.1", []chtypes.Column{{Name: "j", Type: tt.typ}})
		text, ok := m.withTimes(FormatJSONEachRow, "j", []byte(texts.Replace(tt.cell)), []byte(texts.Replace(tt.sent)))
		assert.True(t, ok, tt.typ)
		assert.Equal(t, texts.Replace(tt.want), string(text), tt.typ)
	}
}

// TestSameTimes: a cell and what was read of it pair value by value, or their times are not
// known to be the same.
func TestSameTimes(t *testing.T) {
	t.Parallel()
	const cell = `{"a":{"t":"2026-12-25T08:00:00Z"},"b":"2026-12-25T08:00:00Z"}`
	m := newSourceColumns("26.8.1.1", []chtypes.Column{{Name: "j", Type: "JSON(a.t DateTime)"}})
	for read, same := range map[string]bool{
		cell: true,
		`{"a":{"t":"2026-12-25T08:00:00Z"},"b":"2026-12-25 08:00:00"}`:  false,
		`{"a":{"t":"2026-12-25 08:00:00"},"b":"2026-12-25T08:00:00Z"}`:  true, // declared
		`{"a":{"t":"2026-12-25T08:00:00Z"},"c":"2026-12-25T08:00:00Z"}`: false,
		`{"b":"2026-12-25T08:00:00Z"}`:                                  false,
		"":                                                              false, // not read
	} {
		assert.Equal(t, same, m.sameTimes("j", []byte(cell), []byte(read)), read)
	}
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

// TestIngest_VariantOfObjects: an object in a Variant whose members can both take one is
// stored whole when it is not the Tuple's.
func TestIngest_VariantOfObjects(t *testing.T) {
	t.Parallel()
	tests := []struct{ typ, sent string }{
		{"Variant(JSON, Tuple(id UInt64, name String))", `{"id":"a1","name":"x","price":20.0}`},
		{"Variant(Map(String, Dynamic), Tuple(a UInt8))", `{"a":"text","y":2.0}`},
		{"Variant(Array(Map(String, Dynamic)), Tuple(a UInt8))", `[{"a":"text","y":2.0}]`},
		{"JSON(a Variant(JSON, Tuple(b UInt8)))", `{"a":{"b":"text","y":2.0}}`},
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
			if row := b.Rows[0]; assert.True(t, row.Accepted, "%s: %s", tt.typ, row.Message) {
				assert.Equal(t, tt.sent, string(row.Source[columns[i].Name]), tt.typ)
			}
		}
	})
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

// TestTakeOwn_KeptValue: a value that the type is taken to drop, and that the exported
// row has, goes by what ClickHouse reads.
func TestTakeOwn_KeptValue(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "j", Type: "JSON(SKIP gone)", Position: 1}}})
	tbl := tableOf(t, eng, tenant.Default, "src")
	tbl.c.source.tuples["j"] = elementsOf("Tuple(id UInt64)")
	b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(`{"j":{"id":7,"price":20.0}}`+"\n"))
	require.NoError(t, err)
	require.Len(t, b.Rows, 1)
	assert.True(t, b.Rows[0].Declined, "%+v", b.Rows[0])
}

// TestPairLeaves_OneKeyManyTimes: a Map with one key sent many times takes about as long
// as one with as many keys.
func TestPairLeaves_OneKeyManyTimes(t *testing.T) {
	t.Parallel()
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

// TestElementsDiffer: the arrays in which ClickHouse can type an element by the ones
// before it.
func TestElementsDiffer(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]bool{
		`{"a":1,"b":"x","c":true}`: false, `[1,2.5,3]`: false, `["x","]"]`: false, `[true,false]`: false, `{"a":[1],"b":["x"]}`: false, `[]`: false, `"[1,\"x\"]"`: false,
		`{"a":[{"b":1}]}`: false, `[[1]]`: false, `[[1],[2]]`: false, `[123456789012345678]`: false,
		`{"items":[{"sku":"a","qty":1,"price":9.5},{"sku":"b","qty":2,"price":4,"off":null}]}`: false,
		`[{"at":"2026-01-01 00:00:00"},{"at":"2026-12-31 10:20:30"}]`:                          false,
		`[{"at":"monday 2026"},{"at":"room 2026"}]`:                                            true,
		`[{"at":"2026-01-01"},{"at":"2026-01-01 00:00:00"}]`:                                   true,
		`[{"at":"1920-01-01 00:00:00"},{"at":"2026-01-01 00:00:00"}]`:                          true,
		`["x",1]`: false, `{"a":[1,true]}`: false, `[null,1]`: false, `[1,"x",2,"y"]`: false, `[1.5,"x",true]`: false, `["x","2026-01-01"]`: false, `[1,2.5]`: false,
		`["x","2026-01-01",1]`: true, `["x","2026-01-01",null]`: true, `[1.0,2,"x"]`: true, `[1.0,18446744073709551615,"x"]`: true, `[["x"],["2026-01-01",1]]`: true, `[["2026-01-01"],["x"]]`: true,
		`{"a":["x",1],"b":["x","2026-01-01"]}`: false, `[{"b":[1]},{"b":[]}]`: true, `[{"b":1},{"b":null}]`: false, `[{"b":[1]},{"b":[2.0]}]`: true, `[[1],2]`: true, `[{"a":1},{"a":"x"}]`: true, `[[1],["x"]]`: true, `[{"a.b":1},{"a":{"b":"x"}}]`: true,
		`[1234567890123456789,1]`: false, `[1234567890123456789,1234567890123456780]`: false, `[-9223372036854775809]`: false, `[-9223372036854775809,1]`: true, `["x",1e400]`: true,
		`[{"id":1234567890123456789},{"id":1234567890123456780}]`: false, `[{"id":1234567890123456789},{"id":2.5}]`: true, `[{"id":1234567890123456789},{"id":18446744073709551615}]`: true,
		`[{"lat":52.520006599999994},{"lat":-0.12775829999999998}]`: false, `[1,-1234567890123456789,"x"]`: false, `[18446744073709551615]`: false, `[18446744073709551615,1]`: true, `["x",18446744073709551615]`: true, `[[9007199254740993],[1.5]]`: true, `{"a":[{"b":["x",2.5]}]}`: true,
	} {
		assert.Equal(t, want, elementsDiffer([]byte(text)), text)
	}
	assert.True(t, elementsDiffer([]byte("["+strings.Repeat("1,", maxSourced/2)+"1]")), "too large to take apart")
}

// TestIngest_StoredCheckOutlivesTheFilter: a check's filter can be evicted while the
// records of a window are judged one by one. The ones judged before are still held to
// the check as they will be stored.
func TestIngest_StoredCheckOutlivesTheFilter(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "d", Type: "Dynamic", Position: 2},
		{Name: "j", Type: "JSON", Position: 3},
		{Name: "kind", Type: "String", Position: 4, HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "dynamicType(d)"},
	}})
	tbl, err := eng.Table(tenant.Default, "src")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	body := []byte(`{"id":7,"d":20.0}` + "\n" + `{"id":7,"d":2.5,"j":{"a":[{"b":1},{"b":"x"}]}}` + "\n")
	c, err := newCursor(FormatJSONEachRow, IngestOptions{}, body)
	require.NoError(t, err)
	chk := tbl.checkFilter([]Predicate{{Column: "id", Op: "=", Values: []string{"7"}}, {Column: "kind", Op: "=", Values: []string{"Float64"}}})
	require.NotNil(t, chk.stored)
	res, err := tbl.parse(c, body, tbl.withInference(c.first, false), chk)
	require.NoError(t, err)
	require.NoError(t, chk.filter.Close()) // what an eviction does

	batch := tbl.batch(c, body, res, chk, len(res.Rows))
	assert.Equal(t, []string{ReasonFilter, ReasonDecline}, checkReasons(t, batch))
}

// TestIngest_DateWithoutAYear: ClickHouse takes the current year for one, and a
// row can be stored in the next, so the row keeps the date that was judged.
func TestIngest_DateWithoutAYear(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "v", Type: "Variant(DateTime, String)", Position: 1},
		{Name: "l", Type: "Array(Variant(DateTime64(3), Float64, String, UInt64))", Position: 2},
		{Name: "f", Type: "Variant(String, DateTime64(4))", Position: 3},
		{Name: "j", Type: "JSON(a DateTime64(4))", Position: 4},
		{Name: "m", Type: "Map(DateTime, Dynamic)", Position: 5},
	}})
	const absolute = `"20\d\d-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?Z?"`
	for _, sent := range []string{"Dec 25 08:00:00", "25 Dec 08:00:00", "Dec 25", "08:15:00"} {
		b := ingestSource(t, eng, RoleShape{}, `{"v":"`+sent+`","l":["`+sent+`","x",2.0]}`)
		require.Nil(t, b.Refused, sent)
		stored := string(storedLine(t, b.Columns, b.Rows[0]))
		assert.Regexp(t, `^\[`+absolute+`, ?\[`+absolute+`,"x",2(\.0)?\],`, stored, sent)
	}
	year := strconv.Itoa(time.Now().UTC().Year())
	for _, sent := range []string{"Dec 25 08:00:00." + year, "08:00:00." + year} {
		b := ingestSource(t, eng, RoleShape{}, `{"f":"`+sent+`","j":{"a":"`+sent+`","b":2.0},"m":{"`+sent[:len(sent)-5]+`":`+year+`}}`)
		require.Nil(t, b.Refused, sent)
		stored := string(storedLine(t, b.Columns, b.Rows[0]))
		assert.Regexp(t, absolute+`, ?\{"a":`+absolute+`,"b":2\.0\}, ?\{`+absolute+`:`+year+`\}\]$`, stored, sent)
	}
}

// TestIngest_NumberForATimeIsStoredAsTheTime: a number sent for a time travels
// as the time it was judged as, so no setting of the INSERT's user makes it
// another one, past a check that the record has passed.
func TestIngest_NumberForATimeIsStoredAsTheTime(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "at", Type: "DateTime64(3)", Position: 1},
		{Name: "v", Type: "Variant(DateTime64(3))", Position: 2},
		{Name: "j", Type: "JSON(at DateTime64(3))", Position: 3},
	}})
	tbl := tableOf(t, eng, tenant.Default, "src")
	raw, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
	raw["input_format_read_datetime_number_as_raw_value"] = "1"
	for _, sent := range []string{"20", "20.0", "2e1", "1609459200", "1609459200.5"} {
		for _, column := range []string{"at", "v"} {
			b := ingestSource(t, eng, RoleShape{}, `{"at":`+sent+`,"v":`+sent+`,"j":{"at":`+sent+`,"n":2.0}}`,
				Predicate{Column: column, Op: ">=", Values: []string{"1970-01-01 00:00:20"}})
			require.Nil(t, b.Refused, sent)
			require.Empty(t, b.Declined, "%s %s", column, sent)
			require.Empty(t, b.Rows[0].CheckReason, "%s %s: %s", column, sent, b.Rows[0].Message)
			line := storedLine(t, b.Columns, b.Rows[0])
			assert.NotRegexp(t, `[\[:] ?`+regexp.QuoteMeta(sent)+`[,}\]]`, string(line))
			res, err := exportFrom(tbl.c.schema, chtypes.JSONCompactEachRow, append(line, '\n'), tbl.withInference(raw, false), nil, nil)
			require.NoError(t, err)
			require.Equal(t, chtypes.Accepted, res.Outcome, res.ErrMsg)
			assert.JSONEq(t, string(b.Rows[0].Line), string(span(res, 0)), "%s %s", column, sent)
		}
	}
}

// TestIngest_RoundedNumberKeepsItsType: a number that a type of the column
// rounds to a whole one is stored as the type it was judged as. ClickHouse
// writes it with no fraction, which reads back as an integer.
func TestIngest_RoundedNumberKeepsItsType(t *testing.T) {
	t.Parallel()
	native := func(tbl *Table, format Format, line string) string {
		res, err := tbl.c.schema.Insert(format, []byte(line+"\n"), chtypes.Native, chtypes.WithSettings(InsertSettings()))
		require.NoError(t, err)
		require.Equal(t, chtypes.Accepted, res.Outcome, res.ErrMsg)
		return string(res.Output)
	}
	for _, tt := range []struct{ typ, sent string }{
		{"Variant(Decimal(10, 2), Int64)", `20.001`},
		{"Variant(Float32, Int64)", `16777217.5`},
		{"Variant(Float32, Int64)", `0.99999999999`},
		{"Variant(BFloat16, Int64)", `2049.5`},
		{"Variant(BFloat16, Int64)", `20.001`},
		{"Variant(Date, Float32, Int64)", `-6076059.9999999e0`},
		{"Array(Variant(Decimal(10, 2), Int64))", `[1, 20.001, 3.5]`},
		{"Variant(Tuple(a Float32), Int64)", `{"a": 10.99999999999999}`},
		{"JSON(a Variant(Float32, Int64))", `{"a": 24.00000000000001, "b": 7}`},
	} {
		t.Run(tt.typ+" "+tt.sent, func(t *testing.T) {
			t.Parallel()
			eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "v", Type: tt.typ, Position: 1}}})
			record := `{"v":` + tt.sent + `}`
			b := ingestSource(t, eng, RoleShape{}, record)
			require.Nil(t, b.Refused)
			require.NotNil(t, b.Rows[0].Source)
			tbl := tableOf(t, eng, tenant.Default, "src")
			judged := native(tbl, FormatJSONEachRow, record)
			assert.Equal(t, judged, native(tbl, chtypes.JSONCompactEachRow, string(storedLine(t, b.Columns, b.Rows[0]))))
			if !strings.Contains(tt.typ, "Tuple") { // which no integer reads as
				assert.NotEqual(t, judged, native(tbl, chtypes.JSONCompactEachRow, string(b.Rows[0].Line)), "the exported row alone stores another type")
			}
		})
	}
}

// TestIngest_CheckHoldsForTheStoredRow: a check on a value the INSERT can store
// as another one is asked of the record and of the row as it can be stored,
// with the client's own numbers and without them, and a record must pass each.
func TestIngest_CheckHoldsForTheStoredRow(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "v", Type: "Variant(Float64, String, UInt64)", Position: 2},
		{Name: "d", Type: "Dynamic", Position: 3},
		{Name: "far", Type: "DateTime64(3, 'America/New_York')", Position: 4},
		{Name: "kind", Type: "String", Position: 5, HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "dynamicType(d)"},
		{Name: "n", Type: "Variant(Float64, UInt64)", Position: 6},
	}})
	kind := func(is string) Predicate { return Predicate{Column: "kind", Op: "=", Values: []string{is}} }
	tests := []struct {
		name   string
		format Format
		body   string
		check  []Predicate
		want   string // the CheckReason
	}{
		{"only with its own number", FormatJSONEachRow, `{"d":20.0}`, []Predicate{kind("Float64")}, ReasonFilter},
		{"only with its own number, by value", FormatJSONEachRow, `{"n":20.0}`, []Predicate{{Column: "n", Op: "in", Values: []string{"20"}}}, ReasonFilter},
		{"only without its own number", FormatJSONEachRow, `{"d":20.0}`, []Predicate{kind("Int64")}, ReasonFilter},
		{"with its own number and without", FormatJSONEachRow, `{"d":20.0,"n":20.0}`, []Predicate{{Column: "n", Op: ">", Values: []string{"7"}}}, ""},
		{"beside a number in a column of no check", FormatJSONEachRow, `{"id":7,"d":20.0}`, []Predicate{{Column: "id", Op: "=", Values: []string{"7"}}}, ""},
		{"as judged, not as stored", FormatCSVWithNames, "d\n20.0\n", []Predicate{kind("Float64")}, ReasonFilter},
		{"as stored, not as judged", FormatCSVWithNames, "d\n20.0\n", []Predicate{kind("Int64")}, ReasonFilter},
		{"neither", FormatJSONEachRow, `{"d":20}`, []Predicate{kind("String")}, ReasonFilter},
		{"both", FormatCSVWithNames, "d\n20\n", []Predicate{kind("Int64")}, ""},
		{"beside a check no INSERT can change", FormatCSVWithNames, "id,d\n7,20.0\n", []Predicate{{Column: "id", Op: "=", Values: []string{"7"}}, kind("Float64")}, ReasonFilter},
		{"a time the column's end moves", FormatJSONEachRow, `{"far":"9999-12-31 23:59:59"}`, []Predicate{{Column: "far", Op: ">=", Values: []string{"9999-12-31 23:00:00"}}}, ReasonFilter},
		{"a time inside the range", FormatJSONEachRow, `{"far":"2026-12-31 23:59:59"}`, []Predicate{{Column: "far", Op: ">=", Values: []string{"2026-12-31 23:00:00"}}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, tt.format, IngestOptions{}, []byte(tt.body), tt.check...)
			require.NoError(t, err)
			require.Nil(t, b.Refused)
			require.Empty(t, b.Declined)
			require.Len(t, b.Rows, 1)
			r := b.Rows[0]
			assert.True(t, r.Accepted)
			assert.Equal(t, tt.want, r.CheckReason, r.Message)
			assert.Equal(t, tt.want == "", r.Line != nil)
			assert.Equal(t, tt.want == "" && strings.Contains(tt.body, `:20.0`), r.Source != nil)
		})
	}
}

// TestIngest_SourceNeverHoldsWhatWaveHouseSets: a column the role's check
// fills, one the role may not write and one its DEFAULT fills keep the
// exported cell, so no client text gets past a rule.
func TestIngest_SourceNeverHoldsWhatWaveHouseSets(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	check := Predicate{Column: "v", Op: "=", Values: []string{"20"}}
	shape := RoleShape{Columns: []string{"a", "d", "v"}, Defaults: map[string]string{"v": "20"}}

	b := ingestSource(t, eng, shape, `{"d":3.0}`+"\n"+`{"d":3.0,"v":20.0}`+"\n"+`{"d":3.0,"v":7.0}`, check)
	require.Nil(t, b.Refused)
	assert.Equal(t, `{"d":3.0}`, sourceText(t, b.Rows[0]), "the claim filled v, and a DEFAULT dd")
	for _, r := range b.Rows[1:] {
		assert.NotContains(t, sourceText(t, r), `"v"`, "a column the check fills is never the client's text")
	}
	assert.Empty(t, b.Rows[2].Line)
	assert.Empty(t, sourceText(t, b.Rows[2]), "a refused row carries nothing")

	refused := ingestSource(t, eng, shape, `{"d":3.0,"j":{"p":2.0}}`)
	require.NotNil(t, refused.Refused)
	assert.Equal(t, 117, refused.Refused.Code, "a column the role may not write")
}

// TestIngest_RepeatedOrMisspelledName: ClickHouse refuses a record that names a
// column twice, however the names are written.
func TestIngest_RepeatedOrMisspelledName(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	const all = `"a":"","j":{},"v":1,"l":[],"f":0,"dd":1,"z":""`
	for _, record := range []string{
		`{"d":20.0,"d":5.0}`, `{"d":20.0,"D":5.0}`, `{"d":20.0,"\u0064":5.0}`,
		`{"d":20.0,` + all + `,"d":5.0}`, `{"d":20.0,` + all + `,"a":"x"}`,
	} {
		b := ingestSource(t, eng, RoleShape{}, record)
		require.NotNil(t, b.Refused, record)
		assert.Equal(t, 117, b.Refused.Code, record)
	}
}

// TestRecordFields: each field of a record is cut out as ClickHouse's reader ends it, and
// what one of them holds takes nothing from the others.
func TestRecordFields(t *testing.T) {
	t.Parallel()
	const none = "none"
	for _, tt := range []struct{ record, d, e string }{
		{`{"d":20.0,"e":[1.0, 2]}`, `20.0`, `[1.0, 2]`},
		{" {\r\n\"d\" : 20.0 ,\t\"e\"\n:\n{\"a\": \"}\"} \n} , ", `20.0`, `{"a": "}"}`},
		{`{"other":"],}","d":"a\"},{\"b\\\\","e":"\\"}`, `"a\"},{\"b\\\\"`, `"\\"`},
		{`{"\u0064":20.0}`, `20.0`, none},
		// What is not JSON, in the field itself or beside it.
		{"{\"other\":\"x\ty\",\"d\":20.0}", `20.0`, none},
		{"{\"d\":20.0,\"e\":[\"x\ty\n\x01\"\n,\t{\"a\rb\":1}]}", `20.0`, "[\"x\\ty\\n\\u0001\"\n,\t{\"a\\rb\":1}]"},
		{`{"d":-inf,"e":20.0}`, `!-inf`, `20.0`},
		{`{"other":"it\'s","d":20.0,"e":"it\'s"}`, `20.0`, `!"it\'s"`},
		{`{"d":20.,"e":+1}`, `!20.`, `!+1`},
		{`{"d":,"e":[1.0,]}`, `!`, `![1.0,]`},
		// The column's DEFAULT, or a NULL.
		{`{"d":null,"e": null }`, none, none},
		{`{"d":"null","e":[null]}`, `"null"`, `[null]`},
	} {
		want := map[string]clientText{}
		for name, text := range map[string]string{"d": tt.d, "e": tt.e} {
			if text, loose := strings.CutPrefix(text, "!"); text != none {
				want[name] = clientText{text: json.RawMessage(text), json: !loose}
			}
		}
		assert.Equal(t, want, recordFields([]byte(tt.record), map[string]bool{"d": true, "e": true}), tt.record)
	}
	for _, record := range []string{`{"d":2.0`, `[2.0]`, `"d"`, ``, `{'d':2.0}`, `{"d"`, `{"d" 2.0}`, `{"d`, `{"d\`, `{"other":'"',"d":20.0}`, `{"it\'s":1,"d":2.0}`, `{"d":20.0,"d":20.0}`, `{"d":20.0,"a":1,"\u0064":5.0}`, `{"d":null,"d":20.0}`} {
		assert.Nil(t, recordFields([]byte(record), map[string]bool{"d": true}), record)
	}
}

// storedLine is the line the worker inserts for r (ingest.EventMessage).
func storedLine(t testing.TB, columns []string, r RowVerdict) []byte {
	t.Helper()
	var cells []json.RawMessage
	require.NoError(t, json.Unmarshal(r.Line, &cells))
	for i, name := range columns {
		if sent, ok := r.Source[name]; ok {
			cells[i] = sent
		}
	}
	line, err := EncodeCells(cells)
	require.NoError(t, err)
	return line
}

// requireOneRow holds line, as the worker's INSERT names it, to one record that
// ClickHouse reads as exported. A cell of Source also has the types of the
// record's own, the one that was judged, which exported does not show (the float
// 20.0 and the integer 20 are both 20 there) and the Native bytes do.
func requireOneRow(t testing.TB, eng *Engine, columns []string, record []byte, r RowVerdict) {
	t.Helper()
	line := storedLine(t, columns, r)
	require.Equal(t, 1, bytes.Count(append(line, '\n'), []byte("\n")))
	tbl, err := eng.Table(tenant.Default, "src")
	require.NoError(t, err)
	defer tbl.Release()
	settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
	res, err := exportFrom(tbl.c.schema, chtypes.JSONCompactEachRow, append(line, '\n'), tbl.withInference(settings, false), []chtypes.RowsOption{chtypes.WithColumns(columns)}, nil)
	require.NoError(t, err)
	require.Equal(t, chtypes.Accepted, res.Outcome, res.ErrMsg)
	require.Len(t, res.Rows, 1)
	exported, _ := literalKeys(span(res, 0), 0, nil)
	require.Equal(t, string(r.Line), string(exported))
	native := func(format chtypes.Format, column, body string) []byte {
		stored, err := tbl.c.schema.Insert(format, []byte(body), chtypes.Native, chtypes.WithSettings(InsertSettings()), chtypes.WithColumns([]string{column}))
		require.NoError(t, err)
		require.Equal(t, chtypes.Accepted, stored.Outcome, stored.ErrMsg)
		return stored.Output
	}
	record, _ = literalKeys(record, 1, tbl.c.keyed)
	fields := recordFields(record, tbl.c.source.texts)
	for name, sent := range r.Source {
		require.Equal(t, native(chtypes.JSONEachRow, name, `{"`+name+`":`+string(fields[name].text)+`}`), native(chtypes.JSONCompactEachRow, name, `[`+string(sent)+`]`),
			"%s: %s stored as %s", name, record, line)
	}
}

// hostileCells try to end their cell, the row or the statement early.
var hostileCells = []string{
	`{"<b>&":100,"n":2.0," ":3}`,
	`{"p":2.0,"q":"\"],[\"x\",{}"}`,
	`{"p":2.0,"q":"\\\"]\n[\"evil\"]"}`,
	`{"p":2.0,"]":{"}":["[",{"\\":"\\\\"}]}}`,
	`{"p":2.0,"q":"\u0022,\u005d,\u000a,\u2028"}`,
	`{"p":2.0,"q":"<script>&'` + "`" + `"}`,
	"{\"p\":2.0,\"q\":\"\xff\xfe\"}",
	"{\"p\":2.0,\"q\":\"\xed\xa0\x80]\"}",
	"{\"p\":2.0,\"q\":\"\xc3\"}",
	`{"p":2.0,"q":"\ud800"}`,
	"\r\n{\t\"p\" : 2.0 ,\n\"q\":[ [ ] , { } ]}\r\n",
	`{"p":2.0,"q":"` + "\t" + `"}`,
	`{"p":2.0,}`,
	`{"p":2.0}/**/`,
	`{"p":02.0}`,
	`{'p':2.0}`,
	`[2.0,"],["]`,
	`"2.0],["`,
	`2.0`,
	`-0.0`,
	`1e999`,
	`2.`,
	`.5e1`,
	`0x1p4`,
	`+2.0`,
	`nan`,
	`true2.0`,
}

// TestIngest_SourceIsOneCell: whatever a record puts into a source column, the
// row the worker inserts is one record of the values ClickHouse judged, the
// neighbors' included.
func TestIngest_SourceIsOneCell(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	carried := 0
	for i, cell := range hostileCells {
		for _, column := range []string{"j", "d", "v", "l"} {
			record := `{"a":"before","` + column + `":` + cell + `,"z":"after"}`
			b := ingestSource(t, eng, RoleShape{}, record)
			if b.Refused != nil || b.Rows[0].Line == nil {
				continue
			}
			if b.Rows[0].Source != nil {
				carried++
			}
			requireOneRow(t, eng, b.Columns, []byte(record), b.Rows[0])
			assert.True(t, bytes.HasPrefix(b.Rows[0].Line, []byte(`["before", `)) && bytes.HasSuffix(b.Rows[0].Line, []byte(`, "after"]`)), "%d %s: %s", i, column, b.Rows[0].Line)
		}
	}
	assert.GreaterOrEqual(t, carried, 20, "the cells that travel as sent")
}

// TestIngest_SourceAcrossWindows: each record keeps its own text, whichever
// window read it, in an array and in lines, among records with none.
func TestIngest_SourceAcrossWindows(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	var records []string
	for i := range 40 {
		switch i % 3 {
		case 0:
			records = append(records, fmt.Sprintf(`{"a":"%d","d":%d.0}`, i, i+1))
		case 1:
			records = append(records, fmt.Sprintf(`{"a":"%d","d":%d}`, i, i+1))
		default:
			records = append(records, fmt.Sprintf(`{"a":"%d","j":{"n":%d.0,"s":"}]\n{"}}`, i, i+1))
		}
	}
	for name, body := range map[string]string{"lines": strings.Join(records, "\n"), "array": "[" + strings.Join(records, " ,\n") + "]"} {
		for _, window := range []Limits{{}, {Records: 3, Bytes: 1 << 20}} {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{Window: window}, []byte(body))
			require.NoError(t, err)
			require.Len(t, b.Rows, len(records), name)
			for i, r := range b.Rows {
				want := []string{fmt.Sprintf(`{"d":%d.0}`, i+1), "", fmt.Sprintf(`{"j":{"n":%d.0,"s":"}]\n{"}}`, i+1)}[i%3]
				assert.Equal(t, want, sourceText(t, r), "%s record %d", name, i+1)
			}
		}
	}
}

// TestIngest_SourceOfALine: a CSV or TSV line's fields are the client's text too,
// where the INSERT can take them as JSON and reads them as they were judged.
func TestIngest_SourceOfALine(t *testing.T) {
	t.Parallel()
	eng := sourceEngine(t)
	quoted := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	const doc = `{"at":"2021-01-01 00:00:00","n":2.0,"s":"a\tb"}`
	for _, tt := range []struct {
		name   string
		format Format
		body   string
		want   []string
	}{
		{"named", FormatCSVWithNames, "a,j,d\nx," + quoted(doc) + ",20.0\ny,{},20\n", []string{`{"d":20.0,"j":` + doc + `}`, ""}},
		{"in another order", FormatCSVWithNames, "d , \"j\"\r\n 20.0 ," + quoted(doc) + "\r\n", []string{`{"d":20.0,"j":` + doc + `}`}},
		{"a header it finds", FormatCSV, "a,j,d\nx," + quoted(doc) + ",20.0\n", []string{`{"d":20.0,"j":` + doc + `}`}},
		{"no header", FormatCSV, "x," + quoted(doc) + ",20.0,1,[],0,1,z\n", []string{`{"d":20.0,"j":` + doc + `}`}},
		{"tabs", FormatTSVWithNames, "a\tj\td\nx\t" + strings.ReplaceAll(doc, `\`, `\\`) + "\t20.0\n", []string{`{"d":20.0,"j":` + doc + `}`}},
		{"a number in quotes is a text", FormatCSVWithNames, "a,d\nx,\"20\"\ny,\"20.0\"\n", []string{"", ""}},
		{"no JSON", FormatCSVWithNames, "d,l\n2021-01-01,\"[1,'x']\"\n", []string{""}},
	} {
		for _, window := range []Limits{{}, {Records: 1, Bytes: 1 << 20}} {
			b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, tt.format, IngestOptions{Window: window}, []byte(tt.body))
			require.NoError(t, err)
			require.Nil(t, b.Refused, tt.name)
			require.Len(t, b.Rows, len(tt.want), "%s: %s", tt.name, b.Declined)
			for i, r := range b.Rows {
				require.NotNil(t, r.Line, "%s: %s", tt.name, r.Message)
				assert.Equal(t, tt.want[i], sourceText(t, r), "%s record %d", tt.name, i+1)
			}
		}
	}
}

// TestIngest_SourceBesideAnUnreadableRow: a row that ClickHouse cannot read
// back, here for a DEFAULT whose value it writes in a form it does not take,
// takes the text from no other record of its window.
func TestIngest_SourceBesideAnUnreadableRow(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{
		{Name: "d", Type: "Dynamic", Position: 1},
		{Name: "v", Type: "Dynamic", Position: 2, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: `'{"a":{"b":1},"a":2}'::JSON`},
	}})
	for _, unreadable := range []string{"", "1", "111", "1000", "0001", "0110100", "1010101", "1111111"} {
		var body strings.Builder
		for _, x := range unreadable + "0" {
			body.WriteString(map[rune]string{'0': `{"d":20.0,"v":1}`, '1': `{"d":20.0}`}[x] + "\n")
		}
		b := ingestSource(t, eng, RoleShape{}, body.String())
		require.Nil(t, b.Refused, unreadable)
		for i, x := range unreadable + "0" {
			r := b.Rows[i]
			assert.Equal(t, x == '1', r.Declined, "%q record %d", unreadable+"0", i+1)
			if x == '1' {
				assert.Contains(t, r.Message, `column "v" holds a value whose text ClickHouse did not read back`)
				assert.Nil(t, r.Line)
				continue
			}
			require.NotNil(t, r.Line)
			assert.Equal(t, `{"d":20.0}`, sourceText(t, r), "%q record %d", unreadable+"0", i+1)
		}
	}
}

// TestSourceColumns: the columns whose numbers the INSERT can change, the ones
// it can move a time in, and the numbers it changes; 26.3 also misreads floats
// it wrote itself, wherever they are.
func TestSourceColumns(t *testing.T) {
	t.Parallel()
	desc := []chtypes.Column{
		{Name: "j", Type: "JSON(max_dynamic_paths=8, p Float64)"},
		{Name: "d", Type: "Nullable(Dynamic)"},
		{Name: "v", Type: "Array(Variant(Float64, DateTime64(3)))"},
		{Name: "f", Type: "Map(String, Float32)"},
		{Name: "b", Type: "BFloat16"},
		{Name: "s", Type: "String"},
		{Name: "n", Type: "Decimal(9, 4)"},
		{Name: "e", Type: "Enum8('a JSONB' = 1)"},
		{Name: "t", Type: "Nullable(DateTime64(3, 'UTC'))"},
		{Name: "day", Type: "Array(Date32)"},
		{Name: "dt", Type: "DateTime"},
		{Name: "r", Type: "Map(String, Variant(Decimal(10, 2), Int64))"},
	}
	now, old := newSourceColumns("26.8.34.13", desc), newSourceColumns("26.3.60.2", desc)
	assert.Equal(t, map[string]bool{"j": true, "d": true, "v": true, "r": true}, now.texts)
	assert.Equal(t, map[string]bool{"j": true, "d": true, "v": true, "r": true, "f": true, "b": true}, old.texts)
	has := func(m map[string]bool) (names []string) {
		for name, ok := range m {
			if ok {
				names = append(names, name)
			}
		}
		slices.Sort(names)
		return names
	}
	assert.Equal(t, []string{"r", "v"}, has(now.variants))
	assert.Equal(t, []string{"r", "v"}, has(old.variants))
	assert.Empty(t, has(now.dynamics))
	assert.Equal(t, []string{"d"}, has(old.dynamics))
	assert.Equal(t, map[string]bool{"t": true, "day": true}, now.times)
	assert.Equal(t, now.times, old.times)
	assert.Equal(t, []string{"v"}, has(now.clocks))
	assert.Equal(t, &declared{box: '[', each: &declared{either: []*declared{nil, {value: true}}}}, now.places["v"])
	assert.Equal(t, &declared{paths: map[string]*declared{"p": {typed: true, paths: map[string]*declared{}, either: []*declared{nil}}}}, now.places["j"])
	assert.Nil(t, now.places["d"])
	assert.Equal(t, []string{"j"}, has(now.jsons))
}

// FuzzIngestSource is TestIngest_SourceIsOneCell over any record: what the
// worker inserts is one record of the values ClickHouse judged.
func FuzzIngestSource(f *testing.F) {
	for _, cell := range hostileCells {
		f.Add([]byte(`{"a":"before","j":{"p":2.0},"d":` + cell + `,"z":"after"}`))
	}
	eng := sourceEngine(f)
	f.Fuzz(func(t *testing.T, record []byte) {
		b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{}, record)
		if err != nil || b.Refused != nil || len(b.Rows) != 1 {
			return
		}
		if r := b.Rows[0]; r.Line != nil && r.Source != nil {
			requireOneRow(t, eng, b.Columns, record, r)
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
