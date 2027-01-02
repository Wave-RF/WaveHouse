//go:build integration

package typelayer

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// storedTypes are column types whose stored value can depend on the text that
// the INSERT reads, or on a setting of its reader.
var storedTypes = []string{
	"Dynamic", "Dynamic(max_types=1)", "Array(Dynamic)", "Array(Array(Dynamic))", "Map(String, Dynamic)", "Tuple(a Dynamic, b Int64)", "Tuple(a Dynamic, b String)", "Tuple(Dynamic, Array(Dynamic))",
	"JSON", "JSON(max_dynamic_paths=1)", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_types=1)", "JSON(a Int64)", "JSON(a Float64, b String)", "JSON(a Dynamic)", "JSON(a DateTime64(3))",
	"JSON(a Array(Float64))", "JSON(a Tuple(b Float64, c String))", "JSON(a Map(String, Float64))", "JSON(SKIP a)", "JSON(SKIP REGEXP 'a.*')", "Array(JSON)", "Map(String, JSON)",
	"Variant(Bool, Date, Float64, Int64, String)", "Variant(Float64, String)", "Variant(Float64, UInt64)", "Variant(String, UInt64)", "Variant(JSON, String)", "Variant(JSON, UInt64)",
	"Variant(Array(Float64), Array(String), String)", "Variant(Array(Dynamic), String)", "Variant(Array(Float64), Array(UInt64))", "Variant(Map(String, UInt64), String)", "Variant(Map(String, Float64), UInt64)",
	"Variant(Map(String, Array(Float64)), UInt64)", "Variant(Tuple(a Int64, b Int64), String)", "Variant(Tuple(a Float64, b Int64), Int64)", "Variant(Tuple(Int64, Float64), String)", "Variant(Array(Tuple(a Int64, b String)), String)",
	"Variant(Date, DateTime64(3), String)", "Variant(DateTime, String)", "Variant(DateTime64(3), UInt64)", "Variant(Date32, UInt64)", "Variant(Decimal(18, 2), String)", "Variant(Bool, String)", "Variant(IPv4, String, UUID)",
	"Variant(Enum8('a' = 1, 'b' = 2), String)", "Variant(Int8, String, UInt8)", "Variant(Float32, LowCardinality(String))", "Variant(Float32, Int64)", "Variant(BFloat16, Int64)", "Variant(Decimal(10, 2), Int64)", "Array(Variant(String, UInt64))", "Array(Variant(Float64, UInt64))", "Map(String, Variant(Float64, UInt64))",
	"Date32", "DateTime64(3)", "DateTime64(9)", "Nullable(DateTime64(6))", "Array(DateTime64(3))", "Tuple(a DateTime64(3), b Date32)", "Time", "Time64(3)",
	"Float32", "Float64", "BFloat16", "Array(Float64)", "Tuple(a Float64, b String)", "Map(String, Float64)",
	"JSON(`a.b` Float64)", "JSON(a Variant(Float64, String))", "JSON(a Float64)", "JSON(a String)", "JSON(a Array(Dynamic))", "JSON(a JSON)", "JSON(a Bool)", "JSON(a UInt64, `a.b` String)",
	"Variant(Bool, Float64)", "Variant(Date, DateTime64(3), Float64, String)", "Variant(IPv6, String)", "Variant(UUID, String)", "Variant(Time, String)", "Variant(FixedString(3), UInt64)",
	"Variant(Array(Bool), Array(Float64))", "Variant(Array(Variant(Float64, String)), UInt64)", "Variant(Bool, UInt8)", "Variant(Float64, Int64, UInt64)", "Variant(Decimal(18, 2), Float64)", "Variant(Int128, UInt256)", "Variant(Int64, UInt64)",
	"Tuple(a Float64, b Dynamic)", "Tuple(a Variant(Float64, UInt64), b JSON)", "Array(Tuple(a Dynamic, b String))", "Array(JSON(a Float64))", "Tuple(a JSON(a Map(String, Float64)), b Int64)",
}

// storedScalars and storedNested are JSON values as clients write them.
var storedScalars = []string{
	`20`, `20.0`, `-0`, `-0.0`, `1e2`, `1e20`, `1e400`, `1.50`, `20.001`, `16777217.5`, `0.1`, `1e-7`, `-1`, `123456789012345678`, `9223372036854775808`, `18446744073709551615`, `18446744073709551616`, `123456789012345678901234567890.0`,
	`1609459200`, `1609459200.5`, `4102444800000`, `true`, `false`,
	`""`, `"x"`, `"20"`, `"20.0"`, `"1e5"`, `"true"`, `"null"`, `"nan"`, `"inf"`, `"0x10"`, `"1_000"`, `"007"`, `" 5"`, `"5 "`, `"a"`, `"1.2.3.4"`, `"61f0c404-5cb3-11e7-907b-a6006ad3dba0"`,
	`"2021-01-01"`, `"2021-01-01 00:00:00"`, `"2021-01-01T00:00:00Z"`, `"2021-01-01T00:00:00.123Z"`, `"2021-01-01 00:00:00.123456789"`, `"2021/01/01"`, `"1609459200"`, `"1609459200.5"`, `"2021-01-01 00:00:00+02:00"`,
	`"9999-12-31"`, `"1900-01-01"`, `"2299-12-31"`, `"2299-12-31 23:59:59"`, `"2149-06-07"`, `"1969-12-31"`, `"12:34:56"`, `"-12:34:56"`, `"Jan 1 2021"`, `"Dec 25 08:00:00"`, `"08:15:00"`,
	`"\u00e9"`, `"a\/b"`, `"\ud83d\ude00"`, `"\u0000"`, `"\ud800"`,
}

var storedNested = []string{
	`[]`, `[1,2]`, `[1.0,2]`, `[1,2.5]`, `[1.0,2.0]`, `[1.0,"x"]`, `[1,"a"]`, `[true,"x"]`, `[true,1]`, `[true,1.0]`, `[true,false]`, `["1","2"]`, `["2021-01-01","2021-01-02"]`, `["2021-01-01","x"]`, `["2021-01-01","2021-01-01 00:00:00"]`, `["Dec 25",2.0]`,
	`[null]`, `[1,null]`, `[null,1.0]`, `[[1],[2.5]]`, `[[1.0],[2]]`, `[[1.0,2],[3.0,"x"]]`, `[[1],["a"]]`, `[[],[1]]`, `[{"a":1},{"b":"x"}]`, `[{"a":1},{"a":"x"}]`, `[{"a":1.0},{"a":2}]`, `[{"a":1.0,"b":"y"}]`, `[{}]`, `[1,[2]]`, `[1.0,[2.0]]`, `[1,{"a":2}]`, `[1.0,{"a":2.0}]`, `["a",[1]]`,
	`{}`, `{"a":1}`, `{"a":1.0}`, `{"a":1.0,"b":2}`, `{"a":1,"b":2}`, `{"a":1,"b":2,"c":3}`, `{"b":2}`, `{"b":2.0,"a":1.0}`, `{"a":"x"}`, `{"a":"20"}`, `{"a":"20.0","b":1.0}`, `{"a":true}`, `{"a":null}`, `{"a":null,"b":1}`, `{"a":null,"b":1.0}`,
	`{"a":[]}`, `{"a":[1,2.0]}`, `{"a":[1.0,2.0]}`, `{"a":[1.0,"x"]}`, `{"a":[true,"x"]}`, `{"a":[1,"x"]}`, `{"a":[null,1]}`, `{"a":[null,1.0]}`, `{"a":{"b":1.0}}`, `{"a":{"b":1.0,"c":"x"}}`, `{"a":{"b":{"c":{"d":{"e":1.0}}}}}`, `{"a.b":1.0}`, `{"a.b":1.0,"c":{"d":2.0}}`,
	`{"a":1,"a":2}`, `{"a":1,"a":{"b":2}}`, `{"a":{"b":2},"a":1}`, `{"a":"2021-01-01"}`, `{"a":"2021-01-01 00:00:00"}`, `{"a":"2021-01-01T00:00:00.5Z"}`, `{"a":"9999-12-31"}`, `{"a":"Dec 25 08:00:00","n":2.0}`, `{"a":1e20}`, `{"a":18446744073709551616}`, `{"a":1e400}`, `{"a":-0.0}`,
	`{"a":[{"b":1},{"b":"x"}]}`, `{"a":[{"b":1.0},{"c":2}]}`, `{"a":[{"b":1.0},{"b":2.0}]}`, `{"a":[[1],[2.5]]}`, `{"a":[[1.0],[2]]}`, `{"":1}`, `{"":1.0}`, `{"a":{}}`, `{"a":1,"z":{"y":1.0}}`, `{"A":1.0}`, `{"a b":1.0,"c":[1.0]}`, `{"p":1.0,"b":[true,"x"]}`, `{"a":"","b":""}`, `{"b":"y","a":2.0}`,
	`{"a":{"a.b":1.0}}`, `{"a":{"a.b":1.0},"b":2,"c":1}`, `{"k1":1,"k2":2.0,"k3":"3"}`, `{"a":"nan"}`, `{"a":"1.0"}`, `{"a":true,"b":false}`, `{"a":"\u0000"}`, `{"a":"a\/b"}`,
	strings.Repeat("[", 40) + "1.0" + strings.Repeat("]", 40), strings.Repeat(`{"a":`, 40) + "1.0" + strings.Repeat("}", 40), `"` + strings.Repeat("x", 3000) + `"`, `{"a":"` + strings.Repeat("y", 3000) + `","b":1.0}`,
}

// unpinnedSettings can make the INSERT store another type or refuse a row, and
// are not pinned (InsertSettings), each for its reason.
var unpinnedSettings = map[string]string{
	"precise_float_parsing":                          "26.3 has another default; configuration.mdx names it",
	"input_format_json_max_object_size":              "refuses a row larger than it",
	"min_chunk_bytes_for_parallel_parsing":           "refuses a row larger than it, and sets which rows are read as one block",
	"input_format_max_block_size_bytes":              "sets which rows are read as one block",
	"max_dynamic_subcolumns_in_json_type_parsing":    "sets where a JSON column keeps a path",
	"max_insert_block_size":                          "sets which rows are read as one block",
	"max_insert_block_size_bytes":                    "sets which rows are read as one block",
	"input_format_max_block_wait_ms":                 "refused on a synchronous INSERT",
	"json_type_escape_dots_in_keys":                  "sets how a JSON column names a path; configuration.mdx names it",
	"input_format_read_datetime_number_as_raw_value": "26.3 does not know it; configuration.mdx names it",
}

// idlePins are the pins that change nothing in the INSERT, on line or on every one, for
// the reason given.
var idlePins = map[string]struct{ line, why string }{
	"allow_special_bool_values_inside_variant":             {"26.3", "it reads the special values whatever this is"},
	"input_format_json_ignore_unknown_keys_in_named_tuple": {"", "the text sent has no such key, only the client's has"},
}

func idlePin(name string) string {
	if pin := idlePins[name]; pin.line == "" || pin.line == chversion.Line(chversion.Test) {
		return pin.why
	}
	return ""
}

// storedTable is a table with a column c<i> of each of storedTypes, and the
// rows that hold every value of theirs that chtypes accepts, as the worker
// inserts them.
type storedTable struct {
	ch    *zonedCH
	tbl   *Table
	sent  [][]string // by column, the values it accepts
	lines []string   // row r holds value r of each column, null past a column's last
	own   []string   // the same rows as clients would send them
}

// settings are the ones that an INSERT of the worker is read under.
func (st *storedTable) settings() map[string]string {
	return st.tbl.withInference(InsertSettings(), true)
}

// suspiciousTypes lets a CREATE TABLE use every one of the storedTypes.
var suspiciousTypes = map[string]string{"allow_suspicious_variant_types": "1", "allow_suspicious_low_cardinality_types": "1", "enable_time_time64_type": "1", "allow_experimental_bfloat16_type": "1"}

func newStoredTable(t *testing.T, asText bool) *storedTable {
	t.Helper()
	ch := startZonedClickHouse(t, "UTC")
	var columns []string
	for i, typ := range storedTypes {
		columns = append(columns, fmt.Sprintf("c%d %s", i, typ))
	}
	// Some of its times are past a Date's range.
	columns = append(columns, fmt.Sprintf("day Date MATERIALIZED toDate(c%d)", slices.Index(storedTypes, "DateTime64(3)")))
	for _, name := range []string{"stored", "streamed", "direct"} {
		ch.do("CREATE TABLE "+name+" (r UInt32, "+strings.Join(columns, ", ")+") ENGINE = Memory", suspiciousTypes, nil)
	}
	eng, schema := testEngine(t), ch.schema("stored")
	schema.ObjectsAsText = asText
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", []*discovery.TableSchema{schema})
	st := &storedTable{ch: ch, tbl: tableOf(t, eng, tenant.Default, "stored"), sent: make([][]string, len(storedTypes))}

	stored := make([][]string, len(storedTypes))
	t.Run("judged", func(t *testing.T) {
		for i, typ := range storedTypes {
			t.Run(typ, func(t *testing.T) {
				t.Parallel()
				for _, value := range slices.Concat(storedScalars, storedNested) {
					b, err := st.tbl.Ingest(FormatJSONEachRow, fmt.Appendf(nil, `{"c%d":%s}`, i, value))
					require.NoError(t, err)
					if b.Refused != nil || b.Declined != "" || b.Rows[0].Line == nil {
						continue
					}
					var cells []json.RawMessage
					require.NoError(t, json.Unmarshal(storedLine(t, b.Columns, b.Rows[0]), &cells))
					line := fmt.Appendf(nil, `[%s]`, cells[i+1])
					res, err := st.tbl.c.schema.Rows(chtypes.JSONCompactEachRow, append(line, '\n'), chtypes.WithSettings(st.settings()), chtypes.WithColumns([]string{fmt.Sprintf("c%d", i)}))
					require.NoError(t, err)
					require.Equal(t, chtypes.Accepted, res.Outcome, "%.80s: accepted, but ClickHouse cannot read the row it was to store: %s", value, res.ErrMsg)
					st.sent[i], stored[i] = append(st.sent[i], value), append(stored[i], string(cells[i+1]))
				}
			})
		}
	})
	require.False(t, t.Failed())
	st.lines = rowsOf(stored)
	for r := range st.lines {
		row := []string{fmt.Sprintf(`"r":%d`, r)}
		for i, sent := range st.sent {
			if r < len(sent) {
				row = append(row, fmt.Sprintf(`"c%d":%s`, i, sent[r]))
			} else {
				row = append(row, fmt.Sprintf(`"c%d":null`, i))
			}
		}
		st.own = append(st.own, "{"+strings.Join(row, ",")+"}")
	}
	return st
}

// rowsOf is the JSONCompactEachRow rows of columns' values.
func rowsOf(columns [][]string) []string {
	var rows []string
	for r := range slices.MaxFunc(columns, func(a, b []string) int { return len(a) - len(b) }) {
		row := []string{fmt.Sprint(r)}
		for _, values := range columns {
			if r < len(values) {
				row = append(row, values[r])
			} else {
				row = append(row, "null")
			}
		}
		rows = append(rows, "["+strings.Join(row, ",")+"]")
	}
	return rows
}

// insert empties table and appends body to it.
func (st *storedTable) insert(t *testing.T, table, format, body string, changed map[string]string) (refused string) {
	t.Helper()
	st.ch.do("TRUNCATE TABLE "+table, nil, nil)
	return st.append(t, table, format, body, changed)
}

// append inserts body, in format, into table under the worker's settings with
// changed on top. A refusal's text is returned.
func (st *storedTable) append(t *testing.T, table, format, body string, changed map[string]string) (refused string) {
	t.Helper()
	q := url.Values{"query": {"INSERT INTO " + table + " FORMAT " + format}}
	for _, settings := range []map[string]string{st.settings(), changed} {
		for name, value := range settings {
			q.Set(name, value)
		}
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, st.ch.url+"/?"+q.Encode(), strings.NewReader(body))
	require.NoError(t, err)
	req.SetBasicAuth("default", "test")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	text, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	if resp.StatusCode != http.StatusOK {
		return string(text)
	}
	return ""
}

// timeTypes are the storedTypes of times alone. A number past a type's range is
// stored as it is or as the range's end, which are one time to every query.
var timeTypes = regexp.MustCompile(`^(Nullable\(|Array\(|Tuple\(a |Variant\(Date, )?(Date32|DateTime64|Time)`)

// contents is every cell of table by row and column, in the binary form that
// names the type of a Dynamic, Variant or JSON value, or as text (timeTypes).
func (st *storedTable) contents(t *testing.T, table string) [][]string {
	t.Helper()
	shown := make([]string, len(storedTypes))
	for i, typ := range storedTypes {
		switch column := fmt.Sprintf("c%d", i); {
		case !timeTypes.MatchString(typ):
			shown[i] = "hex(formatRow('RowBinary', " + column + "))"
		case strings.HasPrefix(typ, "Variant"):
			shown[i] = "concat(toString(variantType(" + column + ")), formatRow('JSONCompactEachRow', " + column + "))"
		default:
			shown[i] = "formatRow('JSONCompactEachRow', " + column + ")"
		}
	}
	var rows [][]string
	for line := range strings.Lines(st.ch.do("SELECT ["+strings.Join(shown, ", ")+"] FROM "+table+" ORDER BY r FORMAT JSONEachRow SETTINGS output_format_json_named_tuples_as_objects = 0", nil, nil)) {
		var row map[string][]string
		require.NoError(t, json.Unmarshal([]byte(line), &row))
		for _, cells := range row {
			rows = append(rows, cells)
		}
	}
	return rows
}

// differences names each cell that got holds as something else than want.
func (st *storedTable) differences(t *testing.T, want, got [][]string) (out []string) {
	t.Helper()
	if len(want) != len(got) {
		return []string{fmt.Sprintf("%d rows, not %d", len(got), len(want))}
	}
	for i, typ := range storedTypes {
		for r, sent := range st.sent[i] {
			if w, g := want[r][i], got[r][i]; w != g && (!strings.Contains(typ, "JSON") || !sameBytes(t, w, g)) {
				out = append(out, fmt.Sprintf("%s: %.80s", typ, sent))
			}
		}
	}
	return out
}

// sameBytes reports whether a and b, in hex, are the same but for their order:
// the binary form of a JSON value has its paths in any order.
func sameBytes(t *testing.T, a, b string) bool {
	t.Helper()
	x, err := hex.DecodeString(a)
	require.NoError(t, err)
	y, err := hex.DecodeString(b)
	require.NoError(t, err)
	slices.Sort(x)
	slices.Sort(y)
	return bytes.Equal(x, y)
}

// otherValues are values of setting that differ from the server's own.
func (st *storedTable) otherValues(t *testing.T, name, kind, value string) []string {
	t.Helper()
	if kind == "Bool" {
		return []string{map[string]string{"0": "1", "1": "0"}[value]}
	}
	var out []string
	refusal := st.insert(t, "direct", "JSONCompactEachRow", "", map[string]string{name: "zzz"})
	if refusal == "" {
		return []string{"zzz", "c0 String"}
	}
	if list := regexp.MustCompile(`(?i)(?:must be one of|possible values:?) ?\[?([^\]\n]*)`).FindStringSubmatch(refusal); list != nil && strings.Contains(list[1], "'") {
		for _, m := range regexp.MustCompile(`'([^']*)'`).FindAllStringSubmatch(list[1], -1) {
			out = append(out, m[1])
		}
	} else {
		out = []string{"0", "1", "2", "1000000"}
	}
	return slices.DeleteFunc(out, func(v string) bool { return v == value })
}

// TestIntegration_StoredAsJudged: ClickHouse stores in each cell the type and
// value that chtypes reads in the line the worker inserts, which is what the
// stream's filters and the second reading of an insert check are answered on,
// and no setting of a user's profile makes it another. A setting that does is
// pinned (InsertSettings), and each pin is shown to matter.
func TestIntegration_StoredAsJudged(t *testing.T) { //nolint:tparallel // its subtests use one set of tables in turn
	t.Parallel()
	st, body, stored := storedAsJudged(t, false)
	t.Run("settings", func(t *testing.T) { st.checkSettings(t, body, stored) })
	st.checkBlocks(t, body, stored)
}

// TestIntegration_StoredAsJudged_ObjectsAsText: the same with the server's own setting for
// an object without a declared type at its other value.
func TestIntegration_StoredAsJudged_ObjectsAsText(t *testing.T) {
	t.Parallel()
	storedAsJudged(t, true)
}

func storedAsJudged(t *testing.T, asText bool) (st *storedTable, body string, stored [][]string) {
	t.Helper()
	st = newStoredTable(t, asText)
	body = strings.Join(st.lines, "\n")
	require.Empty(t, st.insert(t, "stored", "JSONCompactEachRow", body, nil))
	stored = st.contents(t, "stored")

	// One row at a time, as the stream reads them.
	st.ch.do("TRUNCATE TABLE direct", nil, nil)
	st.ch.do("TRUNCATE TABLE streamed", nil, nil)
	for _, line := range st.lines {
		streamed, err := st.tbl.c.schema.Insert(chtypes.JSONCompactEachRow, []byte(line), chtypes.Native, chtypes.WithSettings(st.settings()))
		require.NoError(t, err)
		require.Equal(t, chtypes.Accepted, streamed.Outcome, streamed.ErrMsg)
		require.Empty(t, st.append(t, "streamed", "Native", string(streamed.Output), nil))
		require.Empty(t, st.append(t, "direct", "JSONCompactEachRow", line, nil))
	}
	alone := st.contents(t, "direct")
	assert.Empty(t, st.differences(t, alone, st.contents(t, "streamed")), "the stream reads another value than is stored")

	st.ch.do("TRUNCATE TABLE direct", nil, nil)
	for _, row := range st.own {
		require.Empty(t, st.append(t, "direct", "JSONEachRow", row, nil))
	}
	assert.Empty(t, st.differences(t, st.contents(t, "direct"), alone), "stored otherwise than the client's own row alone")

	return st, body, stored
}

// checkSettings inserts body once for each other value of each setting of the
// reader, a few at a time, each into a table of its own.
func (st *storedTable) checkSettings(t *testing.T, body string, stored [][]string) {
	t.Helper()
	tables := make(chan string, 4)
	for i := range cap(tables) {
		table := fmt.Sprintf("changed%d", i)
		st.ch.do("CREATE TABLE "+table+" AS stored ENGINE = Memory", suspiciousTypes, nil)
		tables <- table
	}
	changes := func(t *testing.T, name, value string) string {
		t.Helper()
		table := <-tables
		defer func() { tables <- table }()
		if refusal := st.insert(t, table, "JSONCompactEachRow", body, map[string]string{name: value}); refusal != "" {
			return refusal
		}
		return strings.Join(st.differences(t, stored, st.contents(t, table)), "\n")
	}
	pins := st.settings()
	for name, value := range inferenceSettings {
		other := "0"
		switch value {
		case "0":
			other = "1"
		case "ignore":
			other = "throw"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			changed, idle := changes(t, name, other), idlePin(name)
			switch {
			case changed == "" && idle == "":
				t.Errorf("%s=%s changes nothing: a pin that is not needed, or a value that is not here", name, other)
			case changed != "" && idle != "":
				t.Errorf("%s=%s was to change nothing (%s)\n%.1500s", name, other, idle, changed)
			}
		})
	}
	// The formats named here are not the INSERT's.
	where := `match(name, '^input_format_|^format_|^type_json_|^schema_inference_|json|infer|dynamic|variant|bool|parsing|date_time_|^cast_|nullable')
		AND NOT match(name, 'format_(csv|tsv|parquet|orc|arrow|avro|protobuf|capn|msgpack|hive|mysql|regexp|template|custom|values|native|binary|xml|bson|npy|geojson|sqlite)|^output_format_')`
	if os.Getenv("WAVEHOUSE_TEST_ALL_SETTINGS") != "" {
		where = `NOT match(name, '^(log_|send_logs|readonly|http_|send_|receive_|connect|interactive|poll|tcp_|wait_|sleep|session_timezone|async_insert|limit$|offset$|trace|opentelemetry|query_profiler|memory_profiler)')`
	}
	settings := st.ch.do("SELECT name, type, value FROM system.settings WHERE NOT is_obsolete AND alias_for = '' AND "+where+" ORDER BY name FORMAT TSV", nil, nil)
	require.NotEmpty(t, settings)
	for line := range strings.Lines(settings) {
		setting := strings.Split(strings.TrimSuffix(line, "\n"), "\t")
		name, kind, value := setting[0], setting[1], setting[2]
		if _, pinned := pins[name]; pinned || unpinnedSettings[name] != "" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, other := range st.otherValues(t, name, kind, value) {
				if changed := changes(t, name, other); changed != "" {
					t.Errorf("%s=%s changes what is stored: pin it or document it\n%.1500s", name, other, changed)
				}
			}
		})
	}
}

// sharedTypes are the storedTypes with a JSON path of no type of its own, which
// ClickHouse takes from all the rows it reads together.
var sharedTypes = []string{
	"JSON", "JSON(max_dynamic_paths=1)", "JSON(max_dynamic_types=1)", "JSON(a Dynamic)", "JSON(a Array(Dynamic))", "JSON(`a.b` Float64)", "Variant(JSON, UInt64)",
}

// checkBlocks: the settings that say which rows of an INSERT ClickHouse reads
// together, or where it keeps a JSON path, are left to the user's profile.
// Whatever they are, every row is stored, and as an INSERT of the clients' own
// rows stores it, beside rows stored under the defaults. Where the setting counts
// bytes, of which the two have not the same, other rows can be read together, so
// there a JSON path that the column gives no type can differ (sharedTypes), and on
// 26.3 an integer past 64 bits in a Dynamic.
func (st *storedTable) checkBlocks(t *testing.T, body string, stored [][]string) {
	t.Helper()
	st.ch.do("CREATE TABLE mixed AS stored ENGINE = Memory", suspiciousTypes, nil)
	// The rows of the second INSERT have numbers of their own: contents sorts by them,
	// and rows of one number come back in any order.
	number := regexp.MustCompile(`(?m)^(\[|\{"r":)(\d+)`)
	renumbered := func(rows string) string {
		return number.ReplaceAllStringFunc(rows, func(start string) string {
			m := number.FindStringSubmatch(start)
			r, err := strconv.Atoi(m[2])
			require.NoError(t, err)
			return m[1] + strconv.Itoa(r+len(stored))
		})
	}
	for _, tt := range []struct {
		name, value string
		bytes       bool // it counts them
	}{
		{name: "max_insert_block_size", value: "1048449"},
		{name: "max_insert_block_size", value: "1"},
		{name: "max_insert_block_size", value: "3"},
		{name: "max_insert_block_size_bytes", value: "1"},
		{name: "min_insert_block_size_rows", value: "1"},
		{name: "min_insert_block_size_bytes", value: "1"},
		{name: "input_format_max_block_size_bytes", value: "1"},
		{name: "input_format_max_block_size_bytes", value: "1000", bytes: true},
		{name: "min_chunk_bytes_for_parallel_parsing", value: "100000", bytes: true},
		{name: "max_dynamic_subcolumns_in_json_type_parsing", value: "0"},
		{name: "max_dynamic_subcolumns_in_json_type_parsing", value: "1"},
	} {
		t.Run(tt.name+"="+tt.value, func(t *testing.T) {
			setting := map[string]string{tt.name: tt.value}
			for _, in := range [][3]string{{"mixed", "JSONCompactEachRow", body}, {"direct", "JSONEachRow", strings.Join(st.own, "\n")}} {
				require.Empty(t, st.insert(t, in[0], in[1], in[2], nil))
				require.Empty(t, st.append(t, in[0], in[1], renumbered(in[2]), setting))
			}
			got, want := st.contents(t, "mixed"), st.contents(t, "direct")
			require.Len(t, got, 2*len(stored))
			require.Len(t, want, 2*len(stored))
			for _, of := range [][2]int{{0, len(stored)}, {len(stored), 2 * len(stored)}} {
				for _, d := range st.differences(t, want[of[0]:of[1]], got[of[0]:of[1]]) {
					typ, value, _ := strings.Cut(d, ": ")
					if tt.bytes && (slices.Contains(sharedTypes, typ) || strings.Contains(value, "18446744073709551616") && chversion.Line(chversion.Test) == "26.3") {
						continue
					}
					t.Errorf("stored otherwise than the client's own row: %s", d)
				}
			}
		})
	}
}
