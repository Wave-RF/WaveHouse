package typelayer

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

func TestPlainExpression(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		expression  string
		plain, text bool // as a number's, and as a text's
	}{
		{"0", true, true},
		{"''", true, true},
		{"'toString(x)'", true, true},
		{"-1.5", true, true},
		{"now()", true, false},
		{"now64(3)", true, false},
		{"generateUUIDv4()", true, false},
		{"toDate(ts)", true, false},
		{"toStartOfHour(`the time`)", true, false},
		{"a + b * 2", true, false},
		{"name", true, false},
		{"lower(name)", true, true},
		{"if(a = 0, name, lower(name))", true, false},
		{"defaultValueOfTypeName('String')", false, false},
		{"hex(sipHash128(`a value`))", true, true},
		{"length(name) > 0 AND (a IN (1, 2))", true, false},
		{"(a, b) IN ((1, 2.5), (-3, NULL)) AND s NOT IN ('a', NULL, 'toString(c)') AND hour > 0", true, false},
		{"s IN ('a', toString(c))", false, false},
		{"s IN (c, 'x')", false, false},
		{"s NOT IN (c)", false, false},
		{"s IN c", false, false},
		{"s IN tuple(c)", false, false},
		{"in(s, (c, 'x'))", false, false},
		{"(s, 1) IN ((c, 1), ('x', 2))", false, false},
		{"(s, 1) IN (('x', 2), (c, 1))", false, false},
		{"s IN ('x', NULL, -1, c)", false, false},
		{"toString(c)", false, false},
		{"lower(toString(c))", false, false},
		{"length(concat(c, 'x'))", false, false},
		{"length(c || 'x')", false, false},
		{"length(c::String)", false, false},
		{"CAST(c, 'String')", false, false},
		{"length(someday(c))", false, false},
	} {
		assert.Equal(t, tt.plain, plainExpression(tt.expression, false), tt.expression)
		assert.Equal(t, tt.text, plainExpression(tt.expression, true), "%s for a String", tt.expression)
	}
}

func TestClausesOf(t *testing.T) {
	t.Parallel()
	for stmt, want := range map[string]string{
		"CREATE TABLE t (a UInt8) ENGINE = MergeTree ORDER BY toString(a) SETTINGS ttl_only_drop_parts = 1":   "",
		"CREATE TABLE t (`CHECK` UInt8 COMMENT 'CHECK (a)') ENGINE = MergeTree ORDER BY a /* TTL a */":        "",
		"CREATE TABLE t (a UInt8, CONSTRAINT k CHECK f(a, 'x)') > 0, b UInt8) ENGINE = MergeTree ORDER BY a":  "CHECK f(a, '') > 0, b UInt8) ENGINE = MergeTree ORDER BY a",
		"CREATE TABLE t (a Date ttl a + toIntervalDay(1)) ENGINE = MergeTree ORDER BY a":                      "ttl a + toIntervalDay(1)) ENGINE = MergeTree ORDER BY a",
		"CREATE TABLE t (a Date, PROJECTION `(p` (SELECT f(a) GROUP BY a)) ENGINE = MergeTree ORDER BY a":     "(SELECT f(a) GROUP BY a)) ENGINE = MergeTree ORDER BY a",
		"CREATE TABLE t (a Date, CONSTRAINT projection CHECK (a > 0) AND f(a)) ENGINE = MergeTree ORDER BY a": "projection CHECK (a > 0) AND f(a)) ENGINE = MergeTree ORDER BY a",
	} {
		assert.Equal(t, want, clausesOf(stmt), stmt)
	}
}

// TestWritesText: whether a table takes a second call is decided by every expression that
// an INSERT computes, and by a String that a JSON declares.
func TestWritesText(t *testing.T) {
	t.Parallel()
	const keys = " ENGINE = MergeTree PARTITION BY toYYYYMM(ts) ORDER BY (a, toStartOfHour(ts))"
	for _, tt := range []struct {
		name, typ, kind, def, rules, keys, ttl string
		want                                   bool
	}{
		{name: "no expression", typ: "JSON(x Int64)"},
		{name: "a String in a JSON", typ: "JSON(x Int64, y Array(String))", want: true},
		{name: "a default", typ: "DateTime64(3)", def: "now64(3)"},
		{name: "a default that writes text", typ: "UInt64", def: "length(toString(ts))", want: true},
		{name: "a String of another type's value", typ: "String", def: "ts", want: true},
		{name: "a JSON of a value", typ: "JSON", def: "ts", want: true},
		{name: "a Dynamic of a value", typ: "Dynamic", def: "ts", want: true},
		{name: "a Variant of a value", typ: "Variant(DateTime, UInt8)", def: "ts", want: true},
		{name: "a default of NULL", typ: "Nullable(String)", def: "NULL"},
		{name: "a default of a list", typ: "UInt64", def: "s IN (ts, 'x')", want: true},
		{name: "a default of a type", typ: "String", def: "defaultValueOfTypeName('Tuple(x DateTime)')", want: true},
		{name: "an EPHEMERAL column without a default", typ: "String", kind: "EPHEMERAL", def: "defaultValueOfTypeName('String')"},
		{name: "an EPHEMERAL column of a type with quotes", typ: `Tuple(x DateTime('UTC'), y String)`, kind: "EPHEMERAL", def: `defaultValueOfTypeName('Tuple(x DateTime(\'UTC\'), y String)')`},
		{name: "an EPHEMERAL column with another type's", typ: "String", kind: "EPHEMERAL", def: "defaultValueOfTypeName('Tuple(x DateTime)')", want: true},
		{name: "an EPHEMERAL column with one", typ: "String", kind: "EPHEMERAL", def: "toString(ts)", want: true},
		{name: "two checks", typ: "UInt64", rules: ", CONSTRAINT `k` CHECK (c > 0) AND (a IN (1, 2)), CONSTRAINT `l` CHECK (c < 9)"},
		{name: "a check and no order", typ: "UInt64", rules: ", CONSTRAINT k CHECK c > 0", keys: " ENGINE = MergeTree ORDER BY tuple()"},
		{name: "a check and every key", typ: "UInt64", rules: ", CONSTRAINT k CHECK c > 0", keys: " ENGINE = ReplicatedReplacingMergeTree('/t', 'r', c) PARTITION BY toMonday(ts) PRIMARY KEY (a, intHash32(c)) ORDER BY (a, intHash32(c), s) SAMPLE BY intHash32(c)"},
		{name: "a check that writes text", typ: "UInt64", rules: ", CONSTRAINT k CHECK toString(ts) != ''", want: true},
		{name: "a check of a list", typ: "Map(String, DateTime)", rules: ", CONSTRAINT k CHECK s IN (c, 'x')", want: true},
		{name: "a check of a path like a text", typ: "JSON", rules: ", CONSTRAINT k CHECK c.x LIKE 'a/%'"},
		{name: "a check of a path and a text", typ: "JSON", rules: ", CONSTRAINT k CHECK c.x = '1.5' OR c.x < s"},
		{name: "the second one", typ: "UInt64", rules: ", CONSTRAINT k CHECK c > 0, CONSTRAINT l CHECK toString(ts) != ''", want: true},
		{name: "after a comma of an array", typ: "UInt64", rules: ", CONSTRAINT k CHECK [a, length(toJSONString(c))] = [1, 8]", want: true},
		{name: "arrays of numbers", typ: "UInt64", rules: ", CONSTRAINT k CHECK [a, length(s)] = [1, 8]"},
		{name: "a comment before the arguments", typ: "UInt64", rules: ", CONSTRAINT k CHECK toString /* it */ (ts) != ''", want: true},
		{name: "a quoted function", typ: "UInt64", rules: ", CONSTRAINT k CHECK “toString”(ts) != ''", want: true},
		{name: "a TTL", typ: "UInt64", ttl: " TTL toDateTime(ts) + toIntervalDay(30) SETTINGS index_granularity = 8192"},
		{name: "a TTL that reads text", typ: "UInt64", ttl: " TTL ts + toIntervalDay(1), parseDateTime(toString(ts)) + toIntervalDay(30)", want: true},
		{name: "a projection in an order", typ: "UInt64", rules: ", PROJECTION p (SELECT * ORDER BY (c, ts)), PROJECTION `q` (SELECT a, s ORDER BY s)"},
		{name: "a projection of sums", typ: "UInt64", rules: ", PROJECTION p (SELECT toStartOfHour(ts) AS hour, count(), sumIf(c, a > 0), uniqExact(s) GROUP BY hour, (a, s))"},
		{name: "a projection of text", typ: "UInt64", rules: ", PROJECTION p (SELECT substring(toString(ts), 1, 10) AS day, count() GROUP BY day)", want: true},
		{name: "a projection with a name for text", typ: "UInt64", rules: ", PROJECTION `p q` (WITH toString(ts) AS day SELECT day, count() GROUP BY day)", want: true},
		{name: "a projection without a query", typ: "UInt64", rules: ", PROJECTION p INDEX toString(ts) TYPE basic", want: true},
		{name: "a projection with a function without brackets", typ: "UInt64", rules: ", PROJECTION p (SELECT * APPLY toString GROUP BY c)", want: true},
		{name: "a check named projection", typ: "UInt64", rules: ", CONSTRAINT projection CHECK (a = 0) AND (toString(ts) != '')", want: true},
		{name: "a check of a column projection", typ: "Map(String, DateTime)", rules: ", CONSTRAINT k CHECK projection IN (c, 'x')", want: true},
		{name: "a TTL of a column projection", typ: "UInt64", ttl: " TTL (projection + toIntervalDay(1)) + toIntervalDay(length(toString(ts)))", want: true},
		{name: "a check that writes text beside a state", typ: "AggregateFunction(uniq, String)", rules: ", CONSTRAINT k CHECK toString(ts) != ''"},
		{name: "a check that writes text beside states in a map", typ: "Map(String, AggregateFunction(sum, UInt64))", rules: ", CONSTRAINT k CHECK toString(ts) != ''"},
		{name: "a check that writes text beside a plain value of a state", typ: "SimpleAggregateFunction(sum, UInt64)", rules: ", CONSTRAINT k CHECK toString(ts) != ''", want: true},
		{name: "a check that writes text beside a name like a state's", typ: "Enum8('AggregateFunction(sum, UInt64)' = 1)", rules: ", CONSTRAINT k CHECK toString(ts) != ''", want: true},
		{name: "a check and a column after it", typ: "UInt64", rules: ", CONSTRAINT k CHECK c > 0, `h` Nullable(String) DEFAULT hex(sipHash128(c))"},
	} {
		stmt := "CREATE TABLE d.t (`a` UInt8, `s` String, `ts` DateTime, `c` " + tt.typ + tt.rules + ")" + cmp.Or(tt.keys, keys) + tt.ttl
		columns := []chtypes.Column{{Name: "a", Type: "UInt8"}, {Name: "s", Type: "String"}, {Name: "ts", Type: "DateTime"}, {Name: "c", Type: tt.typ, DefaultKind: chtypes.DefaultKind(tt.kind), DefaultExpr: tt.def}}
		assert.Equal(t, tt.want, writesText(stmt, columns), tt.name)
	}
}

// exportedColumns hold values that ClickHouse can write in more than one way.
var exportedColumns = []struct{ typ, value string }{
	{"DateTime", `"2021-01-01 00:00:00"`},
	{"Array(DateTime64(3))", `["2021-01-01 00:00:00.5"]`},
	{"Map(String, Float64)", `{"k":"inf"}`},
	{"Tuple(x String, y Array(String))", `{"x":"a/b","y":["c/d"]}`},
	{"Variant(Array(String), Int64)", `["a/b"]`},
	{"JSON", `{"x":["a/b"],"y":"2021-01-01 00:00:00"}`},
	{"JSON(p String)", `{"p":["a/b",{"q":"c/d"}]}`},
	{"Array(JSON(p Nullable(String)))", `[{"p":{"q":"a/b"}}]`},
	{"LowCardinality(DateTime)", `"2021-01-01 00:00:00"`},
}

// TestIngest_ExpressionsAsInserted: a DEFAULT gets the values that it gets in an INSERT
// of the body, a CHECK too, and the event still writes each value in its one way.
func TestIngest_ExpressionsAsInserted(t *testing.T) {
	t.Parallel()
	for _, tt := range exportedColumns {
		t.Run(tt.typ, func(t *testing.T) {
			t.Parallel()
			columns := []discovery.Column{
				{Name: "id", Type: "UInt8"},
				{Name: "c", Type: tt.typ},
				{Name: "s", Type: "String", DefaultKind: "DEFAULT", DefaultExpression: "toString(c)"},
				{Name: "j", Type: "String", DefaultKind: "DEFAULT", DefaultExpression: "toJSONString(c)"},
			}
			onEachLine(t, columns, func(t *testing.T, eng *Engine, _ string) {
				tbl := tableOf(t, eng, "0", "src")
				require.NotNil(t, tbl.c.written)
				body := fmt.Sprintf("{\"id\":1,\"c\":%[1]s}\n{\"id\":2,\"c\":%[1]s}\n{\"id\":3,\"c\":%[1]s}\n", tt.value)
				settings := tbl.withInference(InsertSettings(), false)
				own, err := tbl.c.schema.Insert(FormatJSONEachRow, []byte(body), chtypes.JSONCompactEachRow, chtypes.WithSettings(settings))
				require.NoError(t, err)
				var stored []json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(strings.SplitN(string(own.Output), "\n", 2)[0]), &stored), own.ErrMsg)

				b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(body), Predicate{Column: "id", Op: "!=", Values: []string{"2"}})
				require.NoError(t, err)
				require.Len(t, b.Rows, 3, b.Declined)
				assert.Equal(t, ReasonFilter, b.Rows[1].CheckReason)
				for _, at := range []int{0, 2} {
					cells := tbl.cells(b.Rows[at].Line)
					require.NotNil(t, cells, b.Rows[at].Message)
					assert.Equal(t, fmt.Sprint(at+1), string(cells[0]))
					assert.JSONEq(t, string(stored[2]), string(cells[2]), "toString")
					assert.JSONEq(t, string(stored[3]), string(cells[3]), "toJSONString")
					assert.NotContains(t, string(cells[1]), ` 00:00:00`, "a time of the event")
					assert.NotContains(t, string(cells[1]), `null`, "a float of the event")
				}
			})
		})
	}
}

// TestIngest_ChecksAsInserted is the same for a table's CHECK.
func TestIngest_ChecksAsInserted(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	insert := func(tbl *Table, record string) bool {
		res, err := tbl.c.schema.Insert(FormatJSONEachRow, []byte(record), chtypes.JSONCompactEachRow, chtypes.WithSettings(tbl.withInference(InsertSettings(), true)))
		require.NoError(t, err)
		return res.Outcome == chtypes.Accepted
	}
	var tables []*discovery.TableSchema
	for i, tt := range exportedColumns {
		for n, check := range []string{"position(toString(c), 'T00:00') = 0", "position(toJSONString(c), '\\\\/') = 0", "position(toJSONString(c), 'inf') = 0", "[1, position(toJSONString(c), '\\\\/')] = [1, 0]"} {
			name := fmt.Sprintf("c%d_%d", i, n)
			tables = append(tables, &discovery.TableSchema{
				Name: name, Columns: []discovery.Column{{Name: "c", Type: tt.typ, Position: 1}},
				DDL: fmt.Sprintf("CREATE TABLE d.%s (`c` %s, CONSTRAINT k CHECK %s) ENGINE = MergeTree ORDER BY tuple()", name, tt.typ, check),
			})
		}
	}
	eng.Bind("checks", testServerVersion, "UTC", tables)
	refused := 0
	for i, table := range tables {
		record := `{"c":` + exportedColumns[i/4].value + "}\n"
		tbl := tableOf(t, eng, "checks", table.Name)
		b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(record))
		require.NoError(t, err)
		require.Empty(t, b.Declined)
		stores := insert(tbl, record)
		if !stores {
			refused++
		}
		assert.Equal(t, stores, b.Refused == nil && b.Rows[0].Line != nil, "%s of %s", table.DDL, record)
	}
	assert.Positive(t, refused)
	assert.Less(t, refused, len(tables))
}

// textClauses is, for each clause that an INSERT computes, the definition of a table in
// which it reads the text of a Map's time. It refuses if the place of a T there is as
// refuses says; an INSERT writes none.
func textClauses(refuses string) map[string]string {
	e := "throwIf(position(toJSONString(c), 'T00:00') " + refuses + ")"
	const columns, table, late = "(`c` Map(String, DateTime), `d` UInt8", " ENGINE = MergeTree ORDER BY tuple()", " TTL toDateTime('2100-01-01 00:00:00') + "
	return map[string]string{
		"check of a list":        columns + `, CONSTRAINT k CHECK NOT (('{\'at\':\'2021-01-01 00:00:00\'}' NOT IN (c, 'x')) ` + refuses + "))" + table,
		"check":                  columns + ", CONSTRAINT k CHECK [1, " + e + "] = [1, 0])" + table,
		"ttl":                    columns + ")" + table + late + e,
		"check named projection": columns + ", CONSTRAINT projection CHECK (d = 0) AND (" + e + " = 0))" + table,
		"ttl of a column":        columns + late + e + ")" + table,
		"projection":             columns + ", PROJECTION o (SELECT d ORDER BY d), PROJECTION p (SELECT " + e + " AS x GROUP BY x))" + table,
		"projection with a name": columns + ", PROJECTION p (WITH " + e + " AS x SELECT x GROUP BY x))" + table,
		"projection in an order": columns + ", PROJECTION p (SELECT c ORDER BY " + e + "))" + table,
		"partition":              columns + ") ENGINE = MergeTree PARTITION BY " + e + " ORDER BY tuple()",
		"key":                    columns + ") ENGINE = MergeTree PRIMARY KEY " + e + " ORDER BY (" + e + ", d)",
		"sample":                 columns + ") ENGINE = MergeTree ORDER BY " + e + " SAMPLE BY " + e,
		"index":                  columns + ", INDEX i " + e + " TYPE minmax GRANULARITY 1)" + table,
		"index of text":          columns + ", INDEX i substring(toJSONString(c), 1 + " + e + ") TYPE bloom_filter GRANULARITY 1)" + table,
	}
}

const textClausesRecord = `{"c":{"at":"2021-01-01 00:00:00"}}` + "\n"

// TestIngest_ClausesAsInserted: so do the other clauses that an INSERT computes.
func TestIngest_ClausesAsInserted(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	var tables []*discovery.TableSchema
	stores := map[string]bool{"stored": true, "refused": false}
	for name, refuses := range map[string]string{"stored": "> 0", "refused": "= 0"} {
		for clause, definition := range textClauses(refuses) {
			tables = append(tables, &discovery.TableSchema{
				Name: name + " " + clause, DDL: "CREATE TABLE d.t " + definition,
				Columns: []discovery.Column{{Name: "c", Type: "Map(String, DateTime)", Position: 1}, {Name: "d", Type: "UInt8", Position: 2}},
			})
		}
	}
	eng.Bind("clauses", testServerVersion, "UTC", tables)
	for _, table := range tables {
		b, err := tableOf(t, eng, "clauses", table.Name).IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(textClausesRecord))
		require.NoError(t, err)
		require.Empty(t, b.Declined, table.Name)
		name, _, _ := strings.Cut(table.Name, " ")
		assert.Equal(t, stores[name], b.Refused == nil && b.Rows[0].Line != nil, table.Name)
	}
}

// TestIngest_ComparedAsJudged: what the client sent and what would be stored are compared
// under the settings that the rows were judged under, with one call and with two.
func TestIngest_ComparedAsJudged(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	const (
		one = "Tuple(AggregateFunction UInt8)" // by its name, see writesText
		two = "Tuple(another UInt8)"
	)
	for name, by := range map[string]discovery.Column{
		"one":          {Type: one, DefaultKind: "EPHEMERAL"},
		"two":          {Type: two, DefaultKind: "EPHEMERAL"},
		"one-computed": {Type: one, DefaultKind: "MATERIALIZED", DefaultExpression: "tuple(1)"}, // in none of alone's tables
		"two-computed": {Type: two, DefaultKind: "MATERIALIZED", DefaultExpression: "tuple(1)"},
	} {
		by.Name, by.Position = "by", 4
		eng.Bind(tenant.ID(name), testServerVersion, "UTC", []*discovery.TableSchema{{Name: "src", Columns: []discovery.Column{
			{Name: "id", Type: "UInt8", Position: 1},
			{Name: "c", Type: "Tuple(x UInt8, j JSON(p String, max_dynamic_paths=1))", Position: 2},
			{Name: "v", Type: "Variant(JSON(p String), Int64)", Position: 3},
			by,
		}}})
		tbl := tableOf(t, eng, tenant.ID(name), "src")
		for of, c := range map[string]*compiled{
			"itself": tbl.c, "withHashes": tbl.c.withHashes(), "schema": tbl.c.alone.schema(""),
			"typedOnly": tbl.c.alone.typedOnly(map[string]bool{"v": true}), "hashes": tbl.c.alone.hashes(tbl.c.source),
		} {
			require.NotNil(t, c, "%s: %s", name, of)
			assert.Equal(t, by.Type == two, c.written != nil, "%s: %s", name, of)
		}
		large := strings.Repeat("z", maxSourced)
		for _, body := range []struct {
			format Format
			text   string
		}{
			{FormatCSV, `1,3,"{""p"":[""a/b""],""q"":1,""r"":""x""}",1`},
			{FormatTSV, `1	(3,'{"p":["a/b"],"q":1,"r":"x"}')	1`},
			{FormatCSV, `1,3,"{""p"":[""a/b""],""q"":""` + large + `""}",1`},
			{FormatCSV, `1,3,"{}","{""p"":[""a/b""]}"`},
			{FormatTSV, `1	(3,'{}')	{"p":["a/b"]}`},
			{FormatJSONEachRow, `{"id":1,"c":{"x":3,"j":{"p":["a/b"],"q":"` + large + `"}}}`},
		} {
			b, err := tbl.IngestWith(body.format, IngestOptions{StrictPositional: true}, []byte(body.text+"\n"))
			require.NoError(t, err)
			require.Nil(t, b.Refused)
			require.Len(t, b.Rows, 1)
			assert.NotNil(t, b.Rows[0].Line, "%s: %v, %d bytes: %s%s", name, body.format, len(body.text), b.Declined, b.Rows[0].Message)
		}
	}
}

// TestTable_NoColumnToWrite: a table without a column that an INSERT of a row can list
// keeps its definition, and its expressions.
func TestTable_NoColumnToWrite(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	eng.Bind("computed", testServerVersion, "UTC", []*discovery.TableSchema{{
		Name: "src", DDL: "CREATE TABLE d.src (`raw` String EPHEMERAL, `v` String MATERIALIZED upper(concat(raw, 'x')), CONSTRAINT k CHECK toString(v) != 'ax') ENGINE = MergeTree ORDER BY tuple()",
		Columns: []discovery.Column{
			{Name: "raw", Type: "String", DefaultKind: "EPHEMERAL", DefaultExpression: "defaultValueOfTypeName('String')", Position: 1},
			{Name: "v", Type: "String", DefaultKind: "MATERIALIZED", DefaultExpression: "upper(concat(raw, 'x'))", Position: 2},
		},
	}})
	tbl := tableOf(t, eng, "computed", "src")
	require.NotNil(t, tbl.c, tbl.cause)
	assert.Contains(t, tbl.c.stmt, "CONSTRAINT")
	assert.Nil(t, tbl.c.written)
	_, cause := tbl.filterFor("`v` = 'AX'", nil)
	assert.Empty(t, cause)
}

// TestWithWritten_Cause: a table whose rows cannot be written is not served, not from its
// columns either: they have none of its CHECKs.
func TestWithWritten_Cause(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	lib := boundLib(eng, tenant.Default)
	srv, cause := newServer(lib, "UTC", "UTC")
	require.Empty(t, cause)
	defer func() { _ = srv.Close() }()
	c, err := compileStatement(lib, srv, "CREATE TABLE d.src (`c` DateTime, CONSTRAINT k CHECK toString(c) != 'x') ENGINE = MergeTree ORDER BY tuple()")
	require.NoError(t, err)
	c.desc[0].Type = "Nothing"
	c, cause = c.withWritten(lib, srv)
	assert.Nil(t, c)
	assert.Equal(t, "the table that its rows are written on: compile refused with ClickHouse code 370 (DATA_TYPE_CANNOT_BE_USED_IN_TABLES)", cause)
}

// TestExportFrom_NotWritten: rows that the second call does not write, or writes as other
// columns, are declined, under the code that it gives.
func TestExportFrom_NotWritten(t *testing.T) {
	t.Parallel()
	eng := testEngine(t)
	list := discovery.Column{Name: "c", Type: "Array(String)", Position: 1}
	eng.Bind("written", testServerVersion, "UTC", []*discovery.TableSchema{
		{Name: "own", Columns: []discovery.Column{list}},
		{Name: "other", Columns: []discovery.Column{{Name: "c", Type: "UInt8", Position: 1}}},
		{Name: "more", Columns: []discovery.Column{list, {Name: "d", Type: "UInt8", Position: 2}}},
	})
	own := tableOf(t, eng, "written", "own")
	defer func() { own.c.written = nil }()
	for name, cause := range map[string]string{"other": "code 43", "more": "outcome accepted"} {
		own.c.written = tableOf(t, eng, "written", name).c.schema
		b, err := own.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(`{"c":["a"]}`+"\n"))
		require.NoError(t, err)
		assert.Nil(t, b.Refused)
		assert.Empty(t, b.Rows)
		assert.Equal(t, "the export was withheld, "+cause, b.Declined)
	}
}
