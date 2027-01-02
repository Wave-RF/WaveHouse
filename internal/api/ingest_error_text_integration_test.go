//go:build integration

package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
)

// expressionTables is a table for each kind of expression a definition holds,
// over each of values, all of them with the constant qzconst.
func expressionTables(values []string) (kinds []string, tables map[string][]*discovery.TableSchema) {
	const plain, order = "`id` UInt64, `s` String, `ts` DateTime", " ORDER BY id"
	column := func(name, kind, expr string) discovery.Column {
		return discovery.Column{Name: name, Type: "String", HasDefault: true, DefaultKind: kind, DefaultExpression: expr}
	}
	shapes := []struct {
		kind    string
		clauses string // after the plain columns, %s the value as text
		tail    string // from ORDER BY on
		columns func(expr string) []discovery.Column
	}{
		{"DEFAULT", ", `x` String DEFAULT %s", order, func(e string) []discovery.Column { return []discovery.Column{column("x", "DEFAULT", e)} }},
		{"MATERIALIZED", ", `x` String MATERIALIZED %s", order, func(e string) []discovery.Column { return []discovery.Column{column("x", "MATERIALIZED", e)} }},
		{"EPHEMERAL", ", `e` String EPHEMERAL %s, `x` String DEFAULT e", order, func(e string) []discovery.Column {
			return []discovery.Column{column("e", "EPHEMERAL", e), column("x", "DEFAULT", "e")}
		}},
		{"ALIAS", ", `a` String ALIAS %s, `x` String DEFAULT a", order, func(e string) []discovery.Column {
			return []discovery.Column{column("a", "ALIAS", e), column("x", "DEFAULT", "a")}
		}},
		{"CHECK", ", CONSTRAINT c CHECK %s = 'qzconst'", order, nil},
		{"INDEX", ", INDEX i %s TYPE minmax", order, nil},
		{"PROJECTION", ", PROJECTION p (SELECT id ORDER BY %s)", order, nil},
		{"ORDER BY", "", " ORDER BY (id, %s)", nil},
		{"PRIMARY KEY", "", " PRIMARY KEY (%[1]s) ORDER BY (%[1]s, id)", nil},
		{"PARTITION BY", "", " PARTITION BY %s ORDER BY id", nil},
		{"TTL", "", " ORDER BY id TTL ts + toIntervalDay(length(%s))", nil},
	}
	fill := func(format, expr string) string {
		if !strings.Contains(format, "%") {
			return format
		}
		return fmt.Sprintf(format, expr)
	}
	tables = map[string][]*discovery.TableSchema{}
	for _, shape := range shapes {
		kinds = append(kinds, shape.kind)
		for i, value := range values {
			expr := "toString(" + value + ")"
			table := &discovery.TableSchema{
				Name:    fmt.Sprintf("%s_%d", strings.ReplaceAll(strings.ToLower(shape.kind), " ", "_"), i),
				Columns: []discovery.Column{{Name: "id", Type: "UInt64"}, {Name: "s", Type: "String"}, {Name: "ts", Type: "DateTime"}},
			}
			if shape.columns != nil {
				table.Columns = append(table.Columns, shape.columns(expr)...)
			}
			for j := range table.Columns {
				table.Columns[j].Position = uint64(j + 1)
			}
			table.DDL = "CREATE TABLE db." + table.Name + " (" + plain + fill(shape.clauses, expr) + ") ENGINE = MergeTree" + fill(shape.tail, expr)
			tables[shape.kind] = append(tables[shape.kind], table)
		}
	}
	return kinds, tables
}

// TestIngest_ErrorsNameNoExpression: whatever expression of a table's definition
// fails or cannot be computed, the answer and the log have the code or the
// reason, and none of the expression. Not parallel: it captures the default
// logger.
func TestIngest_ErrorsNameNoExpression(t *testing.T) {
	const text = "concat('qzconst', s)"
	var values []string
	for _, call := range []string{
		"toUInt64(%s)", "accurateCast(%s, 'Int8')", "toDate(%s)", "toDate32(%s)", "toDateTime(%s)", "toDateTime64(%s, 3)", "parseDateTimeBestEffort(%s)",
		"parseDateTime(%s, '%%Y')", "toUUID(%s)", "toIPv4(%s)", "toIPv6(%s)", "toDecimal64(%s, 2)", "toDecimal32(concat('1234567890', substring(%s, 1, 0)), 2)",
		"toFixedString(%s, 2)", "CAST(%s, 'Enum8(\\'qzconstant\\' = 1)')", "CAST(%s, 'Bool')", "CAST(%s, 'Array(UInt8)')", "CAST(%s, 'Map(String, UInt8)')",
		"CAST(%s, 'Tuple(UInt8, UInt8)')", "CAST(%s, 'JSON')", "CAST(%s, 'Point')", "base64Decode(%s)", "unhex(%s)", "throwIf(startsWith(%s, 'qz'), 'qzconst')",
		"arrayMap((a, b) -> a, [%s], [1, 2])", "arrayReduce(%s, [1])", "concat(%s, currentUser())", "concat(%s, hostName())", "now(%s)",
		"concat(%s, toString(serverUUID()))", "concat(%s, getServerSetting('qzconst'))", "dictGet('qzconst', 'v', id)", "dictGet('d', %s, id)",
		"hex(encrypt('aes-128-ecb', s, %s))", "hex(HMAC('SHA256', s, %s))", "sipHash64Keyed((1, 2), %s)", "unknownFunction(%s)", "concat(%s, unknown_column)",
		"concat(%s, toString(length(range(toUInt64(60000000 + id)))))", "concat(%s, toString(sleep(0.01)))", "%s IN (SELECT 'qzconst')",
	} {
		values = append(values, fmt.Sprintf(call, text))
	}
	values = append(values, "toDate('qzconst')", "toUInt64('qzconst')", "CAST('qzconst', 'Enum8(\\'qzconstant\\' = 1)')", "now('qzconst')")
	kinds, tables := expressionTables(values)
	for _, kind := range kinds {
		t.Run(kind, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelDebug)
			h := newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, tables[kind]), &testutil.MockPublisher{})
			answers := map[int]int{}
			for _, table := range tables[kind] {
				w := httptest.NewRecorder()
				h.Handle(w, withTenant(ingestRequest(t, table.Name, map[string]any{"id": 1, "s": "b", "ts": 0})))
				answers[w.Code]++
				assert.NotContains(t, w.Body.String(), "qzconst", table.DDL)
				if testing.Verbose() {
					t.Log(w.Code, strings.TrimSpace(w.Body.String()), table.DDL)
				}
			}
			for line := range strings.Lines(logs.String()) {
				assert.NotContains(t, line, "qzconst")
			}
			require.Greater(t, len(values)-answers[http.StatusOK], len(values)/4, "most of the expressions fail: %v", answers)
			t.Log(answers)
		})
	}
}

// TestIngest_ErrorsNameNoDeclaredText: a body no declared type can read, or an
// engine's own check refuses, is answered and logged with the column and the code,
// not with the type's own text. Not parallel: it captures the default logger.
func TestIngest_ErrorsNameNoDeclaredText(t *testing.T) {
	column := func(name, typ, expr string) discovery.Column {
		c := discovery.Column{Name: name, Type: typ}
		if expr != "" {
			c.HasDefault, c.DefaultKind, c.DefaultExpression = true, "DEFAULT", expr
		}
		return c
	}
	table := func(name, engine string, cols ...discovery.Column) *discovery.TableSchema {
		cols = append([]discovery.Column{{Name: "id", Type: "UInt64"}}, cols...)
		decls := make([]string, len(cols))
		for i := range cols {
			cols[i].Position = uint64(i + 1)
			decls[i] = strings.TrimSpace("`" + cols[i].Name + "` " + cols[i].Type + " " + cols[i].DefaultKind + " " + cols[i].DefaultExpression)
		}
		return &discovery.TableSchema{Name: name, Columns: cols, DDL: "CREATE TABLE db." + name + " (" + strings.Join(decls, ", ") + ") ENGINE = " + engine + " ORDER BY id"}
	}
	var tables []*discovery.TableSchema
	bodies := map[string][]string{}
	for i, typ := range []string{
		"Enum8('qzconst' = 1, 'qzconsttwo' = 2)", "Tuple(qzconst UInt8, qzconsttwo String)", "Tuple(a Enum8('qzconst' = 1))",
		"JSON(qzconst UInt8)", "JSON(b.qzconst UInt8)", "JSON(b Enum8('qzconst' = 1))", "JSON(b Tuple(qzconst UInt8))", "JSON(b JSON(qzconst UInt8))",
		"JSON(SKIP qzconst)", "JSON(SKIP b.qzconst)", "JSON(SKIP REGEXP 'qzconst.*')", "JSON(b UInt8, SKIP qzconst, SKIP REGEXP 'qzconst')",
	} {
		for j, wrapped := range []string{typ, "Array(" + typ + ")", "Map(String, " + typ + ")", "Variant(IPv6, " + typ + ")"} {
			tb := table(fmt.Sprintf("type_%d_%d", i, j), "MergeTree", column("v", wrapped, ""))
			tables = append(tables, tb)
			for _, v := range []string{
				`"zz"`, `"qzcons"`, `300`, `true`, `[1]`, `["zz"]`, `[{"b":"zz"}]`, `{}`, `{"b":"zz"}`, `{"b":"qzcons"}`, `{"b":300}`, `{"b":[1]}`, `{"b":{"c":"zz"}}`,
				`{"b":1,"b":2}`, `{"b":1e400}`, `{"b"}`, `{"b":`, `{"k":{"b":"zz"}}`, `{"k":"zz"}`, `{"k":{"b"}}`, `"{\"b\":\"zz\"}"`,
			} {
				bodies[tb.Name] = append(bodies[tb.Name], `{"id":1,"v":`+v+`}`)
			}
		}
	}
	// 113 is a value that only the definition has.
	versioned, replacing := "VersionedCollapsingMergeTree(sign, ver)", "ReplacingMergeTree(ver, is_deleted)"
	for i, tb := range []*discovery.TableSchema{
		table("", "CollapsingMergeTree(sign)", column("sign", "Int8", "113")),
		table("", "CollapsingMergeTree(sign)", column("sign", "Int8", "toInt8(length('qzconst') * 16 + 1)")),
		table("", versioned, column("sign", "Int8", "toInt8(concat('qzconst', toString(id)))"), column("ver", "UInt64", "")),
		table("", versioned, column("sign", "Int8", "1"), column("ver", "UInt64", "toUInt64(concat('qzconst', toString(id)))")),
		table("", replacing, column("ver", "UInt64", "113"), column("is_deleted", "UInt8", "113")),
		table("", replacing, column("ver", "UInt64", "toUInt64(concat('qzconst', toString(id)))"), column("is_deleted", "UInt8", "0")),
	} {
		tb.DDL = strings.Replace(tb.DDL, "db. ", fmt.Sprintf("db.engine_%d ", i), 1)
		tb.Name = fmt.Sprintf("engine_%d", i)
		tables = append(tables, tb)
		bodies[tb.Name] = []string{`{"id":1}`, `[{"id":1},{"id":2}]`}
	}

	logs := logtest.Capture(t, slog.LevelDebug)
	h := newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, tables), &testutil.MockPublisher{})
	refused := 0
	for _, tb := range tables {
		for _, body := range bodies[tb.Name] {
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(rawIngestRequest(t, tb.Name, "application/json", body)))
			for _, declared := range []string{"qzconst", "113"} {
				assert.NotContains(t, w.Body.String(), declared, "%s: %s", tb.DDL, body)
			}
			if w.Code != http.StatusOK {
				refused++
			} else if strings.HasPrefix(tb.Name, "engine") {
				t.Errorf("%s accepts %s", tb.DDL, body)
			}
		}
	}
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &record))
		delete(record, "time")
		assert.NotContains(t, fmt.Sprint(record), "qzconst")
		assert.NotContains(t, fmt.Sprint(record), "113")
	}
	assert.Greater(t, refused, 700, "most of the bodies are bad for these types")
}
