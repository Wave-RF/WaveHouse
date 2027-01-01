//go:build integration

package api

import (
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
