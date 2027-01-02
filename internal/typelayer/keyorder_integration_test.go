//go:build integration

package typelayer

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_KeysInTheClientsOrder: objects in an array are stored as an INSERT of
// the client's own body stores them, down to the types, and refused where that fails,
// though the exported row has their keys in another order.
func TestIntegration_KeysInTheClientsOrder(t *testing.T) {
	t.Parallel()
	ch := startZonedClickHouse(t, "UTC")
	values := []string{
		`[{"b":"x"},{"b":1,"a":1}]`,
		`[{"c":1},{"c":"","a":1}]`,
		`{"o":[{"b":"x"},{"b":2.5,"a":true}]}`,
		// only in this order
		`[{"b":-3,"a":-3},{"b":"","a":2.5}]`,
		`[{"c":"2026-12-25","d":"x"},{"d":-3,"c":"x"}]`,
		`[{"b":true,"d":1},{"d":"","b":""}]`,
		`{"z":1,"o":[{"a":"2026-12-25 01:02:03","b":-3,"c":1},{"c":"","a":""}]}`,
		// only in the other one
		`[{"a":1,"c":"2026-12-25"},{"c":-3,"a":""}]`,
		`[{"b":1,"c":"2026-12-25"},{"c":"x","b":""}]`,
		`[{"c":true,"b":""},{"c":2.5,"b":-3}]`,
		`{"z":1,"o":[{"a":"","d":-3},{"d":2.5,"a":2.5}]}`,
	}
	sorted := func(value string) string {
		var v any
		require.NoError(t, json.Unmarshal([]byte(value), &v))
		text, err := json.Marshal(v)
		require.NoError(t, err)
		return string(text)
	}
	tests := []struct{ typ, in, types string }{
		{"Dynamic", `%s`, "dynamicType(v)"},
		{"Array(Dynamic)", `[%s,1]`, "toString(arrayMap(x -> dynamicType(x), v))"},
		{"Map(String, Dynamic)", `{"k":%s}`, "toString(mapApply((k, x) -> (k, dynamicType(x)), v))"},
		{"Tuple(n UInt8, e Dynamic)", `{"n":1,"e":%s}`, "dynamicType(v.e)"},
		{"Variant(Array(Dynamic), UInt8)", `[%s,1]`, "toString(variantType(v))"},
		// a JSON's own paths do not show the types in an array's objects
		{"JSON", `{"k":%s}`, "toString((JSONAllPathsWithTypes(v), arrayMap(x -> JSONAllPathsWithTypes(x), v.k[]), arrayMap(x -> JSONAllPathsWithTypes(x), v.k.o[])))"},
		{"Array(JSON)", `[{"k":%s}]`, "toString((arrayMap(x -> JSONAllPathsWithTypes(x), v), arrayMap(y -> arrayMap(x -> JSONAllPathsWithTypes(x), y), v.k[]), arrayMap(y -> arrayMap(x -> JSONAllPathsWithTypes(x), y), v.k.o[])))"},
		{"Variant(JSON, UInt8)", `{"k":%s}`, "toString((variantType(v), JSONAllPathsWithTypes(v.JSON), arrayMap(x -> JSONAllPathsWithTypes(x), v.JSON.k[]), arrayMap(x -> JSONAllPathsWithTypes(x), v.JSON.k.o[])))"},
	}
	var schemas []*discovery.TableSchema
	for i, tt := range tests {
		for _, name := range []string{"direct", "stored"} {
			ch.do(fmt.Sprintf("CREATE TABLE %s%d (id UInt32, v %s, z String DEFAULT %s) ENGINE = Memory", name, i, tt.typ, tt.types), nil, nil)
		}
		schemas = append(schemas, ch.schema(fmt.Sprintf("stored%d", i)))
	}
	eng := testEngine(t)
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", schemas)
	for i, tt := range tests {
		tbl := tableOf(t, eng, tenant.Default, fmt.Sprintf("stored%d", i))
		empty := func() {
			ch.do(fmt.Sprintf("TRUNCATE TABLE direct%d", i), nil, nil)
			ch.do(fmt.Sprintf("TRUNCATE TABLE stored%d", i), nil, nil)
		}
		contents := func(table string, records int) []string {
			columns := "hex(formatRow('RowBinary', v)), z"
			if strings.Contains(tt.typ, "JSON") {
				columns = "toString(v)" // its paths have no order
				if records == 1 {
					columns += ", z" // computed for each record by itself
				}
			}
			return ch.lines(fmt.Sprintf("SELECT id, %s, %s FROM %s%d ORDER BY id", tt.types, columns, table, i), nil)
		}
		// insert inserts body directly, and as the worker does, and compares the two.
		insert := func(name, body string) (stored bool) {
			empty()
			status, answer := ch.try(fmt.Sprintf("INSERT INTO direct%d FORMAT JSONEachRow\n%s", i, body), InsertSettings())
			b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(body))
			require.NoError(t, err)
			if status != http.StatusOK {
				require.NotNil(t, b.Refused, "%s: %s", name, answer)
				require.Contains(t, answer, fmt.Sprintf("Code: %d.", b.Refused.Code), name)
				return false
			}
			require.Nil(t, b.Refused, name)
			require.Empty(t, b.Declined, name)
			var rows strings.Builder
			for _, r := range b.Rows {
				require.NotNil(t, r.Line, "%s: %s", name, r.Message)
				fmt.Fprintf(&rows, "%s\n", storedLine(t, b.Columns, r))
			}
			ch.do(fmt.Sprintf("INSERT INTO stored%d FORMAT JSONCompactEachRow\n%s", i, rows.String()), InsertSettings(), nil)
			require.Equal(t, contents("direct", len(b.Rows)), contents("stored", len(b.Rows)), name)
			return true
		}
		var all strings.Builder
		for id, value := range values {
			record := fmt.Sprintf(`{"id":%d,"v":`+tt.in+"}\n", id, value)
			stored := insert(tt.typ+": "+value, record)
			if stored {
				all.WriteString(record)
			}
			if tt.typ != "Dynamic" {
				continue
			}
			var types []string
			if stored {
				types = contents("direct", 1)
			}
			empty()
			other := fmt.Sprintf(`{"id":%d,"v":%s}`, id, sorted(value))
			if status, _ := ch.try(fmt.Sprintf("INSERT INTO direct%d FORMAT JSONEachRow\n%s", i, other), InsertSettings()); status == http.StatusOK {
				require.NotEqual(t, types, contents("direct", 1), "%s tells nothing: it is stored in the same way in the other order", value)
			} else {
				require.True(t, stored, "%s tells nothing: it is refused in the other order too", value)
			}
		}
		require.True(t, insert(tt.typ+": all in one body", all.String()))
	}
}
