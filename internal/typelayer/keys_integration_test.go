//go:build integration

package typelayer

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_EscapedKeysOfAMap: where a column's keys are written out, a Map whose keys
// are no strings takes one with \u escapes for what it stands for, which an INSERT of the
// same record refuses. In a plain Map, and in one that a Variant can pick, both refuse it.
func TestIntegration_EscapedKeysOfAMap(t *testing.T) {
	t.Parallel()
	ch := startZonedClickHouse(t, "UTC")
	type key struct{ escaped, plain string }
	keys := map[string][]key{
		"Date":  {{`2020-01-0\u0031`, "2020-01-01"}, {`\u0032020-01-01`, "2020-01-01"}, {`2020\u002d01-01`, "2020-01-01"}},
		"Int32": {{`1\u0032`, "12"}, {`\u002d5`, "-5"}},
		"UUID":  {{`550e8400-e29b-41d4-a716-44665544000\u0030`, "550e8400-e29b-41d4-a716-446655440000"}, {`550e8400-e29b-41d4-a716-44665544000\u0041`, "550e8400-e29b-41d4-a716-44665544000a"}},
		"IPv4":  {{`1.2.3.\u0034`, "1.2.3.4"}, {`1\u002e2.3.4`, "1.2.3.4"}},
	}
	all := []string{"Date", "Int32", "UUID", "IPv4"}
	tests := []struct {
		name, typ, value string // of the column, with the key's type and the key for its %s
		field            string // as the record has the column's name
		of               []string
		refused          bool // by WaveHouse too
	}{
		{"beside a Variant", "Tuple(m Map(%s, UInt8), v Variant(String, UInt8))", `{"m":{"%s":1},"v":"x"}`, "c", all, false},
		{"beside a Dynamic", "Tuple(m Map(%s, UInt8), d Dynamic)", `{"m":{"%s":1},"d":1}`, "c", all, false},
		{"in an Array", "Array(Tuple(m Map(%s, UInt8), d Dynamic))", `[{"m":{"%s":1},"d":1}]`, "c", all, false},
		{"in a Nested", "Tuple(n Nested(m Map(%s, UInt8), x UInt8), d Dynamic)", `{"n":[{"m":{"%s":1},"x":1}],"d":1}`, "c", []string{"Date"}, false},
		{"a column sent in another case", "Tuple(m Map(%s, UInt8), d Dynamic)", `{"m":{"%s":1},"d":1}`, "C", []string{"Date"}, false},
		{"a plain Map", "Map(%s, UInt8)", `{"%s":1}`, "c", all, true},
		{"a Map that a Variant can pick", "Tuple(v Variant(Map(%s, UInt8), UInt16), d Dynamic)", `{"v":{"%s":1},"d":1}`, "c", all, true},
	}
	var schemas []*discovery.TableSchema
	table := func(i int, of string) string { return fmt.Sprintf("t%d_%s", i, of) }
	for i, tt := range tests {
		for _, of := range tt.of {
			ch.do(fmt.Sprintf("CREATE TABLE %s (id UInt32, c "+tt.typ+") ENGINE = Memory", table(i, of), of), nil, nil)
			schemas = append(schemas, ch.schema(table(i, of)))
		}
	}
	eng := testEngine(t)
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", schemas)
	kept := 0
	for i, tt := range tests {
		for _, of := range tt.of {
			tbl := tableOf(t, eng, tenant.Default, table(i, of))
			for _, k := range keys[of] {
				name := fmt.Sprintf("%s: %s as a %s", tt.name, k.escaped, of)
				record := func(key string) string { return fmt.Sprintf(`{"id":1,%q:`+tt.value+`}`, tt.field, key) }
				insert := func(format, rows string) (int, string) {
					return ch.try(fmt.Sprintf("INSERT INTO %s FORMAT %s\n%s", table(i, of), format, rows), InsertSettings())
				}
				status, answer := insert("JSONEachRow", record(k.escaped))
				assert.NotEqual(t, http.StatusOK, status, "%s: an INSERT takes it", name)

				b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(record(k.escaped)))
				require.NoError(t, err, name)
				if tt.refused {
					assert.True(t, b.Refused != nil || b.Declined != "" || b.Rows[0].Line == nil, "%s: %s", name, answer)
					continue
				}
				require.Nil(t, b.Refused, "%s: %+v", name, b.Refused)
				require.Len(t, b.Rows, 1, name)
				require.NotNil(t, b.Rows[0].Line, "%s: %s", name, b.Rows[0].Message)
				ch.do("TRUNCATE TABLE "+table(i, of), nil, nil)
				status, answer = insert("JSONCompactEachRow", string(storedLine(t, b.Columns, b.Rows[0])))
				require.Equal(t, http.StatusOK, status, "%s: %s", name, answer)
				status, answer = insert("JSONEachRow", record(k.plain))
				require.Equal(t, http.StatusOK, status, "%s: %s", name, answer)
				assert.Equal(t, "1\t2", strings.TrimSpace(ch.do("SELECT uniqExact(toString(c)), count() FROM "+table(i, of), nil, nil)), name)
				kept++
			}
		}
	}
	assert.Equal(t, 33, kept)
}
