//go:build integration

package typelayer

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_NestedValuesInCSVAndTSV: an array, tuple or map that a field holds in
// one of ClickHouse's less usual spellings is stored as an INSERT of the same line stores
// it, and refused where that INSERT fails. A map in ClickHouse's own spelling whose
// values are of one type, or are all numbers, is refused though ClickHouse stores it.
func TestIntegration_NestedValuesInCSVAndTSV(t *testing.T) {
	t.Parallel()
	ch := startZonedClickHouse(t, "UTC")
	tests := []struct {
		name, typ string
		format    string
		fields    []string
		refused   []string // stored by ClickHouse, with a 422 here
	}{
		{"an array without brackets of its own", "Array(Dynamic)", "CSV", []string{`" [1,2.5]"`, "\"\t[1,'a']\"", "\"\n[1,2.5]\"", "\"\n[1,'a']\"", `"[1,2.5]"`}, nil},
		{"a tuple over several fields", "Tuple(a Int64, b Dynamic)", "CSV", []string{`1,"[1,2.5]"`, `1,"[1,'a']"`, `1,2.5`, `1,x`}, nil},
		{"an escaped bracket", "Array(JSON)", "CSV", []string{`"['{""a"":\x5B1,2.5]}']"`, `"['{""a"":\x5b1,2.5]}']"`, `"['\x7B""a"":[1,2.5]}']"`}, nil},
		{"an escaped bracket", "Array(JSON)", "TSV", []string{`['{"a":\x5B1,2.5]}']`, `['{"a":\x5b1,2.5]}']`, `['\x7B"a":[1,2.5]}']`, `['{"a":\\x5B1,2.5]}']`, `['{"a":\\x5b1,"x"]}']`, `['\\x7B"a":[1,2.5]}']`}, nil},
		{"an escaped bracket", "Tuple(JSON, UInt8)", "TSV", []string{`('{"a":\x5B1,2.5]}',1)`, `('{"a":\\x5B1,2.5]}',1)`, `('\\x7B"a":[1,2.5]}',1)`}, nil},
		{"a map in an element", "Array(Dynamic)", "CSV", []string{`"[{'a':1,'b':'x'}]"`}, []string{`"[{'a':1,'b':2.5}]"`, `"[{'a':1,'b':2}]"`}},
		{"a map in an element", "Array(Dynamic)", "TSV", []string{`[{'a':1,'b':'x'}]`}, []string{`[{'a':1,'b':2.5}]`, `[{'a':1,'b':2}]`}},
		{"an object", "Dynamic", "CSV", []string{`"{""a"":1,""b"":2.5}"`, `"{""a"":1,""b"":""x""}"`}, nil},
		{"an object", "Dynamic", "TSV", []string{`{"a":1,"b":2.5}`, `{"a":1,"b":"x"}`}, nil},
		{"text after the bracket", "Array(Dynamic)", "CSV", []string{`"[1],[2]"`, `"[1,2.5],[2]"`, `"[1,'a']x"`, `"[1] "`, `"[1,2.5] "`}, nil},
		{"text after the bracket", "Array(Dynamic)", "TSV", []string{`[1],[2]`, `[1,2.5],[2]`, `[1,'a']x`, `[1] `, `[1,2.5] `}, nil},
	}
	formats := map[string]Format{"CSV": FormatCSV, "TSV": FormatTSV}
	var schemas []*discovery.TableSchema
	for i, tt := range tests {
		for _, name := range []string{"direct", "stored"} {
			ch.do(fmt.Sprintf("CREATE TABLE %s%d (id UInt32, v %s) ENGINE = Memory", name, i, tt.typ), nil, nil)
		}
		schemas = append(schemas, ch.schema(fmt.Sprintf("stored%d", i)))
	}
	for _, asText := range []bool{false, true} {
		eng := testEngine(t)
		for _, schema := range schemas {
			schema.ObjectsAsText = asText
		}
		eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", schemas)
		for i, tt := range tests {
			for _, field := range slices.Concat(tt.fields, tt.refused) {
				name := fmt.Sprintf("%s in %s, %s, objects as text %t: %q", tt.typ, tt.format, tt.name, asText, field)
				body := "7\t" + field + "\n"
				if tt.format == "CSV" {
					body = "7," + field + "\n"
				}
				settings := InsertSettings()
				settings[objectsSetting] = map[bool]string{true: "0", false: "1"}[asText]
				contents := func(table string) []string {
					return ch.lines(fmt.Sprintf("SELECT id, hex(formatRow('RowBinary', v)) FROM %s%d", table, i), nil)
				}
				ch.do(fmt.Sprintf("TRUNCATE TABLE direct%d", i), nil, nil)
				ch.do(fmt.Sprintf("TRUNCATE TABLE stored%d", i), nil, nil)
				status, answer := ch.try(fmt.Sprintf("INSERT INTO direct%d FORMAT %s\n%s", i, tt.format, body), settings)

				b, err := tableOf(t, eng, tenant.Default, fmt.Sprintf("stored%d", i)).IngestWith(formats[tt.format], IngestOptions{}, []byte(body))
				require.NoError(t, err)
				if status != http.StatusOK {
					require.NotNil(t, b.Refused, name)
					require.Contains(t, answer, fmt.Sprintf("Code: %d.", b.Refused.Code), name)
					continue
				}
				require.Nil(t, b.Refused, name)
				require.Empty(t, b.Declined, name)
				require.Len(t, b.Rows, 1, name)
				if slices.Contains(tt.refused, field) {
					require.True(t, b.Rows[0].Declined, name)
					continue
				}
				require.NotNil(t, b.Rows[0].Line, "%s: %s", name, b.Rows[0].Message)
				ch.do(fmt.Sprintf("INSERT INTO stored%d FORMAT JSONCompactEachRow\n%s\n", i, storedLine(t, b.Columns, b.Rows[0])), settings, nil)
				require.Equal(t, contents("direct"), contents("stored"), name)
			}
		}
	}
}
