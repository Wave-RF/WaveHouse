//go:build integration

package typelayer

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_TypeAVariantPicks: a Variant picks one of its types by the text of the
// value, escapes included, so a value is stored as the type and the value that an INSERT
// of the client's text stores, whichever text of it WaveHouse sends, and a time in the
// zone of the server, or of the session that the user's profile sets. In a column where
// declines is set it can be refused instead.
func TestIntegration_TypeAVariantPicks(t *testing.T) {
	ch := startZonedClickHouse(t, "Asia/Tokyo")
	texts := []string{
		`"2020-01-01T00:00:00Z"`, `"\u0032020-01-01T00:00:00Z"`, `"2020\u002d01-01T00:00:00Z"`, `"2020-01-01\u005400:00:00Z"`, `"2020-01-01T00:00:00\u005a"`,
		`"2020-01-01T00:00:00.000Z"`, `"\u0032020-01-01T00:00:00.000Z"`, `"2020-01-01T00:00:00.000\u005a"`, `"2020-01-01 00:00:00"`, `"2020-01-01 00:00:0\u0030"`, `"2020-01-01\u002000:00:00"`,
		`"2020-01-01"`, `"2020\u002d01-01"`, `"2020-01-01 a"`, `"2020-01-01 \u0061"`, `1577836800`, `"1577836800"`, `"157783680\u0030"`,
		`"1970-01-01T00:00:00Z"`, `"\u0031970-01-01T00:00:00Z"`, `"2106-02-07T06:28:15Z"`, `"2106-02-07T06:28:15\u005a"`,
		`"1900-01-01T00:00:00Z"`, `"\u0031900-01-01T00:00:00Z"`, `"2299-12-31T23:59:59Z"`, `"\u0032299-12-31T23:59:59Z"`,
		`42`, `42.0`, `4.2e1`, `"42"`, `"4\u0032"`, `1.50`, `"1.50"`, `"1.5\u0030"`, `true`, `"true"`, `"tru\u0065"`, `"a/b"`, `"a\/b"`,
	}
	tests := []struct {
		typ, in  string // the value's text goes where in has its %s
		declines bool
	}{
		{"Variant(DateTime, String)", `%s`, false},
		{"Variant(DateTime64(3), String)", `%s`, false},
		{"Variant(Date, LowCardinality(String))", `%s`, false},
		{"Variant(UInt64, Float64, String)", `%s`, false},
		{"Array(Variant(DateTime, String))", `[%s, "1900-01-01 00:00:00", "2020-01-01T00:00:0\u0030Z"]`, false},
		{"Tuple(a Variant(DateTime, String), b UInt8)", `{"b": 7, "a": %s}`, false},
		{"Map(String, Variant(DateTime, String))", `{"k": %s}`, false},
		{"Variant(Array(DateTime), Array(String))", `[%s]`, false},
		{"Variant(Map(DateTime, UInt8), Map(String, UInt8))", `{%s: 1}`, false},
		{"Tuple(Variant(Map(DateTime, UInt8), Map(String, UInt8)), UInt8)", `[{%s: 1}, 7]`, true},
		{"JSON(t Variant(DateTime, String))", `{"t": %s}`, false},
		{"JSON(t DateTime)", `{"t": %s}`, false},
		{"JSON(t DateTime64(3))", `{"t": %s}`, false},
		{"Variant(JSON, DateTime)", `{"t": %s}`, true},
		{"Dynamic", `%s`, false},
		{"Variant(DateTime, JSON, String)", `%s`, true},
		{"Variant(DateTime, Enum8('2020-01-01T00:00:00Z' = 1, '42' = 2))", `%s`, true},
	}
	for _, zone := range []string{"", "America/New_York"} {
		t.Run("session_timezone="+zone, func(t *testing.T) {
			settings := InsertSettings()
			if zone != "" {
				settings["session_timezone"] = zone
			}
			var schemas []*discovery.TableSchema
			for i, tt := range tests {
				for _, name := range []string{"direct", "stored"} {
					ch.do(fmt.Sprintf("CREATE OR REPLACE TABLE %s%d (id UInt32, v %s) ENGINE = Memory", name, i, tt.typ), nil, nil)
				}
				schemas = append(schemas, ch.schema(fmt.Sprintf("stored%d", i)))
			}
			eng := testEngine(t)
			eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), strings.TrimSpace(ch.do("SELECT timezone()", settings, nil)), schemas)
			for i, tt := range tests {
				tbl := tableOf(t, eng, tenant.Default, fmt.Sprintf("stored%d", i))
				sent := map[int]string{}
				for id, text := range texts {
					if strings.Contains(tt.in, "%s:") && text[0] != '"' {
						continue // no key
					}
					if zone != "" && strings.HasPrefix(tt.typ, "JSON(") && strings.HasPrefix(text, `"20`) && !strings.Contains(text, "Z") && !strings.Contains(text, `\u005a`) {
						continue // the INSERT reads it in the server's zone there, whatever the session's is
					}
					name := tt.typ + ": " + text
					body := fmt.Sprintf(`{"id": %d, "v": `+tt.in+"}\n", id, text)
					b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(body))
					require.NoError(t, err)
					declined := len(b.Rows) == 1 && b.Rows[0].Line == nil
					if declined {
						require.True(t, tt.declines && b.Rows[0].Declined, "%s: %s", name, b.Rows[0].Message)
						continue
					}
					status, answer := ch.try(fmt.Sprintf("INSERT INTO direct%d FORMAT JSONEachRow\n%s", i, body), settings)
					if status != http.StatusOK {
						require.NotNil(t, b.Refused, "%s: %s", name, answer)
						continue
					}
					require.Nil(t, b.Refused, name)
					require.Len(t, b.Rows, 1, name)
					ch.do(fmt.Sprintf("INSERT INTO stored%d FORMAT JSONCompactEachRow\n%s\n", i, storedLine(t, b.Columns, b.Rows[0])), settings, nil)
					sent[id] = text
				}
				value := func(table string) []string {
					return ch.lines(fmt.Sprintf("SELECT id, hex(formatRow('RowBinary', v)), toString(v) FROM %s%d ORDER BY id", table, i), nil)
				}
				direct, stored := value("direct"), value("stored")
				require.Len(t, stored, len(sent), tt.typ)
				require.Equal(t, direct, stored, "%s: %v", tt.typ, sent)
				require.Greater(t, len(sent), len(texts)/4, "%s: stored", tt.typ)
			}
		})
	}
}
