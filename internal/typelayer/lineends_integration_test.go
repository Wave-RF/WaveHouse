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

// TestIntegration_TSVLinesEndingInCRLF: a "\r" before the end of a later line is the
// last field's byte, whatever backslashes or escape stand before it, as an INSERT of the
// same body reads it. ClickHouse refuses it only in the first line, the header's where
// there is one, and so does the ingest.
func TestIntegration_TSVLinesEndingInCRLF(t *testing.T) {
	t.Parallel()
	ch := startZonedClickHouse(t, "UTC")
	later := func(end string) string {
		var b strings.Builder
		for i, before := range []string{"", `\`, `\\`, `\\\`, `\\\\`, `\x4`, `\x4\`, `\xg`, `\\x4`, `\N`, ""} {
			fmt.Fprintf(&b, "%d\ta%s%s", i+2, before, end)
		}
		return b.String()
	}
	tests := []struct {
		name, format, body string
		refused            bool
	}{
		{"later lines", "TSV", "1\tx\n" + later("\r\n"), false},
		{"later lines under a header", "TSVWithNames", "id\tv\n" + later("\r\n"), false},
		{"later lines under a detected header", "TSV", "id\tv\n" + later("\r\n"), false},
		{"the first line", "TSV", "1\tx\r\n" + later("\n"), true},
		{"the first line, after a backslash", "TSV", "1\tx\\\r\n" + later("\n"), true},
		{"every line", "TSV", "1\tx\r\n" + later("\r\n"), true},
		{"the header", "TSVWithNames", "id\tv\r\n" + later("\n"), true},
		{"every line and the header", "TSVWithNames", "id\tv\r\n" + later("\r\n"), true},
	}
	formats := map[string]Format{"TSV": FormatTSV, "TSVWithNames": FormatTSVWithNames}
	types := []string{"String", "Nullable(String)", "LowCardinality(String)", "Dynamic", "Variant(DateTime, String)"}
	var schemas []*discovery.TableSchema
	for i, typ := range types {
		for _, name := range []string{"direct", "stored"} {
			ch.do(fmt.Sprintf("CREATE TABLE %s%d (id UInt32, v %s) ENGINE = Memory", name, i, typ), nil, nil)
		}
		schemas = append(schemas, ch.schema(fmt.Sprintf("stored%d", i)))
	}
	eng := testEngine(t)
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", schemas)
	for i, typ := range types {
		tbl := tableOf(t, eng, tenant.Default, fmt.Sprintf("stored%d", i))
		contents := func(table string) []string {
			return ch.lines(fmt.Sprintf("SELECT id, hex(formatRow('RowBinary', v)) FROM %s%d ORDER BY id", table, i), nil)
		}
		for _, tt := range tests {
			ch.do(fmt.Sprintf("TRUNCATE TABLE direct%d", i), nil, nil)
			status, answer := ch.try(fmt.Sprintf("INSERT INTO direct%d FORMAT %s\n%s", i, tt.format, tt.body), InsertSettings())
			require.Equal(t, tt.refused, status != http.StatusOK, "%s: %s", tt.name, answer)
			for _, window := range []Limits{{}, {Bytes: 1 << 20, Records: 1}, {Bytes: 1 << 20, Records: 3}} {
				name := fmt.Sprintf("%s, %s, %s, window %+v", typ, tt.format, tt.name, window)
				b, err := tbl.IngestWith(formats[tt.format], IngestOptions{Window: window}, []byte(tt.body))
				require.NoError(t, err)
				if tt.refused {
					require.NotNil(t, b.Refused, name)
					require.Contains(t, answer, fmt.Sprintf("Code: %d.", b.Refused.Code), name)
					continue
				}
				require.Nil(t, b.Refused, name)
				require.Empty(t, b.Declined, name)
				var rows strings.Builder
				for _, r := range b.Rows {
					require.NotNil(t, r.Line, "%s: %s", name, r.Message)
					fmt.Fprintf(&rows, "%s\n", storedLine(t, b.Columns, r))
				}
				ch.do(fmt.Sprintf("TRUNCATE TABLE stored%d", i), nil, nil)
				ch.do(fmt.Sprintf("INSERT INTO stored%d FORMAT JSONCompactEachRow\n%s", i, rows.String()), InsertSettings(), nil)
				require.Equal(t, contents("direct"), contents("stored"), name)
			}
		}
	}
}
