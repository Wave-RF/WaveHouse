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
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_Header: what is stored of a body with a header is what an INSERT of the
// same body stores, in one window and in several, and a body whose header is not plain
// stores nothing.
func TestIntegration_Header(t *testing.T) {
	ch := startZonedClickHouse(t, "UTC")
	var columns []string
	for _, c := range headerColumns {
		columns = append(columns, chsql.QuoteIdent(c.Name)+" "+c.Type)
	}
	for _, name := range []string{"direct", "stored"} {
		ch.do("CREATE TABLE "+name+" ("+strings.Join(columns, ", ")+") ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE one_"+name+" (s String) ENGINE = Memory", nil, nil)
	}
	eng := testEngine(t)
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", []*discovery.TableSchema{ch.schema("stored"), ch.schema("one_stored")})

	formats := map[Format]string{FormatCSV: "CSV", FormatCSVWithNames: "CSVWithNames", FormatTSV: "TSV", FormatTSVWithNames: "TSVWithNames"}
	list := func(columns []string) string {
		if columns == nil {
			return ""
		}
		quoted := make([]string, len(columns))
		for i, name := range columns {
			quoted[i] = chsql.QuoteIdent(name)
		}
		return " (" + strings.Join(quoted, ", ") + ")"
	}
	contents := func(table string) []string {
		return ch.lines("SELECT hex(formatRow('RowBinary', *)) FROM "+table, map[string]string{"max_threads": "1"})
	}
	check := func(table string, tc headerCase, body string) {
		direct := strings.Replace(table, "stored", "direct", 1)
		ch.do("TRUNCATE TABLE "+direct, nil, nil)
		settings := InsertSettings()
		settings["input_format_skip_unknown_fields"] = "0"
		status, answer := ch.try(fmt.Sprintf("INSERT INTO %s%s FORMAT %s\n%s", direct, list(tc.columns), formats[tc.format], body), settings)
		if tc.declined == "" {
			require.Equal(t, tc.refused, status != http.StatusOK, "%s, %s: %s", tc.name, formats[tc.format], answer)
		}
		for _, window := range []Limits{{}, {Bytes: 1 << 20, Records: 1}, {Bytes: 1 << 20, Records: 3}, {Bytes: 30, Records: 1000}} {
			name := fmt.Sprintf("%s, %s, window %+v", tc.name, formats[tc.format], window)
			b, err := eng.IngestRole(t.Context(), tenant.Default, table, RoleShape{Columns: tc.columns}, tc.format, IngestOptions{Window: window}, []byte(body))
			require.NoError(t, err)
			if tc.declined != "" {
				assert.Equal(t, tc.declined, b.Declined, name)
				assert.Empty(t, b.Rows, name)
				continue
			}
			if tc.refused {
				require.NotNil(t, b.Refused, name)
				assert.Contains(t, answer, fmt.Sprintf("Code: %d.", b.Refused.Code), name)
				continue
			}
			require.Nil(t, b.Refused, name)
			require.Empty(t, b.Declined, name)
			var rows strings.Builder
			for _, r := range b.Rows {
				require.NotNil(t, r.Line, "%s: %s", name, r.Message)
				fmt.Fprintf(&rows, "%s\n", storedLine(t, b.Columns, r))
			}
			ch.do("TRUNCATE TABLE "+table, nil, nil)
			ch.do(fmt.Sprintf("INSERT INTO %s%s FORMAT JSONCompactEachRow\n%s", table, list(b.Columns), rows.String()), InsertSettings(), nil)
			assert.Equal(t, contents(direct), contents(table), name)
		}
	}
	for _, tc := range headerCases() {
		check("stored", tc, tc.body(40))
	}
	// A blank line is a record where a table has one String column.
	for format := range formats {
		for _, header := range []string{"s\n", ""} {
			if header == "" && format != FormatCSV && format != FormatTSV {
				continue
			}
			for _, records := range []string{"\n\n\n\n\n\n\n", "a\n\n\nb\n\n\nc\n\n\n", "\na\n\nb\n\nc\n\n", "a\nString\n\nDate\n\ns\n"} {
				check("one_stored", headerCase{name: fmt.Sprintf("%q after %q", records, header), format: format}, header+strings.Repeat(records, 3))
			}
		}
	}
}
