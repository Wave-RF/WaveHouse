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
		ch.do("CREATE TABLE free_"+name+" (s Dynamic) ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE two_"+name+" (s UInt32, d Dynamic) ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE end_"+name+" (d Dynamic, s String) ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE tuple_"+name+" (s String, t Tuple(a UInt8, b Nullable(String))) ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE point_"+name+" (s String, t Point) ENGINE = Memory", nil, nil)
		ch.do("CREATE TABLE inner_"+name+" (s String, t Tuple(a UInt8, b Tuple(c UInt8, d Dynamic))) ENGINE = Memory", nil, nil)
	}
	eng := testEngine(t)
	eng.Bind(tenant.Default, strings.TrimSpace(ch.do("SELECT version()", nil, nil)), "UTC", []*discovery.TableSchema{ch.schema("stored"), ch.schema("one_stored"), ch.schema("free_stored"), ch.schema("two_stored"), ch.schema("end_stored"), ch.schema("tuple_stored"), ch.schema("inner_stored"), ch.schema("point_stored")})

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
	for _, end := range []string{"\r\n", "\n\r"} {
		for _, format := range []Format{FormatCSV, FormatCSVWithNames} {
			for table, bodies := range map[string][]string{
				"one_stored":  {"s||a|||\"b\"||\"c\"|d|", "\"s\"|a||\"b\"|||c|d|"},
				"free_stored": {"s||20.0|||\"20.0\"||\"b\"|c|", "\"s\"|20.0||\"b\"|||20.0|c|"},
				"two_stored":  {"s,d|1,20.0|2,|3,\"20.0\"|4,b|5,20.0|", "d,s|20.0,1|,2|\"20.0\",3|b,4|20.0,5|"},
			} {
				for _, lines := range bodies {
					header, records, _ := strings.Cut(strings.ReplaceAll(lines, "|", end), end)
					tc := headerCase{name: fmt.Sprintf("%s: %q, %q", table, lines, end), format: format}
					check(table, tc, header+end+strings.Repeat(records, 3))
					if format == FormatCSV && !strings.HasPrefix(header, "d") {
						check(table, tc, strings.Repeat(records, 3))
					}
				}
			}
		}
	}
	// An empty last element of a Tuple takes what the next line starts with, and only the last
	// record of a body can end with one.
	long := strings.Repeat("y", 60)
	for _, tc := range []struct {
		table, body string
		refused     bool
	}{
		{"tuple_stored", long + ",3,\nb,3,7\nc,3,7\n", true},
		{"tuple_stored", "a,3,7\n" + long + ",3,\n" + long + ",3,\n", true},
		{"tuple_stored", long + ",3,\n7\nc,3,8\n", false},
		{"tuple_stored", long + ",3,\n\n7\n" + long + ",3,\n", false},
		{"tuple_stored", long + ",\n3,7\nc,3,8\n", true},
		{"tuple_stored", long + ",\nc,3,8\n", false},
		{"point_stored", long + ",3,\n7\nc,3,8\n", false},
		{"point_stored", long + ",3,\nc,3,8\n", true},
		{"inner_stored", long + ",3,4,\nb,3,4,7\n", true},
		{"inner_stored", "a,3,4,7\nb,3,4,8\n" + long + ",3,4,\n", false},
	} {
		for format, header := range map[Format]string{FormatCSV: "", FormatCSVWithNames: "s,t\n"} {
			check(tc.table, headerCase{name: fmt.Sprintf("%q", header+tc.body), format: format, refused: tc.refused}, header+tc.body)
		}
	}
	// Blanks after the last field of a body are its own, unless a line end follows.
	for _, end := range []string{"", " ", "\t", " \t ", "\r", " \r", " \n", "\t\r\n", " \n\r"} {
		for _, body := range []string{"null,s", "7,s", "null,\"s\"", "null,", "7,a\n20.0,b \n\"[1,'x']\",s", "s,d\nv,null"} {
			refused := strings.ContainsAny(body[len(body)-1:], `",`) && strings.HasSuffix(end, "\r") && !strings.Contains(end, "\n")
			check("end_stored", headerCase{name: fmt.Sprintf("%q", body+end), format: FormatCSV, refused: refused}, body+end)
			if !strings.HasPrefix(body, "s,d") {
				body = "d,s\n" + body
			}
			check("end_stored", headerCase{name: fmt.Sprintf("%q", body+end), format: FormatCSVWithNames, refused: refused}, body+end)
		}
	}
}
