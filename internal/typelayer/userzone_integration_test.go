//go:build integration

package typelayer

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
)

// TestIntegration_UserZoneAgreesWithClickHouse: where the tenant's user has a zone of its
// own, ClickHouse reads a time without a zone in that one, and computes with a zone-less
// column in the one the server loaded the table in. A record is stored as the server's
// own INSERT stores it, and a row filter and an insert check admit what its WHERE does.
func TestIntegration_UserZoneAgreesWithClickHouse(t *testing.T) { //nolint:tparallel // its subtests fill the same tables in turn
	t.Parallel()
	const serverZone = "Asia/Tokyo"
	ch := startZonedClickHouse(t, serverZone)
	columns := []string{
		"id UInt8", "ts DateTime", "ms DateTime64(3)", "nts Nullable(DateTime)", "utc DateTime('UTC')", "s String", "day Date",
		"a Array(DateTime)", "tu Tuple(DateTime, UInt8)", "m Map(String, DateTime)", "mk Map(DateTime, UInt8)", "va Variant(DateTime, String)", "dy Dynamic",
		"j JSON", "jt JSON(t DateTime)", "jms JSON(t DateTime64(3))", "ja Array(JSON(t DateTime))",
		"tz String DEFAULT timezone()", "d_day Date DEFAULT toDate(ts)", "d_hour UInt8 DEFAULT toHour(ts)", "d_start DateTime DEFAULT toStartOfDay(ts)",
		"d_text String DEFAULT toString(ts)", "d_format String DEFAULT formatDateTime(ts, '%F %T')", "d_next DateTime DEFAULT ts + INTERVAL 1 DAY", "d_month UInt32 DEFAULT toYYYYMM(ms)",
		"d_literal DateTime DEFAULT '2020-01-01 00:00:00'", "d_call DateTime DEFAULT toDateTime('2020-01-01 00:00:00')", "d_read DateTime DEFAULT toDateTime(s)", "d_cast DateTime DEFAULT s",
		"d_best DateTime DEFAULT parseDateTimeBestEffort(s)", "d_of_day DateTime DEFAULT toDateTime(day)", "d_make DateTime DEFAULT makeDateTime(2020, 1, 1, 0, 0, 0)", "d_eq UInt8 DEFAULT ts = '2020-01-01 00:00:00'",
		"d_ge UInt8 DEFAULT ts >= '2020-01-01 00:00:00'", "d_in UInt8 DEFAULT ts IN ('2020-01-01 00:00:00')", "d_tuple UInt8 DEFAULT toHour(tu.1)", "d_array UInt8 DEFAULT toHour(a[1])", "d_path UInt8 DEFAULT toHour(jt.t)",
		"d_date Date DEFAULT ts", "d_utc UInt8 DEFAULT toHour(utc)", "d_number UInt8 DEFAULT toHour(toDateTime(1577836800))",
		"m_day Date MATERIALIZED toDate(ts)", "m_hour UInt8 MATERIALIZED toHour(ms)", "m_ts DateTime MATERIALIZED toStartOfDay(ts)",
	}
	var body strings.Builder
	times := []string{"2020-01-01 00:00:00", "2020-07-01 12:30:00", "2020-01-01 23:30:00", "2020-01-01T00:00:00Z", "2020-01-01T01:30:00+09:00", "2020-03-08 02:30:00", "2020-11-01 01:30:00"}
	for i, v := range times {
		b, err := json.Marshal(map[string]any{
			"id": i, "ts": v, "ms": v, "nts": v, "utc": v, "s": "2020-01-01 00:00:00", "day": "2020-01-01",
			"a": []any{v}, "tu": []any{v, 1}, "m": map[string]any{"k": v}, "mk": map[string]any{v: 1}, "va": v, "dy": v,
			"j": map[string]any{"t": v}, "jt": map[string]any{"t": v}, "jms": map[string]any{"t": v}, "ja": []any{map[string]any{"t": v}},
		})
		require.NoError(t, err)
		body.Write(append(b, '\n'))
	}
	var filters [][]Predicate
	for _, col := range []string{"ts", "ms", "nts", "utc", "d_start", "m_ts"} {
		for _, v := range []string{"2020-01-01 00:00:00", "2020-07-01 12:30:00", "2020-01-01 05:00:00", "2019-12-31 15:00:00"} {
			for _, op := range []string{"=", "!=", "<", ">="} {
				filters = append(filters, []Predicate{{Column: col, Op: op, Values: []string{v}}})
			}
		}
		filters = append(filters, []Predicate{{Column: col, Op: "in", Values: []string{"2020-01-01 00:00:00", "2020-01-01 23:30:00", "2019-12-31 15:00:00"}}})
	}
	for _, v := range []string{"2019-12-31", "2020-01-01", "2020-01-02"} {
		for _, col := range []string{"day", "d_day", "m_day", "d_date"} {
			filters = append(filters, []Predicate{{Column: col, Op: "=", Values: []string{v}}}, []Predicate{{Column: col, Op: ">", Values: []string{v}}})
		}
	}
	for _, v := range []string{"0", "5", "9", "14", "15", "19"} {
		filters = append(filters, []Predicate{{Column: "d_hour", Op: "=", Values: []string{v}}}, []Predicate{{Column: "m_hour", Op: "=", Values: []string{v}}})
	}
	filters = append(filters, []Predicate{{Column: "tz", Op: "=", Values: []string{"America/New_York"}}}, []Predicate{{Column: "tz", Op: "=", Values: []string{serverZone}}})

	for _, name := range []string{"stored", "direct"} {
		ch.do("CREATE TABLE "+name+" ("+strings.Join(columns, ", ")+") ENGINE = MergeTree ORDER BY id", nil, nil)
	}
	version := strings.TrimSpace(ch.do("SELECT version()", nil, nil))
	for _, userZone := range []string{serverZone, "America/New_York", "Pacific/Kiritimati", "UTC"} {
		t.Run(userZone, func(t *testing.T) {
			as := func(settings map[string]string) map[string]string {
				all := maps.Clone(settings)
				all["session_timezone"] = userZone
				return all
			}
			ask := func(sql string, params map[string]string) []string {
				out := strings.TrimSuffix(ch.do(sql+" FORMAT JSONCompactEachRow", as(map[string]string{"date_time_output_format": "iso", "output_format_json_escape_forward_slashes": "0"}), params), "\n")
				if out == "" {
					return []string{}
				}
				return strings.Split(out, "\n")
			}
			schema := ch.schema("stored")
			schema.Timezone = strings.TrimSpace(ch.do("SELECT timezone()", as(map[string]string{}), nil))
			tableZone := strings.TrimSpace(ch.do("SELECT timezoneOf((SELECT metadata_modification_time FROM system.tables WHERE 0))", as(map[string]string{}), nil))
			require.Equal(t, []string{userZone, serverZone}, []string{schema.Timezone, tableZone}, "what discovery reads")
			eng := testEngine(t)
			eng.Bind("acme", version, tableZone, []*discovery.TableSchema{schema})
			tbl := tableOf(t, eng, "acme", "stored")
			export := exported(t, tbl, body.String())

			for _, name := range []string{"stored", "direct"} {
				ch.do("TRUNCATE TABLE "+name, nil, nil)
			}
			ch.do("INSERT INTO stored ("+strings.Join(tbl.WireColumns, ", ")+") FORMAT JSONCompactEachRow\n"+strings.Join(export, "\n"), as(InsertSettings()), nil)
			ch.do("INSERT INTO direct FORMAT JSONEachRow\n"+body.String(), as(InsertSettings()), nil)
			for _, c := range schema.Columns {
				want := ask("SELECT "+c.Name+" FROM direct ORDER BY id", nil)
				assert.Equal(t, want, ask("SELECT "+c.Name+" FROM stored ORDER BY id", nil), "%s %s %s", c.Name, c.Type, c.DefaultExpression)
			}
			assert.Equal(t, ask("SELECT "+strings.Join(tbl.WireColumns, ", ")+" FROM direct ORDER BY id", nil), export, "an event is the stored row")

			records := strings.SplitAfter(body.String(), "\n")
			for _, preds := range filters {
				expr, params, ok := tbl.render(preds)
				require.True(t, ok, "%v", preds)
				want := ask("SELECT id FROM direct WHERE "+expr+" ORDER BY id", params)
				stream, checked := []string{}, []string{}
				for i, line := range export {
					row, err := tbl.ParseRow(tbl.WireColumns, []byte(line))
					require.NoError(t, err)
					if visible, reason := row.VisibleWithReason(preds); visible {
						stream = append(stream, fmt.Sprintf("[%d]", i))
					} else {
						assert.Equal(t, ReasonFilter, reason, "WHERE %s %v", expr, params)
					}
					row.Close()
					batch, err := tbl.Ingest(FormatJSONEachRow, []byte(records[i]), preds...)
					require.NoError(t, err)
					if checkReasons(t, batch)[0] == "" {
						checked = append(checked, fmt.Sprintf("[%d]", i))
					}
				}
				assert.Equal(t, want, stream, "the stream's filter and WHERE %s %v", expr, params)
				assert.Equal(t, want, checked, "the insert check and WHERE %s %v", expr, params)
			}
		})
	}
}
