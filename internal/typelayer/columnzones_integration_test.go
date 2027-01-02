//go:build integration

package typelayer

import (
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIntegration_TablesInTwoZones: a column without a zone keeps the one of whoever made
// it, so a tenant whose user has a zone of its own can have tables in two. An expression
// over one computes in its table's, whichever the tenant's other tables are in, and after
// the table is loaded in another.
func TestIntegration_TablesInTwoZones(t *testing.T) {
	const serverZone, userZone = "Asia/Tokyo", "America/New_York"
	ch := startZonedClickHouse(t, serverZone)
	user := map[string]string{"session_timezone": userZone}
	const columns = `id UInt8, ts DateTime, ms Nullable(DateTime64(3)), a Array(DateTime), m Map(DateTime, UInt8), tu Tuple(x UInt8, t DateTime), v Variant(DateTime, UInt8), j JSON(t DateTime),
		h UInt8 DEFAULT toHour(ts), day Date DEFAULT toDate(ms), ha UInt8 DEFAULT toHour(a[1]), hm UInt8 DEFAULT toHour(mapKeys(m)[1]), ht UInt8 DEFAULT toHour(tu.t), hv String DEFAULT toString(v), hj UInt8 DEFAULT toHour(j.t),
		raw DateTime EPHEMERAL, al DateTime ALIAS ts, tz String DEFAULT timezone(), text String DEFAULT toString(ts), mat UInt8 MATERIALIZED toHour(ts), CONSTRAINT late CHECK toHour(ts) < 24`
	for name, settings := range map[string]map[string]string{"own": user, "others": nil, "mixed": nil} {
		for _, table := range []string{name, name + "_direct"} {
			ch.do("CREATE TABLE "+table+" ("+columns+") ENGINE = MergeTree ORDER BY id", settings, nil)
			if name == "mixed" {
				ch.do("ALTER TABLE "+table+" ADD COLUMN late DateTime", user, nil)
			}
		}
	}
	ch.do("CREATE TABLE sink ("+columns+") ENGINE = Null", user, nil)
	ch.do("CREATE MATERIALIZED VIEW sink_rows ENGINE = MergeTree ORDER BY id AS SELECT * FROM sink", nil, nil)
	conn, err := clickhouse.Open(&clickhouse.Options{
		Protocol: clickhouse.HTTP, Addr: []string{strings.TrimPrefix(ch.url, "http://")}, Auth: clickhouse.Auth{Database: "default", Username: "default", Password: "test"},
		Settings: clickhouse.Settings{"session_timezone": userZone, "empty_result_for_aggregation_by_empty_set": 1}, // as its profile sets them
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	eng := testEngine(t)
	sr := discovery.NewSchemaRegistry(func() (driver.Conn, string) { return conn, "default" }, tenant.Default, func(tenant.ID) time.Duration { return time.Hour })
	sr.OnRefresh(func(version, tz string, tables []*discovery.TableSchema) {
		eng.Bind(tenant.Default, version, tz, tables)
	})

	var body strings.Builder
	for i, v := range []string{"2020-01-01 00:00:00", "2020-07-01 12:30:00", "2020-01-01 23:30:00", "2020-01-01T15:30:00Z"} {
		fmt.Fprintf(&body, `{"id":%d,"ts":"%s","ms":"%s","a":["%s"],"m":{"%s":1},"tu":{"x":1,"t":"%s"},"v":"%s","j":{"t":"%s"}}`+"\n", i, v, v, v, v, v, v, v)
	}
	as := func(settings map[string]string) map[string]string {
		all := maps.Clone(settings)
		all["session_timezone"] = userZone
		return all
	}
	agrees := func(t *testing.T, name string) {
		tbl := tableOf(t, eng, tenant.Default, name)
		export := exported(t, tbl, body.String())
		for _, table := range []string{name, name + "_direct"} {
			ch.do("TRUNCATE TABLE "+table, nil, nil)
		}
		ch.do("INSERT INTO "+name+" ("+strings.Join(tbl.WireColumns, ", ")+") FORMAT JSONCompactEachRow\n"+strings.Join(export, "\n"), as(InsertSettings()), nil)
		ch.do("INSERT INTO "+name+"_direct FORMAT JSONEachRow\n"+body.String(), as(InsertSettings()), nil)
		for _, c := range sr.Get(name).Columns {
			if c.DefaultKind == "EPHEMERAL" {
				continue
			}
			assert.Equal(t, ch.lines("SELECT "+c.Name+" FROM "+name+"_direct ORDER BY id", nil), ch.lines("SELECT "+c.Name+" FROM "+name+" ORDER BY id", nil), "%s: %s %s", name, c.Name, c.DefaultExpression)
		}
		assert.Equal(t, ch.lines("SELECT "+strings.Join(tbl.WireColumns, ", ")+" FROM "+name+"_direct ORDER BY id", nil), export, "%s: an event is the stored row", name)
	}

	ctx, logs := t.Context(), logtest.Capture(t, slog.LevelWarn)
	require.NoError(t, sr.Refresh(ctx))
	assert.Equal(t, []string{userZone, "", ""}, []string{sr.Get("own").ColumnsTimezone, sr.Get("others").ColumnsTimezone, sr.Get("mixed").ColumnsTimezone})
	for _, name := range []string{"own", "others", "mixed"} {
		t.Run(name, func(t *testing.T) { agrees(t, name) })
	}
	t.Run("a Null table", func(t *testing.T) {
		assert.Equal(t, userZone, sr.Get("sink").ColumnsTimezone)
		ch.do("INSERT INTO sink FORMAT JSONEachRow\n"+body.String(), as(InsertSettings()), nil)
		assert.Equal(t, ch.lines("SELECT * FROM sink_rows ORDER BY id", nil), exported(t, tableOf(t, eng, tenant.Default, "sink"), body.String()))
	})
	require.NoError(t, sr.Refresh(ctx))
	assert.Equal(t, 1, strings.Count(logs.String(), `"table":"mixed"`), logs.String())

	for _, table := range []string{"own", "own_direct"} {
		ch.do("DETACH TABLE "+table, nil, nil)
		ch.do("ATTACH TABLE "+table, nil, nil)
	}
	require.NoError(t, sr.Refresh(ctx))
	assert.Empty(t, sr.Get("own").ColumnsTimezone)
	t.Run("own, loaded in the server's zone", func(t *testing.T) { agrees(t, "own") })
}
