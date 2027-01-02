//go:build integration

package typelayer

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// withStates is whether the tests have a table with an AggregateFunction column: where the
// pinned server is not 26.8, it is not asked there.
var withStates = chversion.Line(chversion.Test) == "26.8"

// zonedTenant is the default tenant of a server, discovered as a user with a zone of its own.
type zonedTenant struct {
	ch   *zonedCH
	eng  *Engine
	sr   *discovery.SchemaRegistry
	zone string
}

func newZonedTenant(t *testing.T, ch *zonedCH, zone, user string) *zonedTenant {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Protocol: clickhouse.HTTP, Addr: []string{strings.TrimPrefix(ch.url, "http://")}, Auth: clickhouse.Auth{Database: "default", Username: user, Password: "test"},
		Settings: clickhouse.Settings{"session_timezone": zone, "empty_result_for_aggregation_by_empty_set": 1}, // as its profile sets them
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	z := &zonedTenant{ch: ch, eng: testEngine(t), zone: zone}
	z.sr = discovery.NewSchemaRegistry(func() (driver.Conn, string) { return conn, "default" }, tenant.Default, func(tenant.ID) time.Duration { return time.Hour })
	z.sr.OnRefresh(func(version, tz string, tables []*discovery.TableSchema) {
		z.eng.Bind(tenant.Default, version, tz, tables)
	})
	return z
}

func (z *zonedTenant) insert(table, format, body string) {
	settings := InsertSettings()
	settings["session_timezone"] = z.zone
	z.ch.do("INSERT INTO "+table+" FORMAT "+format+"\n"+body, settings, nil)
}

// agrees asserts that name stores of body what an INSERT of it stores in its twin,
// name_direct, and that the events are those rows.
func (z *zonedTenant) agrees(t *testing.T, name, body string) {
	t.Helper()
	tbl, err := z.eng.Table(tenant.Default, name)
	require.NoError(t, err)
	defer tbl.Release()
	export := exported(t, tbl, body)
	for _, table := range []string{name, name + "_direct"} {
		z.ch.do("TRUNCATE TABLE "+table, nil, nil)
	}
	wire := strings.Join(tbl.WireColumns, ", ")
	z.insert(name+" ("+wire+")", "JSONCompactEachRow", strings.Join(export, "\n"))
	z.insert(name+"_direct", "JSONEachRow", body)
	for _, c := range z.sr.Get(name).Columns {
		if c.DefaultKind == "EPHEMERAL" {
			continue
		}
		assert.Equal(t, z.ch.lines("SELECT "+c.Name+" FROM "+name+"_direct ORDER BY id", nil), z.ch.lines("SELECT "+c.Name+" FROM "+name+" ORDER BY id", nil), "%s: %s %s", name, c.Name, c.DefaultExpression)
	}
	assert.Equal(t, z.ch.lines("SELECT "+wire+" FROM "+name+"_direct ORDER BY id", nil), export, "%s: an event is the stored row", name)
}

// refuses asserts that name is unavailable until an operator acts, with a cause that has each
// of parts.
func (z *zonedTenant) refuses(t *testing.T, name string, parts ...string) {
	t.Helper()
	_, err := z.eng.Table(tenant.Default, name)
	var gone *Unavailable
	require.ErrorAs(t, err, &gone, name)
	assert.True(t, gone.Standing, name)
	for _, part := range append(parts, "a time zone") {
		assert.Contains(t, gone.Cause, part, name)
	}
}

// reload has ClickHouse load a table again, in the server's zone.
func (ch *zonedCH) reload(tables ...string) {
	for _, table := range tables {
		ch.do("DETACH TABLE "+table, nil, nil)
		ch.do("ATTACH TABLE "+table, nil, nil)
	}
}

// TestIntegration_TablesInTwoZones: a column without a zone keeps the one of whoever made
// it, so a tenant whose user has a zone of its own can have tables in two. An expression
// over one computes in its table's, whichever the tenant's other tables are in, and after
// the table is loaded in another.
func TestIntegration_TablesInTwoZones(t *testing.T) { //nolint:tparallel // its subtests load one table in turn
	t.Parallel()
	const serverZone, userZone = "Asia/Tokyo", "America/New_York"
	ch := startZonedClickHouse(t, serverZone)
	user := map[string]string{"session_timezone": userZone}
	const columns = `id UInt8, ts DateTime, ms Nullable(DateTime64(3)), a Array(DateTime), m Map(DateTime, UInt8), tu Tuple(x UInt8, t DateTime), v Variant(DateTime, UInt8), j JSON(t DateTime),
		h UInt8 DEFAULT toHour(ts), day Date DEFAULT toDate(ms), ha UInt8 DEFAULT toHour(a[1]), hm UInt8 DEFAULT toHour(mapKeys(m)[1]), ht UInt8 DEFAULT toHour(tu.t), hv String DEFAULT toString(v), hj UInt8 DEFAULT toHour(j.t),
		raw DateTime EPHEMERAL, al DateTime ALIAS ts, tz String DEFAULT timezone(), text String DEFAULT toString(ts), mat UInt8 MATERIALIZED toHour(ts), CONSTRAINT late CHECK toHour(ts) < 24`
	for name, settings := range map[string]map[string]string{"own": user, "others": nil} {
		for _, table := range []string{name, name + "_direct"} {
			ch.do("CREATE TABLE "+table+" ("+columns+") ENGINE = MergeTree ORDER BY id", settings, nil)
		}
	}
	ch.do("CREATE TABLE sink ("+columns+") ENGINE = Null", user, nil)
	ch.do("CREATE MATERIALIZED VIEW sink_rows ENGINE = MergeTree ORDER BY id AS SELECT * FROM sink", nil, nil)
	z := newZonedTenant(t, ch, userZone, "default")

	var body strings.Builder
	for i, v := range []string{"2020-01-01 00:00:00", "2020-07-01 12:30:00", "2020-01-01 23:30:00", "2020-01-01T15:30:00Z"} {
		fmt.Fprintf(&body, `{"id":%d,"ts":"%s","ms":"%s","a":["%s"],"m":{"%s":1},"tu":{"x":1,"t":"%s"},"v":"%s","j":{"t":"%s"}}`+"\n", i, v, v, v, v, v, v, v)
	}
	require.NoError(t, z.sr.Refresh(t.Context()))
	assert.Equal(t, []string{userZone, "", userZone}, []string{z.sr.Get("own").ColumnsTimezone, z.sr.Get("others").ColumnsTimezone, z.sr.Get("sink").ColumnsTimezone})
	t.Run("own", func(t *testing.T) { z.agrees(t, "own", body.String()) })
	t.Run("others", func(t *testing.T) { z.agrees(t, "others", body.String()) })
	t.Run("a Null table", func(t *testing.T) {
		z.insert("sink", "JSONEachRow", body.String())
		assert.Equal(t, ch.lines("SELECT * FROM sink_rows ORDER BY id", nil), exported(t, tableOf(t, z.eng, tenant.Default, "sink"), body.String()))
	})

	ch.reload("own", "own_direct")
	require.NoError(t, z.sr.Refresh(t.Context()))
	assert.Empty(t, z.sr.Get("own").ColumnsTimezone)
	t.Run("own, loaded in the server's zone", func(t *testing.T) { z.agrees(t, "own", body.String()) })

	t.Run("an AggregateFunction beside a time in UTC", func(t *testing.T) {
		if !withStates {
			t.Skip("not asked there")
		}
		const columns = "id UInt8, ts DateTime, h UInt8 DEFAULT toHour(ts), last AggregateFunction(max, DateTime)"
		utc := newZonedTenant(t, ch, "UTC", "default")
		for _, table := range []string{"rollup", "rollup_direct"} {
			ch.do("CREATE TABLE "+table+" ("+columns+") ENGINE = MergeTree ORDER BY id", map[string]string{"session_timezone": "UTC"}, nil)
		}
		ch.do("CREATE TABLE rollup_by_other ("+columns+") ENGINE = MergeTree ORDER BY id", nil, nil)
		require.NoError(t, utc.sr.Refresh(t.Context()))
		utc.agrees(t, "rollup", `{"id":1,"ts":"2020-01-01 23:30:00"}`+"\n"+`{"id":2,"ts":"2020-01-01T15:30:00Z"}`)
		utc.refuses(t, "rollup_by_other", `"last"`, serverZone)
	})
}

// TestIntegration_TablesWithoutOneZone: while the tenant's user has another zone than the
// server, a table whose columns are in two zones, or whose zone ClickHouse does not tell, is
// refused until that changes, and every other stores what an INSERT does. In the same zone
// none is refused.
func TestIntegration_TablesWithoutOneZone(t *testing.T) {
	const userZone = "Pacific/Kiritimati"
	ch := startZonedClickHouse(t, "UTC")
	own := map[string]string{"session_timezone": userZone}
	const times = "id UInt8, x DateTime, h UInt8 DEFAULT toHour(x), day Date DEFAULT toDate(x), text String DEFAULT toString(x)"
	const states = ", last AggregateFunction(max, DateTime)"
	create := func(name, columns, engine string, by map[string]string) {
		for _, table := range []string{name, name + "_direct"} {
			ch.do("CREATE TABLE "+table+" ("+columns+") ENGINE = "+engine, by, nil)
		}
	}
	engines := map[string]string{"memory": "Memory", "logs": "Log", "tiny": "TinyLog", "stripe": "StripeLog"}
	for name, engine := range engines {
		create(name, times, engine, own)
	}
	const mergeTree = "MergeTree ORDER BY id"
	create("added", times, mergeTree, nil)
	create("added_by_other", times, mergeTree, own)
	for _, suffix := range []string{"", "_direct"} {
		ch.do("ALTER TABLE added"+suffix+" ADD COLUMN y DateTime", own, nil)
		ch.do("ALTER TABLE added_by_other"+suffix+" ADD COLUMN y DateTime", nil, nil)
	}
	if withStates {
		create("rollup", times+states, mergeTree, own)
		create("rollup_by_other", times+states, mergeTree, nil)
		create("only_states", "id UInt8"+states, mergeTree, nil)
	}
	create("revoked", times, mergeTree, own)
	for _, view := range []string{"view", "view_direct"} {
		ch.do("CREATE MATERIALIZED VIEW "+view+" ("+times+") ENGINE = "+mergeTree+" AS SELECT id, x FROM memory", own, nil)
	}
	ch.do("CREATE TABLE buffered ("+times+") ENGINE = Buffer(default, view, 1, 1, 1, 1, 1, 1, 1)", nil, nil)
	ch.do("CREATE TABLE unkept (id UInt8, x DateTime EPHEMERAL, h UInt8 DEFAULT toHour(x)) ENGINE = Memory", own, nil)
	ch.do("CREATE USER wh IDENTIFIED BY 'test'", nil, nil)
	ch.do("GRANT SHOW, SELECT, INSERT ON default.* TO wh", nil, nil)
	ch.do("REVOKE SELECT(x) ON default.revoked FROM wh", nil, nil)

	var body strings.Builder
	for i, v := range []string{
		"2027-01-01 00:00:00", "2026-12-31 10:00:00", "2026-12-31 23:59:59", "2027-01-01 09:59:59", "2027-01-01 10:00:00", "2027-01-01 13:59:59", "2027-01-01 14:00:00", "2027-01-01 00:00:00.123",
		"2027-01-01T00:00:00", "2026-12-31T10:00:00Z", "2027-01-01T00:00:00Z", "2027-01-01T00:00:00+14:00", "2027-01-01 00:00:00+09:00", "2026-06-21 04:00:00", "1970-01-01 14:00:00",
	} {
		fmt.Fprintf(&body, `{"id":%d,"x":"%s"}`+"\n", i, v)
	}

	z := newZonedTenant(t, ch, userZone, "wh")
	require.NoError(t, z.sr.Refresh(t.Context()))
	for name := range engines {
		assert.Equal(t, userZone, z.sr.Get(name).ColumnsTimezone, name)
		z.agrees(t, name, body.String())
	}
	assert.Equal(t, userZone, z.sr.Get("view").ColumnsTimezone)
	z.agrees(t, "view", body.String())
	z.refuses(t, "buffered", `the engine "Buffer"`)
	z.refuses(t, "added", "different time zones", "`x` UTC, `y` "+userZone)
	z.refuses(t, "added_by_other", "different time zones", "`x` "+userZone+", `y` UTC")
	if withStates {
		z.refuses(t, "rollup", `"last"`, userZone)
		z.agrees(t, "rollup_by_other", body.String())
		z.refuses(t, "only_states", "`last`")
	}
	z.refuses(t, "unkept", "code 16")
	z.refuses(t, "revoked", "code 497", "grant SELECT")

	ch.do("GRANT SELECT(x) ON default.revoked TO wh", nil, nil)
	reloaded := []string{"added", "added_by_other"}
	if withStates {
		reloaded = append(reloaded, "rollup")
	}
	for _, name := range reloaded {
		ch.reload(name, name+"_direct")
	}
	require.NoError(t, z.sr.Refresh(t.Context()))
	for _, name := range append(reloaded, "revoked") {
		z.agrees(t, name, body.String())
	}

	ch.do("REVOKE SELECT(x) ON default.revoked FROM wh", nil, nil)
	ch.reload("revoked", "revoked_direct")
	same := newZonedTenant(t, ch, "UTC", "wh")
	require.NoError(t, same.sr.Refresh(t.Context()))
	same.agrees(t, "revoked", body.String())
	if withStates {
		tableOf(t, same.eng, tenant.Default, "only_states")
	}
}
