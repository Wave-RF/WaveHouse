package discovery

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

func TestZoneless(t *testing.T) {
	t.Parallel()
	for typ, want := range map[string][]string{
		"DateTime":                               {"c"},
		"DateTime64(3)":                          {"c"},
		"LowCardinality(Nullable(DateTime))":     {"c"},
		"DateTime('UTC')":                        nil,
		"DateTime64(3, 'Asia/Tokyo')":            nil,
		"Date":                                   nil,
		"Dynamic":                                nil,
		"Enum8('DateTime' = 1)":                  nil,
		"SimpleAggregateFunction(max, DateTime)": {"c"},
		"Array(Array(DateTime))":                 {"c[1][1]"},
		"Map(DateTime, Tuple(String, DateTime64(3)))":                                                {"mapKeys(c)[1]", "tupleElement(mapValues(c)[1], 2)"},
		"Tuple(`a, b` DateTime, c UInt8, d DateTime)":                                                {"tupleElement(c, 1)", "tupleElement(c, 3)"},
		"Nested(a UInt8, b DateTime)":                                                                {"tupleElement(c[1], 2)"},
		"Variant(Array(DateTime), DateTime64(3), String)":                                            {"getSubcolumn(c, 'Array(DateTime)')[1]", "getSubcolumn(c, 'DateTime64(3)')"},
		"JSON(max_dynamic_paths=8, a.b DateTime, `it's` Array(DateTime), n DateTime('UTC'), SKIP x)": {"getSubcolumn(c, 'a.b')", `getSubcolumn(c, 'it\'s')[1]`},
	} {
		assert.Equal(t, want, zoneless("c", typ), typ)
	}
}

// TestRefresh_ColumnsTimezone: with a user in another zone than the server's, a table whose
// columns are all in one zone has it, and one that is in two, or that ClickHouse says
// nothing of, is logged once. Nothing is asked that could not matter.
func TestRefresh_ColumnsTimezone(t *testing.T) {
	t.Parallel()
	conn := &fakeConn{tz: "Asia/Tokyo", userTZ: "America/New_York", zonesOf: map[string]any{
		"own": []string{"America/New_York"}, "sink": []string{"America/New_York"}, "others": []string{"Asia/Tokyo"}, "mixed": []string{"Asia/Tokyo", "America/New_York"}, "refused": &clickhouse.Exception{Code: 48},
	}}
	for _, name := range []string{"own", "sink", "others", "mixed", "refused", "remote", "zoned"} {
		typ, engine := "DateTime", "ReplacingMergeTree"
		switch name {
		case "zoned":
			typ = "DateTime('UTC')"
		case "sink":
			engine = "`Null`" // as ClickHouse writes it
		case "remote":
			engine = "Distributed('c', 'd', 't')"
		}
		conn.columns = append(conn.columns, fakeColumn{table: name, name: "ts", chType: typ, position: 1})
		if name == "mixed" {
			conn.columns = append(conn.columns, fakeColumn{table: name, name: "ts2", chType: typ, position: 2})
		}
		conn.tables = append(conn.tables, [2]string{name, "CREATE TABLE d." + name + " (`ts` " + typ + ") ENGINE = " + engine + " ORDER BY ts"})
	}
	ctx, logs := logtest.With(t.Context(), slog.LevelWarn)
	sr := NewSchemaRegistry(sourceOf(conn), tenant.Default, func(tenant.ID) time.Duration { return time.Hour })

	require.NoError(t, sr.Refresh(ctx))
	assert.ElementsMatch(t, []string{"own", "sink", "others", "mixed", "refused"}, conn.asked)
	for name, want := range map[string]string{"own": "America/New_York", "sink": "America/New_York", "others": "", "mixed": "", "refused": "", "remote": "", "zoned": ""} {
		assert.Equal(t, want, sr.Get(name).ColumnsTimezone, name)
	}
	assert.Equal(t, 2, strings.Count(logs.String(), "\n"), logs.String())
	assert.Contains(t, logs.String(), `"table":"mixed","server_tz":"Asia/Tokyo","zones":"`+"`ts` Asia/Tokyo, `ts2` America/New_York\"")
	assert.Contains(t, logs.String(), `"table":"refused"`)

	require.NoError(t, sr.Refresh(ctx))
	assert.Equal(t, 2, strings.Count(logs.String(), "\n"), "each is said once")

	before := sr.Get("own")
	conn.zonesOf["own"] = errors.New("connection reset")
	require.ErrorContains(t, sr.Refresh(ctx), "connection reset")
	assert.Same(t, before, sr.Get("own"), "a failed refresh publishes nothing")

	conn.userTZ, conn.asked = "", nil
	require.NoError(t, sr.Refresh(context.Background()))
	assert.Empty(t, conn.asked, "the user's zone is the server's: no table is asked")
}
