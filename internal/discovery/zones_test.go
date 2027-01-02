package discovery

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

func TestZoneless(t *testing.T) {
	t.Parallel()
	for typ, want := range map[string][]string{
		"AggregateFunction(uniq, String)":                 nil,
		"DateTime":                                        {"c"},
		"DateTime64(3)":                                   {"c"},
		"LowCardinality(Nullable(DateTime))":              {"c"},
		"DateTime('UTC')":                                 nil,
		"DateTime64(3, 'Asia/Tokyo')":                     nil,
		"Date":                                            nil,
		"Dynamic":                                         nil,
		"Enum8('DateTime' = 1)":                           nil,
		"SimpleAggregateFunction(max, DateTime)":          {"c"},
		"Array(Array(DateTime))":                          {"c[1][1]"},
		"Map(DateTime, Tuple(String, DateTime64(3)))":     {"mapKeys(c)[1]", "tupleElement(mapValues(c)[1], 2)"},
		"Tuple(`a, b` DateTime, c UInt8, d DateTime)":     {"tupleElement(c, 1)", "tupleElement(c, 3)"},
		"Nested(a UInt8, b DateTime)":                     {"tupleElement(c[1], 2)"},
		"Variant(Array(DateTime), DateTime64(3), String)": {"getSubcolumn(c, 'Array(DateTime)')[1]", "getSubcolumn(c, 'DateTime64(3)')"},
		"JSON(max_dynamic_paths=8, a.b DateTime, `it's` Array(DateTime), n DateTime('UTC'), SKIP x)": {"getSubcolumn(c, 'a.b')", `getSubcolumn(c, 'it\'s')[1]`},
	} {
		times, inState := zoneless("c", typ)
		assert.Equal(t, want, times, typ)
		assert.False(t, inState, typ)
	}
	for _, typ := range []string{"AggregateFunction(max, DateTime)", "AggregateFunction(1, argMax, String, DateTime64(3))", "Array(AggregateFunction(quantiles(0.5), Nullable(DateTime)))"} {
		times, inState := zoneless("c", typ)
		assert.Empty(t, times, typ)
		assert.True(t, inState, typ)
	}
}

// TestRefresh_ColumnsTimezone: with a user in another zone than the server's, a table whose
// columns are all in one zone has it, and one that is in two, or that ClickHouse says
// nothing of, has why it has none, until ClickHouse names one. Nothing is asked that could
// not matter.
func TestRefresh_ColumnsTimezone(t *testing.T) {
	t.Parallel()
	const serverZone, userZone = "Asia/Tokyo", "America/New_York"
	conn := &fakeConn{tz: serverZone, userTZ: userZone, zonesOf: map[string]any{}}
	const wayOut = ": give each time in its columns' types a time zone"
	tables := []struct {
		name, engine string
		types        []string
		answer       any
		zone, cause  string
	}{
		{"own", "ReplacingMergeTree", []string{"DateTime"}, []string{userZone}, userZone, ""},
		{"others", "ReplacingMergeTree", []string{"DateTime"}, []string{serverZone}, "", ""},
		{"sink", "`Null`", []string{"DateTime"}, []string{userZone}, userZone, ""}, // as ClickHouse writes it
		{"memory", "Memory", []string{"DateTime"}, []string{userZone}, userZone, ""},
		{"log", "Log", []string{"DateTime"}, []string{userZone}, userZone, ""},
		{"tiny", "TinyLog", []string{"DateTime"}, []string{userZone}, userZone, ""},
		{"stripe", "StripeLog", []string{"DateTime"}, []string{userZone}, userZone, ""},
		{"remote", "Distributed('c', 'd', 't')", []string{"DateTime"}, nil, "", "a table of the engine \"Distributed\" is not asked for the time zone of its time columns" + wayOut},
		{"buffer", "Buffer('d', 't', 1, 1, 1, 1, 1, 1, 1) COMMENT 'not ENGINE = Log'", []string{"AggregateFunction(max, DateTime)"}, nil, "", "a table of the engine \"Buffer\" is not asked for the time zone of its time columns" + wayOut},
		{"zoned_remote", "Distributed('c', 'd', 't')", []string{"DateTime('UTC')", "Date"}, nil, "", ""},
		{"zoned", "MergeTree", []string{"DateTime('UTC')", "AggregateFunction(max, DateTime('UTC'))"}, nil, "", ""},
		{"mixed", "MergeTree", []string{"DateTime", "DateTime"}, []string{serverZone, userZone}, "", "its time columns are in different time zones (`c0` Asia/Tokyo, `c1` America/New_York)" + wayOut},
		{"revoked", "MergeTree", []string{"DateTime"}, &clickhouse.Exception{Code: 497}, "", "ClickHouse refused to tell the time zone of its time columns (code 497): grant SELECT on them to this tenant's ClickHouse user, or give each time in its columns' types a time zone"},
		{"refused", "MergeTree", []string{"DateTime"}, &clickhouse.Exception{Code: 48}, "", "ClickHouse refused to tell the time zone of its time columns (code 48)" + wayOut},
		{"states", "MergeTree", []string{"UInt8", "AggregateFunction(max, DateTime)"}, nil, "", "ClickHouse does not tell the time zone of an AggregateFunction's times (`c1`)" + wayOut},
		{"states_and_others", "MergeTree", []string{"DateTime", "AggregateFunction(max, DateTime)"}, []string{serverZone}, "", ""},
	}
	var asked []string
	for _, name := range []string{"view", "inner", "null", "to"} {
		conn.columns = append(conn.columns, fakeColumn{table: name, name: "c0", chType: "DateTime", position: 1})
	}
	conn.tables = [][2]string{
		{"view", "CREATE VIEW d.view (`c0` DateTime) AS SELECT now() AS c0"},
		{"inner", "CREATE MATERIALIZED VIEW d.inner (`c0` DateTime) ENGINE = MergeTree ORDER BY c0 AS SELECT c0 FROM d.own"},
		{"null", "CREATE MATERIALIZED VIEW d.null (`c0` DateTime) ENGINE = `Null` AS SELECT c0 FROM d.own"},
		{"to", "CREATE MATERIALIZED VIEW d.to TO d.queue (`c0` DateTime COMMENT 'an ENGINE = Log') AS SELECT c0, ENGINE = Memory FROM d.own"},
	}
	conn.zonesOf["inner"], conn.zonesOf["null"] = []string{userZone}, []string{userZone}
	for _, tt := range tables {
		for i, typ := range tt.types {
			conn.columns = append(conn.columns, fakeColumn{table: tt.name, name: fmt.Sprintf("c%d", i), chType: typ, position: uint64(i + 1)})
		}
		conn.tables = append(conn.tables, [2]string{tt.name, "CREATE TABLE d." + tt.name + " (`c0` " + tt.types[0] + ") ENGINE = " + tt.engine})
		if conn.zonesOf[tt.name] = tt.answer; tt.answer != nil {
			asked = append(asked, tt.name)
		}
	}
	ctx := t.Context()
	sr := NewSchemaRegistry(sourceOf(conn), tenant.Default, func(tenant.ID) time.Duration { return time.Hour })

	require.NoError(t, sr.Refresh(ctx))
	assert.ElementsMatch(t, append(asked, "inner", "null"), conn.asked)
	assert.Equal(t, []string{userZone, userZone}, []string{sr.Get("inner").ColumnsTimezone, sr.Get("null").ColumnsTimezone})
	assert.Contains(t, sr.Get("view").ZoneCause, `the engine "View"`)
	assert.Contains(t, sr.Get("to").ZoneCause, `the engine "MaterializedView"`)
	for _, tt := range tables {
		assert.Equal(t, tt.zone, sr.Get(tt.name).ColumnsTimezone, tt.name)
		assert.Equal(t, tt.cause, sr.Get(tt.name).ZoneCause, tt.name)
	}

	conn.zonesOf["revoked"] = []string{userZone}
	require.NoError(t, sr.Refresh(ctx))
	assert.Equal(t, userZone, sr.Get("revoked").ColumnsTimezone)
	assert.Empty(t, sr.Get("revoked").ZoneCause)

	before := sr.Get("own")
	conn.zonesOf["own"] = errors.New("connection reset")
	require.ErrorContains(t, sr.Refresh(ctx), "connection reset")
	assert.Same(t, before, sr.Get("own"), "a failed refresh publishes nothing")

	conn.userTZ, conn.asked = "", nil
	require.NoError(t, sr.Refresh(context.Background()))
	assert.Empty(t, conn.asked, "the user's zone is the server's: no table is asked")
	for _, tt := range tables {
		assert.Empty(t, sr.Get(tt.name).ZoneCause, tt.name)
	}
}
