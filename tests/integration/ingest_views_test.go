//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIngest_Views: ingest addressed to a view is a 400 that stores nothing, and names the
// table to write to where there is one to name. So is ingest into a table into which ClickHouse
// takes no INSERT, which names none. The source table stores what an INSERT stores, and so do the
// views and the Merge table that read from it. Each can be queried as before, and its stream gets
// no rows.
func TestIngest_Views(t *testing.T) {
	e := env(t)
	exec := func(stmt string) { require.NoError(t, e.chConn.Exec(t.Context(), stmt), stmt) }
	const columns = "id UInt32, x DateTime, h UInt8 DEFAULT toHour(x), d Date DEFAULT toDate(x), s String DEFAULT toString(x)"
	type tables struct{ source, target, to, own, plain, merge, over, random, codes, lookup string }
	create := func() tables {
		ts := tables{source: createTable(t, "id UInt32, x DateTime", "ORDER BY id"), target: createTable(t, columns, "ORDER BY id")}
		ts.to, ts.own, ts.plain, ts.merge = ts.source+"_to", ts.source+"_own", ts.source+"_plain", ts.source+"_merge"
		ts.over, ts.random, ts.codes, ts.lookup = ts.source+"_over", ts.source+"_random", ts.source+"_codes", ts.source+"_lookup"
		exec("CREATE MATERIALIZED VIEW " + ts.to + " TO " + ts.target + " AS SELECT id, x FROM " + ts.source)
		exec("CREATE MATERIALIZED VIEW " + ts.own + " (" + columns + ") ENGINE = MergeTree ORDER BY id AS SELECT id, x FROM " + ts.source)
		exec("CREATE VIEW " + ts.plain + " AS SELECT id, x FROM " + ts.source)
		exec("CREATE TABLE " + ts.merge + " ENGINE = Merge(currentDatabase(), '^" + ts.source + "$')")
		exec("CREATE MATERIALIZED VIEW " + ts.over + " ENGINE = MergeTree ORDER BY id AS SELECT id, x FROM " + ts.merge)
		exec("CREATE TABLE " + ts.random + " (id UInt32, x DateTime) ENGINE = GenerateRandom(1, 5, 3)")
		exec("CREATE DICTIONARY " + ts.codes + " (id UInt64, x DateTime) PRIMARY KEY id SOURCE(NULL()) LIFETIME(0) LAYOUT(HASHED())")
		exec("CREATE TABLE " + ts.lookup + " (id UInt64, x DateTime) ENGINE = Dictionary('" + ts.codes + "')")
		t.Cleanup(func() {
			for _, view := range []string{ts.to, ts.own, ts.plain, ts.over} {
				_ = e.chConn.Exec(context.Background(), "DROP VIEW IF EXISTS "+view)
			}
			for _, table := range []string{ts.merge, ts.random, ts.lookup} {
				_ = e.chConn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
			}
			_ = e.chConn.Exec(context.Background(), "DROP DICTIONARY IF EXISTS "+ts.codes)
		})
		return ts
	}
	stored := func(table string) string {
		return string(rowFilterCH(t, http.MethodPost, nil, strings.NewReader("SELECT * FROM "+table+" ORDER BY id FORMAT JSONCompactEachRow")))
	}
	ts, direct := create(), create()
	require.NoError(t, e.registry.Refresh(t.Context()))

	const view = " is a view, which takes no records: write to the table it reads from"
	takesNone := func(engine string) string {
		return " is a table of the engine " + engine + ", into which ClickHouse takes no INSERT"
	}
	for table, want := range map[string]string{
		ts.to: view + ", " + strconv.Quote(ts.source), ts.own: view + ", " + strconv.Quote(ts.source), ts.plain: view, ts.over: view,
		ts.merge: takesNone("Merge") + ": write to the table that holds the rows", ts.random: takesNone("GenerateRandom"),
		ts.codes: takesNone("Dictionary"), ts.lookup: takesNone("Dictionary"),
	} {
		for _, body := range [][2]string{
			{"application/json", `{"id":62,"x":"2026-12-31 10:00:00"}`},
			{"application/json", `[{"id":62,"x":"2026-12-31 10:00:00"},{"id":63,"x":1,"h":1,"d":"2026-12-31","s":""}]`},
			{"text/csv; header=present", "id,x\n62,2026-12-31 10:00:00\n"},
			{"text/tab-separated-values", "62\t2026-12-31 10:00:00\n"},
		} {
			status, answer := postIngest(t, table, body[0], body[1], "")
			assert.Equal(t, http.StatusBadRequest, status, "%s: %v", table, answer)
			assert.Equal(t, strconv.Quote(table)+want, answer["error"])
		}
	}
	for _, table := range []string{ts.merge, ts.random, ts.codes, ts.lookup} {
		for _, insert := range []string{" (id) VALUES (1)", " SELECT id, x FROM " + ts.source} {
			require.ErrorContains(t, e.chConn.Exec(t.Context(), "INSERT INTO "+table+insert), "code: 48", "%s: if it takes one, so should ingest", table)
		}
	}

	const records = `{"id":1,"x":"2026-12-31 10:00:00"}` + "\n" + `{"id":2,"x":"2027-01-01T00:00:00Z"}` + "\n" + `{"id":3,"x":86399}` + "\n"
	frames, _ := openSSE(t, e.baseURL, "table="+ts.to, nil)
	merged, _ := openSSE(t, e.baseURL, "table="+ts.merge, nil)
	for _, table := range []string{ts.random, ts.codes, ts.lookup} {
		openSSE(t, e.baseURL, "table="+table, nil)
	}
	status, answer := postIngest(t, ts.source, "application/x-ndjson", records, "")
	require.Equal(t, http.StatusOK, status, answer)
	rowFilterCH(t, http.MethodPost, map[string][]string{"date_time_input_format": {"best_effort"}}, strings.NewReader("INSERT INTO "+direct.source+" FORMAT JSONEachRow "+records))
	eventuallyRows(t, ts.own, "1", 3)
	assert.Equal(t, stored(direct.source), stored(ts.source))
	for view, twin := range map[string]string{ts.to: direct.to, ts.own: direct.own, ts.target: direct.target, ts.plain: direct.plain, ts.merge: direct.merge} {
		want := stored(twin)
		assert.Len(t, strings.Split(strings.TrimSpace(want), "\n"), 3)
		assert.Equal(t, want, stored(view), view)
	}
	for view, count := range map[string]int{ts.to: 3, ts.own: 3, ts.plain: 3, ts.merge: 3, ts.random: 3, ts.codes: 0, ts.lookup: 0} {
		resp, err := httpPost(t.Context(), e.baseURL+"/v1/query?table="+view, "application/json", strings.NewReader(`{"select_all":true,"limit":3}`))
		require.NoError(t, err)
		var rows []map[string]any
		assert.Equal(t, http.StatusOK, resp.StatusCode, view)
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&rows))
		require.NoError(t, resp.Body.Close())
		assert.Len(t, rows, count, view)
	}
	for len(frames)+len(merged) > 0 {
		select {
		case frame := <-frames:
			assert.Empty(t, frame.data, "a row of the source table is no event of the view")
		case frame := <-merged:
			assert.Empty(t, frame.data, "nor of the Merge table")
		}
	}
}
