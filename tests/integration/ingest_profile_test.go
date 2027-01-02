//go:build integration

package tests

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// Users of the test ClickHouse (testUsers), by their settings profile. The ones
// of forbiddingProfiles come on top.
const (
	contraryUser = "contrary"  // sets everything the worker's INSERT pins to another value
	fixedUser    = "fixed"     // sets the pinned values itself and forbids changing them
	tokyoUser    = "tokyo"     // has its sessions in another zone than the server's
	blocksUser   = "blocks"    // has every row stored as a block of its own
	textUser     = "text"      // types an object without a declared type in the other way
	onlyTextUser = "only_text" // the same, and forbids changing that
)

// objectsSetting is the one that types objects and that the worker leaves to the server.
const objectsSetting = "input_format_json_try_infer_named_tuples_from_objects"

// contrarySettings is every pinned setting with another value than the pin.
func contrarySettings() map[string]string {
	settings := typelayer.InsertSettings()
	for name, value := range settings {
		settings[name] = map[string]string{"0": "1", "best_effort": "basic", "ignore": "throw", "simple": "iso"}[value]
		if settings[name] == "" {
			settings[name] = "0"
		}
	}
	return settings
}

// forbiddingProfiles is, by user name, the profiles that keep a pinned setting
// from being set.
func forbiddingProfiles() map[string]string {
	return map[string]string{
		"infers_no_dates": "<input_format_try_infer_dates>0</input_format_try_infer_dates>" +
			"<constraints><input_format_try_infer_dates><const/></input_format_try_infer_dates></constraints>",
		"inserts_async": "<async_insert>1</async_insert><constraints><async_insert><const/></async_insert></constraints>",
		"block_of_a_row": "<min_insert_block_size_rows>1</min_insert_block_size_rows>" +
			"<constraints><min_insert_block_size_rows><const/></min_insert_block_size_rows></constraints>",
		"block_of_a_byte": "<min_insert_block_size_bytes>1</min_insert_block_size_bytes>" +
			"<constraints><min_insert_block_size_bytes><const/></min_insert_block_size_bytes></constraints>",
		"read_only":   "<readonly>1</readonly>",
		"read_only_2": "<readonly>2</readonly>",
	}
}

// testUsers is the users.d file that declares them.
func testUsers() string {
	profile := func(settings map[string]string, forbid bool) string {
		var values, constraints strings.Builder
		for _, name := range slices.Sorted(maps.Keys(settings)) {
			fmt.Fprintf(&values, "<%s>%s</%s>", name, settings[name], name)
			if forbid {
				fmt.Fprintf(&constraints, "<%s><const/></%s>", name, name)
			}
		}
		return values.String() + "<constraints>" + constraints.String() + "</constraints>"
	}
	var profiles, users strings.Builder
	all := map[string]string{
		contraryUser: profile(contrarySettings(), false),
		fixedUser:    profile(typelayer.InsertSettings(), true),
		tokyoUser:    profile(map[string]string{"session_timezone": "Asia/Tokyo", "empty_result_for_aggregation_by_empty_set": "1"}, false),
		textUser:     profile(map[string]string{objectsSetting: "0"}, false),
		onlyTextUser: profile(map[string]string{objectsSetting: "0"}, true),
		blocksUser:   profile(map[string]string{"max_insert_block_size": "1", "min_insert_block_size_rows": "1", "min_insert_block_size_bytes": "1"}, false),
	}
	maps.Copy(all, forbiddingProfiles())
	for name, profile := range all {
		fmt.Fprintf(&profiles, "<%s>%s</%s>", name, profile, name)
		fmt.Fprintf(&users, "<%s><password>%s</password><networks><ip>::/0</ip></networks><profile>%s</profile></%s>", name, testCHPassword, name, name)
	}
	return "<clickhouse><profiles>" + profiles.String() + "</profiles><users>" + users.String() + "</users></clickhouse>"
}

const inferredColumns = "d Dynamic, j JSON, o Variant(JSON, String), l Variant(Array(Float64), Array(String), String), f Float64, " +
	"t Variant(Tuple(a Int64, b Int64), String), w Variant(Date, String), m Variant(Map(String, UInt64), String)"

// inferredRows hold values that ClickHouse stores as another, or refuses, when a
// pinned setting is changed (typelayer's TestIntegration_StoredAsJudged).
var inferredRows = []string{
	`[20,{},null,null,null,null,null,null]`,
	`["20",{},null,null,0,null,null,null]`,
	`["",{},null,null,0,null,null,null]`,
	`["2021-01-01",{},null,null,0,null,null,null]`,
	`["2021-01-01 00:00:00",{},null,null,0,null,null,null]`,
	`["2021-01-01T00:00:00.123Z",{},null,null,0,null,null,null]`,
	`[[1,"a",2.5],{},null,null,0,null,null,null]`,
	`[[1,null],{},null,null,0,null,null,null]`,
	`[[true,1],{},null,null,0,null,null,null]`,
	`[[],{},null,null,0,null,null,null]`,
	`[{"a":1.5},{},null,null,0,null,null,null]`,
	`[null,{"p.q":1.5},null,null,0,null,null,null]`,
	`[null,{"p":[{"a":1.5},{"a":"x"}]},null,null,0,null,null,null]`,
	`[null,{},{"p":20.5},null,0,null,null,null]`,
	`[null,{},null,[1,"x"],0,null,null,null]`,
	`[[true,"x"],{},null,null,0,null,null,null]`,
	`[null,{"a":1,"a":{"b":2}},null,null,0,null,null,null]`,
	`[null,{},[1,"x"],null,0,null,null,null]`,
	`[null,{},null,null,0,{"a":1},null,null]`,
	`[null,{},null,null,0,{"a":1,"b":2},null,null]`,
	`[null,{},null,null,0,{"a":1,"b":2,"c":3},null,null]`,
	`[null,{},null,null,0,null,"9999-12-31",null]`,
	`[null,{},null,null,0,null,null,{"a":1}]`,
}

const inferredShown = "concat(dynamicType(d), ' ', ifNull(toString(d), 'NULL'), ' ', toString(JSONAllPathsWithTypes(j)), ' ', toString(j), ' ', " +
	"toString(variantType(o)), ' ', ifNull(toString(o), 'NULL'), ' ', toString(variantType(l)), ' ', ifNull(toString(l), 'NULL'), ' ', toString(f), ' ', " +
	"toString(variantType(t)), ' ', ifNull(toString(t), 'NULL'), ' ', toString(variantType(w)), ' ', ifNull(toString(w), 'NULL'), ' ', toString(variantType(m)), ' ', ifNull(toString(m), 'NULL'))"

// inferredMessages is one event per row of inferredRows.
func inferredMessages(t *testing.T, table string) map[int]*testutil.MockMessage {
	t.Helper()
	out := make(map[int]*testutil.MockMessage, len(inferredRows))
	for i, row := range inferredRows {
		data, err := json.Marshal(ingest.EventMessage{
			TableName:         table,
			ReceivedTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Format:            ingest.FormatJSONCompactEachRow,
			Columns:           []string{"id", "d", "j", "o", "l", "f", "t", "w", "m"},
			Row:               json.RawMessage(fmt.Sprintf("[%d,%s", i, strings.TrimPrefix(row, "["))),
		})
		require.NoError(t, err)
		out[i] = &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: table}, MsgData: data}
	}
	return out
}

// TestIngest_ProfileChangesNoStoredValue: the settings profile of a tenant's
// ClickHouse user cannot make the worker's INSERT store another value or type
// than the one the row was judged as, because the INSERT pins each setting that
// could.
func TestIngest_ProfileChangesNoStoredValue(t *testing.T) {
	t.Parallel()
	stored := map[string]string{}
	for _, user := range []string{testCHUser, contraryUser, fixedUser} {
		table := createTable(t, "id UInt32, "+inferredColumns+", x String MATERIALIZED toJSONString((toDateTime(id), 'a/b', f / 0))", "ORDER BY id")
		w := startIsolationWorkerAs(t, user)
		msgs := inferredMessages(t, table)
		for _, m := range msgs {
			w.deliver(m.Message())
		}
		requireSettled(t, msgs)
		require.Empty(t, w.queue.Published(), "%s: no row is parked", user)
		stored[user] = string(rowFilterCH(t, http.MethodPost, url.Values{},
			strings.NewReader("SELECT id, "+inferredShown+", x FROM "+table+" ORDER BY id FORMAT TSV")))
	}
	require.Equal(t, len(inferredRows), strings.Count(stored[testCHUser], "\n"))
	assert.Equal(t, stored[testCHUser], stored[contraryUser])
	assert.Equal(t, stored[testCHUser], stored[fixedUser])
}

// TestIngest_ForbiddenSettingKeepsTheRows: a user whose profile gives a pinned
// setting another value and forbids changing it, or is read-only, has every
// INSERT refused, never run with the profile's value. That is the operator's to
// lift, so the rows go back to the queue and none is parked.
func TestIngest_ForbiddenSettingKeepsTheRows(t *testing.T) {
	t.Parallel()
	for user := range forbiddingProfiles() {
		t.Run(user, func(t *testing.T) {
			t.Parallel()
			table := createTable(t, "id UInt32, n UInt8", "ORDER BY id")
			w := startIsolationWorkerAs(t, user)
			msgs := checkRows(t, table, idRange(1, 3))
			for _, m := range msgs {
				w.deliver(m.Message())
			}
			require.Eventually(t, func() bool {
				for _, m := range msgs {
					if !m.Naked.Load() && !m.DoubleAcked.Load() {
						return false
					}
				}
				return true
			}, 30*time.Second, 50*time.Millisecond, "every row is settled")
			for id, m := range msgs {
				assert.False(t, m.DoubleAcked.Load(), "row %d stays in the queue", id)
				assert.Positive(t, m.NakDelay.Load(), "row %d comes back after a backoff", id)
			}
			assert.Empty(t, w.queue.Published(), "none is dead-lettered")
			assert.Empty(t, storedIDs(t, table))
		})
	}
}

// TestIngest_ProfileBlocks: one batch is stored as one block under a profile that asks for
// small ones.
func TestIngest_ProfileBlocks(t *testing.T) {
	t.Parallel()
	table := createTable(t, checkColumns, "ORDER BY id")
	w := startIsolationWorkerAs(t, blocksUser)
	ids := idRange(1, 20)
	msgs := checkRows(t, table, ids, 15)
	for _, id := range ids {
		w.deliver(msgs[id].Message())
	}
	requireSettled(t, msgs)
	assert.Equal(t, without(ids, 15), storedIDs(t, table))
	assert.Equal(t, []int{15}, parkedIDs(t, w, table))
}

// TestIngest_ProfileZone: with a user whose profile sets another zone than the server's,
// a time sent without one is stored as the instant its event shows, wherever the row
// holds it, read in the user's zone. At a path that a JSON column declares it is read in
// the zone of the server's tables, in which an expression computes with a column too.
func TestIngest_ProfileZone(t *testing.T) {
	t.Parallel()
	baseURL := bootAs(t, tokyoUser, "it_profile_zone", `times (id UInt32, d DateTime, h UInt8 DEFAULT toHour(d), l Array(DateTime64(3)), m Map(String, DateTime), tu Tuple(DateTime64(3), Dynamic),
		v Variant(DateTime64(3), String), y Dynamic, j JSON, dj JSON(t DateTime64(3), l Array(DateTime)))`)

	// T is read in the user's zone, D in the server's.
	const sent, instant, declared = `"2026-12-25 08:00:00"`, `"2026-12-24T23:00:00`, `"2026-12-25T08:00:00`
	records := []string{
		`"d":T,"l":[T],"m":{"k":T}`, `"tu":[T,2.0]`, `"v":T`, `"y":T`, `"y":[T,2.0]`, `"j":{"a":T}`, `"j":{"a":T,"n":2.0}`, `"j":{"a":[T],"n":[1,"x",2.0]}`,
		`"dj":{"t":D}`, `"dj":{"t":D,"n":2.0}`, `"dj":{"l":[D,D],"a":T,"n":2.0}`,
	}
	bodies := make([]string, len(records))
	for i, r := range records {
		bodies[i] = strings.NewReplacer("T", sent, "D", sent).Replace(r)
	}
	events, stored := streamedAndStored(t, baseURL, "it_profile_zone.times", bodies)
	for i, r := range records {
		assert.JSONEq(t, events[i], stored[i], r)
		assert.Equal(t, strings.Count(r, "T"), strings.Count(stored[i], instant), "%s is stored as %s", r, stored[i])
		assert.Equal(t, strings.Count(r, "D"), strings.Count(stored[i], declared), "%s is stored as %s", r, stored[i])
	}
	assert.Contains(t, stored[0], instant+`Z", 23,`, "h is the hour in the server's zone")
}

// TestIngest_ProfileObjects: the server's own setting decides how an object without a
// declared type is typed, also where the profile forbids changing it, and the event shows
// the object as it is stored.
func TestIngest_ProfileObjects(t *testing.T) {
	t.Parallel()
	records := []string{
		`"d":{"a":1.0,"b":"x"}`, `"d":[{"a":1.0},2.0]`, `"d":{ "a" : {"b":[1]} }`, `"d":1.5`, `"l":[{"a":1},"x"]`, `"m":{"k":{"a":2.0}}`, `"j":{"o":{"a":1.0,"b":[{"c":1},{"c":"x"}]}}`, `"dj":{"a":{"b":1.0},"c":{"d":2.0}}`,
	}
	for user, want := range map[string]string{
		"":           `Tuple(a Float64, b String)`,
		textUser:     `String`,
		onlyTextUser: `String`,
	} {
		t.Run(cmp.Or(user, "default"), func(t *testing.T) {
			t.Parallel()
			db := "it_profile_objects_" + cmp.Or(user, "default")
			baseURL := bootAs(t, user, db, "objects (id UInt32, d Dynamic, l Array(Dynamic), m Map(String, Dynamic), j JSON, dj JSON(a Dynamic))")
			events, stored := streamedAndStored(t, baseURL, db+".objects", records)
			for i, r := range records {
				assert.JSONEq(t, events[i], stored[i], r)
			}
			types := rowFilterCH(t, http.MethodPost, nil, strings.NewReader("SELECT dynamicType(d) FROM "+db+".objects ORDER BY id LIMIT 1"))
			assert.Equal(t, want, strings.TrimSpace(string(types)))
		})
	}
}

// bootAs boots the app with ClickHouse as user, the default one when "", over a new
// database db with one table, and returns its URL.
func bootAs(t *testing.T, user, db, table string) string {
	t.Helper()
	e := env(t)
	require.NoError(t, e.chConn.Exec(t.Context(), "CREATE DATABASE IF NOT EXISTS "+db))
	t.Cleanup(func() { _ = e.chConn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db) })
	require.NoError(t, e.chConn.Exec(t.Context(), "CREATE TABLE "+db+"."+table+" ENGINE = MergeTree ORDER BY id"))
	files, err := tenantSettings(e.ch, db)
	require.NoError(t, err)
	if user != "" {
		var cfg map[string]any
		require.NoError(t, json.Unmarshal(files["config.json"], &cfg))
		cfg["clickhouse"].(map[string]any)["username"] = user //nolint:forcetypeassert // tenantSettings writes it
		files["config.json"] = mustJSON(cfg)
	}
	root := t.TempDir()
	require.NoError(t, writeSettingsFiles(root, files))
	return bootApp(t, root, parseLimits())
}

// streamedAndStored ingests a record of each of the fields into table, a db.table with a
// column id, and returns the rows as their events show them and as they are stored.
func streamedAndStored(t *testing.T, baseURL, table string, fields []string) (events, stored []string) {
	t.Helper()
	_, name, _ := strings.Cut(table, ".")
	var body strings.Builder
	for i, f := range fields {
		fmt.Fprintf(&body, "{\"id\":%d,%s}\n", i, f)
	}
	frames, _ := openSSE(t, baseURL, "table="+name, nil)
	resp, err := httpPost(t.Context(), baseURL+"/v1/ingest?table="+name, "application/x-ndjson", strings.NewReader(body.String()))
	require.NoError(t, err)
	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode, string(answer))

	for len(events) < len(fields) {
		select {
		case f := <-frames:
			if f.data == "" {
				continue // a resume point
			}
			var event struct{ Row json.RawMessage }
			require.NoError(t, json.Unmarshal([]byte(f.data), &event))
			events = append(events, string(event.Row))
		case <-time.After(10 * time.Second):
			t.Fatalf("%d events of %d", len(events), len(fields))
		}
	}
	require.Eventually(t, func() bool {
		out := rowFilterCH(t, http.MethodPost, url.Values{"date_time_output_format": {"iso"}, "output_format_json_escape_forward_slashes": {"0"}, "output_format_json_named_tuples_as_objects": {"1"}},
			strings.NewReader("SELECT * FROM "+table+" ORDER BY id FORMAT JSONCompactEachRow"))
		stored = strings.Split(strings.TrimSuffix(string(out), "\n"), "\n")
		return len(stored) == len(fields)
	}, 30*time.Second, 250*time.Millisecond)
	return events, stored
}
