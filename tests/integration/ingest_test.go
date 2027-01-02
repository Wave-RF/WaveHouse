//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// TestIngest_FlowsToClickHouseWithoutDLQ exercises the happy path: POST
// /v1/ingest?table={table} is acknowledged synchronously, ingest worker
// batches the event to ClickHouse, and the DLQ stays empty for that table.
func TestIngest_FlowsToClickHouseWithoutDLQ(t *testing.T) {
	e := env(t)
	ctx := context.Background()

	table := createTable(t,
		"user_id String, event_type String, value Float64",
		"ORDER BY user_id",
	)

	body := `{"user_id":"alice","event_type":"click","value":42.5}`
	resp, err := httpPost(
		ctx,
		e.baseURL+"/v1/ingest?table="+url.QueryEscape(table),
		"application/json",
		strings.NewReader(body),
	)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var ingestResp map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&ingestResp))
	assert.Equal(t, true, ingestResp["ok"])

	// 30s upper bound for ingest worker's 5s batch window plus loaded-runner slack.
	assert.Eventually(t, func() bool {
		var count uint64
		err := e.chConn.QueryRow(ctx,
			fmt.Sprintf("SELECT count() FROM %s WHERE user_id = 'alice'", table),
		).Scan(&count)
		return err == nil && count > 0
	}, 30*time.Second, 500*time.Millisecond, "event should appear in ClickHouse")

	// Confirm the success path didn't tee anything into the DLQ for this
	// table — that's the actual contract we're asserting (no silent
	// duplicate parking on the DLQ alongside the real INSERT).
	dlqResp, err := httpGet(ctx, e.baseURL+"/v1/ops/dlq/stats")
	require.NoError(t, err)
	defer func() { _ = dlqResp.Body.Close() }()

	var stats map[string]any
	require.NoError(t, json.NewDecoder(dlqResp.Body).Decode(&stats))
	tables, ok := stats["tables"].(map[string]any)
	require.True(t, ok)
	_, hasDLQ := tables[table]
	assert.False(t, hasDLQ, "successful inserts should not produce DLQ entries")
}

// TestIngest_NumbersAgainstADirectInsert compares the numbers an ingest stores
// with what ClickHouse stores for the same body sent to it directly: every
// float bit for bit, and in a JSON or Dynamic column every value and its type.
// A float with no fraction, which ClickHouse writes as plain digits up to 1e21,
// is the same because the INSERT carries the text the client sent
// (ingest.EventMessage.Source).
func TestIngest_NumbersAgainstADirectInsert(t *testing.T) {
	t.Parallel()
	const columns = "id UInt32, f Float64, f32 Float32, doc JSON, typed JSON(n Float64), dyn Dynamic"
	numbers := []string{
		"0", "7", "20.5", "4.69", "0.1", "-1.5e-7", "1.2345678901234567e-15", "16777217", "9007199254740993",
		"1e25", "1.7976931348623157e308", "5e-324", "18446744073709551615",
		"20.0", "-3.0", "1e3", "1e18", "1e20", "-1e19",
	}
	var body strings.Builder
	for i, n := range numbers {
		f32 := n
		if i == 10 || i == 11 {
			f32 = "0" // past Float32's range
		}
		fmt.Fprintf(&body, `{"id":%d,"f":%s,"f32":%s,"doc":{"n":%s},"typed":{"n":%s},"dyn":%s}`+"\n", i, n, f32, n, n, n)
	}

	ingested, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")
	status, answer := postIngest(t, ingested, "application/x-ndjson", body.String(), "")
	require.Equal(t, http.StatusOK, status, "body=%v", answer)
	rowFilterCH(t, http.MethodPost, url.Values{"query": {"INSERT INTO " + direct + " FORMAT JSONEachRow"}}, strings.NewReader(body.String()))
	eventuallyRows(t, ingested, "1", uint64(len(numbers)))

	read := func(table string) [][]string {
		out := rowFilterCH(t, http.MethodPost, url.Values{}, strings.NewReader(
			"SELECT hex(reinterpretAsUInt64(f)), hex(reinterpretAsUInt32(f32)), hex(reinterpretAsUInt64(typed.n)), "+
				"toString(doc.n), toString(dyn), dynamicType(doc.n), dynamicType(dyn) FROM "+table+" ORDER BY id FORMAT TSV"))
		var rows [][]string
		for line := range strings.Lines(string(out)) {
			rows = append(rows, strings.Split(strings.TrimSuffix(line, "\n"), "\t"))
		}
		return rows
	}
	got, want := read(ingested), read(direct)
	require.Len(t, want, len(numbers))
	require.Len(t, got, len(numbers))
	for i, n := range numbers {
		assert.Equal(t, want[i][:3], got[i][:3], "%s: the typed values", n)
		assert.Equal(t, want[i][3:5], got[i][3:5], "%s: the untyped values", n)
		assert.Equal(t, want[i][5:], got[i][5:], "%s: the types", n)
	}
}

// TestIngest_KeysAgainstADirectInsert compares the fields of objects with what
// the same body stores directly, whatever characters their keys hold.
func TestIngest_KeysAgainstADirectInsert(t *testing.T) {
	t.Parallel()
	const columns = "id UInt32, tup Tuple(`a&b` Int64, `<c>` String), dyn Dynamic, doc JSON, m Map(String, Int64)"
	const body = `{"id":1,"tup":{"a&b":7,"<c>":"x&y"},"dyn":{"a&b":7,"<c>":2.0," ":"z"},"doc":{"a&b":7,"<c>":2.0},"m":{"a&b":7}}`

	ingested, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")
	status, answer := postIngest(t, ingested, "application/json", body, "")
	require.Equal(t, http.StatusOK, status, "body=%v", answer)
	rowFilterCH(t, http.MethodPost, url.Values{"query": {"INSERT INTO " + direct + " FORMAT JSONEachRow"}}, strings.NewReader(body))
	eventuallyRows(t, ingested, "1", 1)

	read := func(table string) string {
		return string(rowFilterCH(t, http.MethodPost, url.Values{}, strings.NewReader("SELECT tup, dyn, dynamicType(dyn), doc, m FROM "+table+" FORMAT TSV")))
	}
	want := read(direct)
	require.Contains(t, want, "(7,'x&y')")
	assert.Equal(t, want, read(ingested))
}

// TestIngest_TimesAgainstADirectInsert compares the times near the ends of a
// type's range with what the same body stores directly. One past the range that
// ClickHouse writes in UTC is stored as the nearest end of it, where a direct
// INSERT limits it in the column's zone.
func TestIngest_TimesAgainstADirectInsert(t *testing.T) {
	t.Parallel()
	const columns = "id UInt32, west DateTime64(3, 'America/New_York'), east DateTime64(3, 'Asia/Tokyo'), utc DateTime64(3, 'UTC'), d Date32"
	times := []string{
		`"2026-01-01 00:00:00"`, `"1900-01-01 00:00:00"`, `"1899-12-31 12:00:00"`,
		`"2299-12-31 23:59:59"`, `"2300-01-01 09:00:00"`, `"9999-12-31 23:59:59"`, `"9999-12-31T23:59:59Z"`,
	}
	var body strings.Builder
	for i, at := range times {
		fmt.Fprintf(&body, `{"id":%d,"west":%s,"east":%s,"utc":%s,"d":%s}`+"\n", i, at, at, at, at[:11]+`"`)
	}

	ingested, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")
	status, answer := postIngest(t, ingested, "application/x-ndjson", body.String(), "")
	require.Equal(t, http.StatusOK, status, "body=%v", answer)
	rowFilterCH(t, http.MethodPost, url.Values{"query": {"INSERT INTO " + direct + " FORMAT JSONEachRow"}, "date_time_input_format": {"best_effort"}}, strings.NewReader(body.String()))
	eventuallyRows(t, ingested, "1", uint64(len(times)))

	read := func(table string) string {
		return string(rowFilterCH(t, http.MethodPost, url.Values{}, strings.NewReader(
			"SELECT id, toUnixTimestamp64Milli(west), toUnixTimestamp64Milli(east), toUnixTimestamp64Milli(utc), toInt32(d) FROM "+table+" ORDER BY id FORMAT TSV")))
	}
	first := time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	last := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	if chversion.Line(chversion.Test) == "26.3" {
		first, last = time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2299, 12, 31, 23, 59, 59, 0, time.UTC)
	}
	stored := read(direct)
	var want strings.Builder
	for line := range strings.Lines(stored) {
		cells := strings.Split(line, "\t")
		for i := 1; i <= 3; i++ {
			at, err := strconv.ParseInt(cells[i], 10, 64)
			require.NoError(t, err)
			cells[i] = strconv.FormatInt(min(max(at, first.UnixMilli()), last.UnixMilli()), 10)
		}
		want.WriteString(strings.Join(cells, "\t"))
	}
	assert.NotEqual(t, stored, want.String(), "no time is past the range in UTC")
	assert.Equal(t, want.String(), read(ingested))
}

// TestIngest_ComputedColumns_FlowToClickHouse is the CI-visible guard for the
// class that broke ingest outright once the worker began naming columns
// explicitly: ClickHouse refuses a MATERIALIZED column in an INSERT column list
// (code 44, and insert_allow_materialized_columns defaults to 0) and an ALIAS
// one (code 16). A table carrying either could ingest under the old
// column-less `FORMAT JSONEachRow` and could not under the new statement —
// every row to the DLQ, or redelivered forever where the DLQ is off.
//
// No fixture in the suite declared such a column, which is exactly why the
// whole pipeline was green while this was broken. This is that fixture: it
// drives the real path — HTTP ingest, NATS, the worker's INSERT — and asserts
// the row lands AND the server computed the derived values.
func TestIngest_ComputedColumns_FlowToClickHouse(t *testing.T) {
	e := env(t)
	ctx := context.Background()

	table := createTable(t,
		"user_id String, value Float64, "+
			"digest String MATERIALIZED concat('d:', user_id), "+
			"doubled Float64 ALIAS value * 2",
		"ORDER BY user_id",
	)

	body := `{"user_id":"carol","value":21}`
	resp, err := httpPost(
		ctx,
		e.baseURL+"/v1/ingest?table="+url.QueryEscape(table),
		"application/json",
		strings.NewReader(body),
	)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	assert.Eventually(t, func() bool {
		var count uint64
		err := e.chConn.QueryRow(ctx,
			fmt.Sprintf("SELECT count() FROM %s WHERE user_id = 'carol'", table),
		).Scan(&count)
		return err == nil && count == 1
	}, 30*time.Second, 250*time.Millisecond,
		"row never landed — a computed column in the INSERT column list fails the whole batch")

	// The point of leaving them out of the statement: ClickHouse still fills
	// them. If the row inserted but these were empty, the column list was wrong
	// in the other direction.
	var digest string
	var doubled float64
	require.NoError(t, e.chConn.QueryRow(ctx,
		fmt.Sprintf("SELECT digest, doubled FROM %s WHERE user_id = 'carol'", table),
	).Scan(&digest, &doubled))
	assert.Equal(t, "d:carol", digest, "MATERIALIZED column computed by the server")
	assert.InDelta(t, 42.0, doubled, 0.001, "ALIAS column resolved by the server")
}

// TestIngest_SuppliedComputedColumn_Rejected: the other half — a record that
// names a computed column is refused at the API with a 400 naming it, rather
// than having the value silently dropped by the positional encoder. The
// refusal is ClickHouse's own: a MATERIALIZED column is not one a record may
// carry, so the parser answers with its own message and code (117).
func TestIngest_SuppliedComputedColumn_Rejected(t *testing.T) {
	table := createTable(t,
		"user_id String, digest String MATERIALIZED concat('d:', user_id)",
		"ORDER BY user_id",
	)

	status, body := postIngest(t, table, "application/json", `{"user_id":"dave","digest":"forged"}`, "")
	require.Equal(t, http.StatusBadRequest, status, "body=%v", body)
	assert.Contains(t, body["error"], "digest")
	assert.EqualValues(t, 117, body["exception_code"], "ClickHouse's own code, not a gateway guess")
}

// postIngest is one POST to /v1/ingest with a verbatim body and an explicit
// Content-Type, as the suite's default admin caller or, with authorization
// set (bearer), as the role its token names.
func postIngest(t *testing.T, table, contentType, body, authorization string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
		env(t).baseURL+"/v1/ingest?table="+url.QueryEscape(table), strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", contentType)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var decoded map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&decoded))
	return resp.StatusCode, decoded
}

// eventuallyRows waits out the ingest worker's batch window for the count of
// rows matching where to be want. A want of 0 holds only once something posted
// later has landed, so the tests asserting an absence post a record that
// lands after the refused ones and wait for it first.
//
// Each wait is most of the worker's batch window, idle, so the tests here
// that wait run in parallel: each writes and reads a table of its own, and a
// policy it adopts grants on that table alone (withPolicy holds the union).
func eventuallyRows(t *testing.T, table, where string, want uint64) {
	t.Helper()
	ctx := context.Background()
	assert.Eventually(t, func() bool {
		var count uint64
		err := env(t).chConn.QueryRow(ctx,
			fmt.Sprintf("SELECT count() FROM %s WHERE %s", table, where)).Scan(&count)
		return err == nil && count == want
	}, 30*time.Second, 250*time.Millisecond, "expected %d row(s) in %s WHERE %s", want, table, where)
}

// requireRefused asserts ClickHouse's refusal of a whole body: a 400 with the
// clickhouse.rejected class, its code, and the record it failed on.
func requireRefused(t *testing.T, status int, body map[string]any, record int) {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, status, "body=%v", body)
	assert.Equal(t, "clickhouse.rejected", body["code"])
	assert.NotZero(t, body["exception_code"])
	assert.True(t, strings.HasPrefix(fmt.Sprint(body["error"]), fmt.Sprintf("record %d: ", record)), "body=%v", body)
}

// landsAfter posts one good record and waits for it, then asserts that none of
// where's rows landed: a refused body published nothing before the record that
// follows it.
func landsAfter(t *testing.T, table, where string) {
	t.Helper()
	status, body := postIngest(t, table, "application/json", `{"user_id":"after"}`, "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	eventuallyRows(t, table, "user_id = 'after'", 1)
	eventuallyRows(t, table, where, 0)
}

// A single-line JSON array with one bad record refuses the whole request, as a
// ClickHouse INSERT of the array does: none of it lands. Asserted in the
// table, not only in the response.
func TestIngest_CompactArray_OneBadRecord_NothingLands(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "application/json",
		`[{"user_id":"a1","value":1},{"user_id":"a2","value":"not-a-number"},{"user_id":"a3","value":3}]`, "")
	requireRefused(t, status, body, 2)
	landsAfter(t, table, "user_id IN ('a1','a2','a3')")
}

// CSV is positional in the table's declaration order. The end-to-end
// assertion is what makes the positional contract real: a column-order bug
// would still answer 200.
func TestIngest_CSVBody_LandsInClickHouse(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/csv", "\"c1\",\"click\",7\n\"c2\",\"view\",9\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 2, body["succeeded"])

	eventuallyRows(t, table, "user_id = 'c1' AND event_type = 'click' AND value = 7", 1)
	eventuallyRows(t, table, "user_id = 'c2' AND event_type = 'view' AND value = 9", 1)
}

// A bare text/csv is ClickHouse's default CSV, so a first line spelling the
// column names is consumed as a header and only the data rows land.
func TestIngest_BareCSVHeader_LandsInClickHouse(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/csv", "user_id,event_type,value\n\"d1\",\"click\",7\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 1, body["total"], "the detected header is not a record")
	assert.EqualValues(t, 1, body["succeeded"])

	eventuallyRows(t, table, "user_id = 'd1' AND value = 7", 1)
	eventuallyRows(t, table, "user_id = 'user_id'", 0)
}

// header=absent is strictly positional, so the same header line is a record
// ClickHouse refuses, which refuses the body: nothing reaches the table.
func TestIngest_CSVHeaderAbsent_RefusesTheHeaderLine(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/csv; header=absent", "user_id,event_type,value\n\"a1\",\"click\",7\n", "")
	requireRefused(t, status, body, 1)
	landsAfter(t, table, "user_id IN ('a1','user_id')")
}

// TSV is CSV's tab-separated twin; a bad row beside a good one refuses the
// body, so neither lands.
func TestIngest_TSVBody_LandsInClickHouse(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/tab-separated-values", "t1\tclick\t5\nt2\tview\t6\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 2, body["succeeded"])
	eventuallyRows(t, table, "user_id = 't1' AND value = 5", 1)
	eventuallyRows(t, table, "user_id = 't2' AND value = 6", 1)

	status, body = postIngest(t, table, "text/tab-separated-values", "t3\tclick\t5\nt4\tview\tnope\n", "")
	requireRefused(t, status, body, 2)
	landsAfter(t, table, "user_id IN ('t3','t4')")
}

// text/csv; header=present addresses the columns by the header, in any order:
// the header is not a record, a column it omits takes the table's own
// DEFAULT.
func TestIngest_CSVWithNamesBody_LandsInClickHouse(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32 DEFAULT 42", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/csv; header=present", "event_type,user_id\nclick,h1\nview,h2\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 2, body["total"], "the header line is not a record")
	assert.EqualValues(t, 2, body["succeeded"])

	eventuallyRows(t, table, "user_id = 'h1' AND event_type = 'click' AND value = 42", 1)
	eventuallyRows(t, table, "user_id = 'h2' AND event_type = 'view' AND value = 42", 1)
}

// The tab-separated twin of the header=present case; a bad row beside a good
// one refuses the body, counting data lines (the header is not record 1).
func TestIngest_TSVWithNamesBody_LandsInClickHouse(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, event_type String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/tab-separated-values; header=present",
		"value\tuser_id\tevent_type\n5\tn1\tclick\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 1, body["succeeded"])
	eventuallyRows(t, table, "user_id = 'n1' AND value = 5", 1)

	status, body = postIngest(t, table, "text/tab-separated-values; header=present",
		"value\tuser_id\tevent_type\n5\tn2\tclick\nnope\tn3\tview\n", "")
	requireRefused(t, status, body, 2)
	landsAfter(t, table, "user_id IN ('n2','n3')")
}

// A header naming a column the table does not have is ClickHouse's own
// refusal of the body, before any record: a whole-request 400 carrying its
// code, and nothing stored.
func TestIngest_WithNamesUnknownHeader_Is400WithCode117(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, value UInt32", "ORDER BY user_id")

	status, body := postIngest(t, table, "text/csv; header=present", "user_id,nosuch\nu1,1\n", "")
	require.Equal(t, http.StatusBadRequest, status, "body=%v", body)
	assert.Equal(t, "clickhouse.rejected", body["code"])
	assert.EqualValues(t, 117, body["exception_code"])
	assert.Contains(t, body["error"], "nosuch")

	status, body = postIngest(t, table, "application/json", `{"user_id":"after","value":2}`, "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	eventuallyRows(t, table, "user_id = 'after'", 1)
	eventuallyRows(t, table, "1", 1)
}

// A column the role may not write is one no INSERT may name in the schema its
// records are parsed against, so a record naming one is ClickHouse's
// refusal — 400 with code 117 — where it used to be the gateway's 403. The same role writing without it still lands, the column taking the
// table's default rather than any value of the caller's.
func TestIngest_DeniedColumn_IsClickHouseCode117(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, secret String", "ORDER BY user_id")
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{DenyColumns: []string{"secret"}}}},
	}})
	writer := bearer(t, "writer", nil)

	status, body := postIngest(t, table, "application/json", `{"user_id":"d1","secret":"leak"}`, writer)
	require.Equal(t, http.StatusBadRequest, status, "body=%v", body)
	assert.Contains(t, body["error"], "secret")
	assert.EqualValues(t, 117, body["exception_code"])

	status, body = postIngest(t, table, "application/json", `{"user_id":"d2"}`, writer)
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	eventuallyRows(t, table, "user_id = 'd2' AND secret = ''", 1)
	eventuallyRows(t, table, "user_id = 'd1'", 0)
}

// Denying a column that DEFAULT and MATERIALIZED expressions read leaves the
// role able to insert, and what lands is what the server computes with the
// denied column at its own default: the DEFAULT column the role writes is
// computed at the gateway from that same default, so the two agree.
func TestIngest_DeniedColumnReadByExpressions_StoresTheServersValues(t *testing.T) {
	t.Parallel()
	table := createTable(t,
		"user_id String, ip String DEFAULT '0.0.0.0', ip_len UInt64 DEFAULT length(ip), "+
			"ip_hash UInt64 MATERIALIZED cityHash64(ip)",
		"ORDER BY user_id")
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{DenyColumns: []string{"ip"}}}},
	}})
	writer := bearer(t, "writer", nil)

	status, body := postIngest(t, table, "application/json", `{"user_id":"m1"}`, writer)
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"m2","ip":"1.2.3.4"}`, writer)
	require.Equal(t, http.StatusBadRequest, status, "body=%v", body)
	assert.EqualValues(t, 117, body["exception_code"])

	eventuallyRows(t, table, "user_id = 'm1' AND ip = '0.0.0.0' AND ip_len = 7 AND ip_hash = cityHash64('0.0.0.0')", 1)
	eventuallyRows(t, table, "user_id = 'm2'", 0)
}

// A role denied a column whose DEFAULT is a generator inserts (#816), and
// each row lands with the value drawn for it.
func TestIngest_DeniedGeneratorColumn_StoresADrawnValue(t *testing.T) {
	t.Parallel()
	table := createTable(t, "id UUID DEFAULT generateUUIDv4(), user_id String", "ORDER BY user_id")
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{DenyColumns: []string{"id"}}}},
	}})
	writer := bearer(t, "writer", nil)

	status, body := postIngest(t, table, "application/x-ndjson", `{"user_id":"g1"}`+"\n"+`{"user_id":"g2"}`+"\n", writer)
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	assert.EqualValues(t, 2, body["succeeded"], "body=%v", body)
	eventuallyRows(t, table, "user_id IN ('g1', 'g2') AND NOT empty(id)", 2)
	eventuallyRows(t, table, fmt.Sprintf("user_id = 'g2' AND id IN (SELECT id FROM %s WHERE user_id = 'g1')", table), 0)
}

// An _eq check on a column the role may not otherwise write stamps it: a
// record omitting it lands with the claim, one supplying the claim lands, and
// one supplying anything else is refused.
func TestIngest_AutoInject_StampsAColumnTheRoleMayNotWrite(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, org_id String", "ORDER BY user_id")
	tmpl := "{{ jwt.org_id }}"
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{
			AllowColumns: []string{"user_id"},
			Check:        map[string]policy.Filter{"org_id": {Eq: &tmpl}},
		}}},
	}})
	writer := bearer(t, "writer", map[string]any{"org_id": "acme"})

	status, body := postIngest(t, table, "application/json", `{"user_id":"s1"}`, writer)
	require.Equal(t, http.StatusOK, status, "absent → stamped; body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"s2","org_id":"acme"}`, writer)
	require.Equal(t, http.StatusOK, status, "supplied and matching; body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"s3","org_id":"other"}`, writer)
	require.Equal(t, http.StatusForbidden, status, "supplied and not matching; body=%v", body)

	eventuallyRows(t, table, "user_id IN ('s1', 's2') AND org_id = 'acme'", 2)
	eventuallyRows(t, table, "user_id = 's3'", 0)
}

// An EPHEMERAL column's value feeds the DEFAULT over it, in the formats that
// name their columns, and the stored row holds what that DEFAULT computed.
func TestIngest_EphemeralColumn_FeedsTheStoredDefault(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, raw String EPHEMERAL '', raw_len UInt64 DEFAULT length(raw)", "ORDER BY user_id")

	status, body := postIngest(t, table, "application/json", `{"user_id":"e1","raw":"abcd"}`, "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	status, body = postIngest(t, table, "text/csv; header=present", "raw,user_id\nabcdef,e2\n", "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"e3"}`, "")
	require.Equal(t, http.StatusOK, status, "body=%v", body)

	eventuallyRows(t, table, "user_id = 'e1' AND raw_len = 4", 1)
	eventuallyRows(t, table, "user_id = 'e2' AND raw_len = 6", 1)
	eventuallyRows(t, table, "user_id = 'e3' AND raw_len = 0", 1)
}

// An _eq check fills a record that omits its column from the claim, keeps a
// record's own value when it matches, and refuses one that does not (403,
// nothing stored).
func TestIngest_AutoInject_FillsAnAbsentCheckColumn(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, tenant String", "ORDER BY user_id")
	tmpl := "{{ jwt.tenant }}"
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"tenant": {Eq: &tmpl}}}}},
	}})
	writer := bearer(t, "writer", map[string]any{"tenant": "acme"})

	status, body := postIngest(t, table, "application/json", `{"user_id":"i1"}`, writer)
	require.Equal(t, http.StatusOK, status, "absent → injected; body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"i2","tenant":"acme"}`, writer)
	require.Equal(t, http.StatusOK, status, "supplied and matching; body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"i3","tenant":"other"}`, writer)
	require.Equal(t, http.StatusForbidden, status, "supplied and not matching; body=%v", body)
	assert.Contains(t, body["error"], "check failed")

	eventuallyRows(t, table, "user_id = 'i1' AND tenant = 'acme'", 1)
	eventuallyRows(t, table, "user_id = 'i2' AND tenant = 'acme'", 1)
	eventuallyRows(t, table, "user_id = 'i3'", 0)
}

// An _in check has no single value to inject, so a record omitting its column
// is judged on the TABLE's default rather than refused for the absence. Both
// directions, because the outcome is entirely what the default happens to be.
func TestIngest_CheckIn_AbsentColumn_TestsTheTableDefault(t *testing.T) {
	t.Parallel()
	tmpl := "{{ jwt.tenants }}"
	policyFor := func(table string) policy.Policy {
		return policy.Policy{Tables: map[string]policy.TablePolicy{
			table: {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"tenant": {In: &tmpl}}}}},
		}}
	}
	claims := map[string]any{"tenants": []any{"acme", "globex"}}

	t.Run("a default outside the set is refused", func(t *testing.T) {
		t.Parallel()
		table := createTable(t, "user_id String, tenant String", "ORDER BY user_id")
		withPolicy(t, policyFor(table))
		writer := bearer(t, "writer", claims)
		status, body := postIngest(t, table, "application/json", `{"user_id":"n1"}`, writer)
		require.Equal(t, http.StatusForbidden, status, "body=%v", body)
		assert.Contains(t, body["error"], "check failed")
		status, body = postIngest(t, table, "application/json", `{"user_id":"n2","tenant":"globex"}`, writer)
		require.Equal(t, http.StatusOK, status, "body=%v", body)
		eventuallyRows(t, table, "user_id = 'n2'", 1)
		eventuallyRows(t, table, "user_id = 'n1'", 0)
	})

	t.Run("a default inside the set is admitted", func(t *testing.T) {
		t.Parallel()
		table := createTable(t, "user_id String, tenant String DEFAULT 'acme'", "ORDER BY user_id")
		withPolicy(t, policyFor(table))
		status, body := postIngest(t, table, "application/json", `{"user_id":"n3"}`, bearer(t, "writer", claims))
		require.Equal(t, http.StatusOK, status, "body=%v", body)
		eventuallyRows(t, table, "user_id = 'n3' AND tenant = 'acme'", 1)
	})
}

// An _eq check on an integer column compares the claim through the strict
// round-trip cast. 2^64+5 does not fit a UInt64, yet a plain String binding
// wrapped it onto 5 in the check — and the injected DEFAULT wraps it onto 5
// too — so a record used to land under tenant 5. Now the check refuses it
// (403) and nothing is published, whether the record omits the column or
// supplies the wrapped value itself; the same policy with a claim that fits
// lands as before.
func TestIngest_IntegerCheckClaimThatDoesNotFit_IsRefused(t *testing.T) {
	t.Parallel()
	table := createTable(t, "user_id String, tenant UInt64", "ORDER BY user_id")
	tmpl := "{{ jwt.tenant }}"
	withPolicy(t, policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"tenant": {Eq: &tmpl}}}}},
	}})
	over := bearer(t, "writer", map[string]any{"tenant": "18446744073709551621"})
	fits := bearer(t, "writer", map[string]any{"tenant": "5"})

	for _, rec := range []string{`{"user_id":"o1"}`, `{"user_id":"o2","tenant":5}`, `{"user_id":"o3","tenant":"18446744073709551621"}`} {
		status, body := postIngest(t, table, "application/json", rec, over)
		require.Equal(t, http.StatusForbidden, status, "%s: body=%v", rec, body)
		assert.Contains(t, body["error"], "check failed", rec)
	}

	status, body := postIngest(t, table, "application/json", `{"user_id":"i1"}`, fits)
	require.Equal(t, http.StatusOK, status, "body=%v", body)
	status, body = postIngest(t, table, "application/json", `{"user_id":"i2","tenant":5}`, fits)
	require.Equal(t, http.StatusOK, status, "body=%v", body)

	// The admitted records were posted after the refused ones, so once they
	// have landed a published refusal would have landed too.
	eventuallyRows(t, table, "user_id IN ('i1', 'i2') AND tenant = 5", 2)
	eventuallyRows(t, table, "user_id IN ('o1', 'o2', 'o3')", 0)
	eventuallyRows(t, table, "1 = 1", 2)
}
