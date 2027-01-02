//go:build integration

package tests

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// directInsert sends body straight to ClickHouse and returns the exception code
// it answers with, "" for a stored one.
func directInsert(t *testing.T, table, format, body string) string {
	t.Helper()
	ch := env(t).ch
	query := url.Values{"query": {"INSERT INTO " + table + " FORMAT " + format}, "database": {testCHDatabase}, "async_insert": {"0"}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ch.httpURL()+"/?"+query.Encode(), strings.NewReader(body))
	require.NoError(t, err)
	req.SetBasicAuth(testCHUser, testCHPassword)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.Header.Get("X-ClickHouse-Exception-Code")
}

// TestIngest_RefusedOnlyTogether_InOneBody: a DEFAULT is computed for every row of
// an INSERT when one row leaves its column out, so two records can be refused that
// are stored alone. One body with both is refused as the INSERT of it is, and
// nothing of it is stored; each in a request of its own is stored. The worker names
// every column, with the value the record was given, so its INSERT of both passes.
func TestIngest_RefusedOnlyTogether_InOneBody(t *testing.T) {
	t.Parallel()
	const columns = "id UInt32, a Int32, x Int32 DEFAULT intDiv(10, a)"
	const sent, left = `{"id":1,"a":0,"x":7}`, `{"id":2,"a":5}`
	ingested, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")
	require.Equal(t, "153", directInsert(t, direct, "JSONEachRow", sent+"\n"+left), "ClickHouse refuses the two together")

	status, answer := postIngest(t, ingested, "application/x-ndjson", sent+"\n"+left, "")
	require.Equal(t, http.StatusBadRequest, status, "body=%v", answer)
	assert.EqualValues(t, 153, answer["exception_code"])

	for _, record := range []string{sent, left} {
		status, answer = postIngest(t, ingested, "application/json", record, "")
		require.Equal(t, http.StatusOK, status, "body=%v", answer)
	}
	eventuallyRows(t, ingested, "(id, x) IN ((1, 7), (2, 2))", 2)
	eventuallyRows(t, ingested, "1", 2)
	assert.Empty(t, directInsert(t, direct, "JSONCompactEachRow", "[1,0,7]\n[2,5,2]"), "with x filled in, the two are stored together")
}

// TestIngest_RefusedOnlyTogether_InOneBatch: the worker puts records of many
// requests in one INSERT, where an undeclared JSON path can get another type than
// alone: [true,"x"] holds two strings, and a boolean and a string after [1,"a"], for
// which the computed column here divides by zero. The worker inserts the rows of a refused INSERT one by one,
// so both are stored, once, and only the row that is refused alone too is parked.
func TestIngest_RefusedOnlyTogether_InOneBatch(t *testing.T) {
	const columns = "id UInt32, j JSON, m Int32 MATERIALIZED intDiv(10, NOT (toString(j.a) = 'bad' OR dynamicType(j.a) = 'Array(Dynamic)' AND toString(j.a) LIKE '[true%'))"
	rows := map[int]string{1: `{"a":[1,"a"]}`, 2: `{"a":[true,"x"]}`, 3: `{"a":"bad"}`, 4: `{"a":[2,"b"]}`}
	for _, id := range idRange(10, 60) {
		rows[id] = fmt.Sprintf(`{"a":[%d,"b"]}`, id)
	}
	line := func(id int) string { return fmt.Sprintf("[%d,%s]", id, rows[id]) }

	direct := createTable(t, columns, "ORDER BY id")
	require.Equal(t, "153", directInsert(t, direct, "JSONCompactEachRow", line(1)+"\n"+line(2)), "ClickHouse refuses the two together")
	require.Empty(t, directInsert(t, direct, "JSONCompactEachRow", line(1)))
	require.Empty(t, directInsert(t, direct, "JSONCompactEachRow", line(2)))
	require.Equal(t, "153", directInsert(t, direct, "JSONCompactEachRow", line(3)))

	for name, tt := range map[string]struct{ ids, parked []int }{
		"all fine alone":       {ids: []int{1, 2, 4}},
		"one is refused alone": {ids: []int{1, 2, 3, 4}, parked: []int{3}},
		"among many good ones": {ids: slices.Concat(idRange(10, 30), []int{1, 2, 3}, idRange(40, 30)), parked: []int{3}},
	} {
		t.Run(name, func(t *testing.T) {
			table := createTable(t, columns, "ORDER BY id")
			w := startIsolationWorker(t)
			msgs := map[int]*testutil.MockMessage{}
			for _, id := range tt.ids {
				data, err := json.Marshal(ingest.EventMessage{
					TableName:         table,
					ReceivedTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
					Format:            ingest.FormatJSONCompactEachRow,
					Columns:           []string{"id", "j"},
					Row:               json.RawMessage(line(id)),
				})
				require.NoError(t, err)
				msgs[id] = &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: table}, MsgData: data}
				w.deliver(msgs[id].Message())
			}
			requireSettled(t, msgs)
			assert.Equal(t, without(slices.Sorted(slices.Values(tt.ids)), tt.parked...), storedIDs(t, table), "every other row is stored, once")
			var parked []int
			for _, p := range w.queue.Published() {
				assert.True(t, p.DeadLetter)
				assert.Contains(t, p.Headers.Get("X-DLQ-Error"), "Code: 153")
				var event ingest.EventMessage
				require.NoError(t, json.Unmarshal(p.Data, &event))
				var id int
				_, err := fmt.Sscanf(string(event.Row), "[%d,", &id)
				require.NoError(t, err)
				parked = append(parked, id)
			}
			assert.Equal(t, tt.parked, parked)
		})
	}
}

// TestIngest_LongIntegerBesideAFloat: records of two requests meet in one INSERT,
// which stores what a direct INSERT of the two does, and loses neither. In one body,
// 26.3 cannot judge them on a table that computes a column, and refuses the body.
func TestIngest_LongIntegerBesideAFloat(t *testing.T) {
	t.Parallel()
	const columns = "id UInt32, d Dynamic, kind String MATERIALIZED dynamicType(d)"
	const float, long = `{"id":1,"d":1.5}`, `{"id":2,"d":18446744073709551616}`
	ingested, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")

	if chversion.Line(chversion.Test) == "26.3" {
		status, answer := postIngest(t, ingested, "application/x-ndjson", float+"\n"+long, "")
		require.Equal(t, http.StatusUnprocessableEntity, status, "body=%v", answer)
	}
	for _, record := range []string{float, long} {
		status, answer := postIngest(t, ingested, "application/json", record, "")
		require.Equal(t, http.StatusOK, status, "body=%v", answer)
	}
	require.Empty(t, directInsert(t, direct, "JSONEachRow", float+"\n"+long))
	eventuallyRows(t, ingested, "1", 2)
	read := func(table string) string {
		return string(rowFilterCH(t, http.MethodPost, url.Values{}, strings.NewReader("SELECT id, d, dynamicType(d), kind FROM "+table+" ORDER BY id FORMAT TSV")))
	}
	stored := read(direct)
	t.Log(stored)
	assert.Equal(t, stored, read(ingested))
}
