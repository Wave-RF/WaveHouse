package ingest

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// unknownBackground is what ClickHouse 26.6 answers a statement that names
// run_query_in_background.
func unknownBackground() *http.Response {
	return chAnswer(404, 115, "Setting run_query_in_background is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings. (UNKNOWN_SETTING) (version 26.6.3.62 (official build))")
}

// checkedAnswer is ClickHouse's answer to the worker's check.
func checkedAnswer() *http.Response {
	return &http.Response{StatusCode: 200, Header: http.Header{"X-Clickhouse-Query-Id": {"q"}}, Body: io.NopCloser(strings.NewReader("1\n"))}
}

// page is an answer that nothing marks as ClickHouse's.
func page(status int, text string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(text))}
}

// uncheckedWorker is newTestWorker with rt given the worker's checks too.
func uncheckedWorker(rt http.RoundTripper) (*IngestWorker, *testutil.MockPublisher, func()) {
	w, pub, _, wait := newTestWorker(rt)
	w.clients = chconn.NewHTTPClients(func(*tls.Config) *http.Client { return &http.Client{Transport: rt} })
	return w, pub, wait
}

// sent is what rt got: "check", or "insert" with the run_query_in_background it
// was sent with, if any.
func sent(t *testing.T, rt *testutil.MockRoundTripper) []string {
	t.Helper()
	var out []string
	for _, r := range rt.Captured() {
		u, err := url.Parse(r.URL)
		require.NoError(t, err)
		if u.Query().Get("query") == checkQuery {
			assert.Equal(t, []string{"0"}, u.Query()["run_query_in_background"])
			out = append(out, "check")
			continue
		}
		out = append(out, strings.TrimSpace("insert "+u.Query().Get("run_query_in_background")))
	}
	return out
}

func eventMsgs(t *testing.T, table string, n int) []*testutil.MockMessage {
	t.Helper()
	msgs := make([]*testutil.MockMessage, n)
	for i := range msgs {
		msgs[i] = newIngestMsg(t, table, "", map[string]any{"id": i + 1})
	}
	return msgs
}

func requireAcked(t *testing.T, msgs []*testutil.MockMessage) {
	t.Helper()
	for i, m := range msgs {
		require.True(t, m.DoubleAcked.Load(), "row %d is acked", i)
		require.False(t, m.Naked.Load(), "row %d is not handed back", i)
	}
}

func requireHandedBack(t *testing.T, msgs []*testutil.MockMessage) {
	t.Helper()
	for i, m := range msgs {
		require.False(t, m.DoubleAcked.Load(), "row %d stays in the queue", i)
		require.True(t, m.Naked.Load(), "row %d is handed back", i)
		require.Positive(t, m.NakDelay.Load(), "row %d comes back after a backoff", i)
	}
}

// TestInsertToClickHouse_SendsItsSettings: an INSERT names every setting under
// which a profile could have ClickHouse report success for rows it did not
// store, and the two that make a batch one block. The integration tests show
// what each one is for.
func TestInsertToClickHouse_SendsItsSettings(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	w, _, _, wait := newTestWorker(rt)
	flush(context.Background(), w, "events", parseAll(t, w, eventMsgs(t, "events", 1)...))
	wait()

	require.Len(t, rt.Captured(), 1)
	u, err := url.Parse(rt.Captured()[0].URL)
	require.NoError(t, err)
	for name, want := range map[string]string{
		"async_insert":                    "0",
		"wait_for_async_insert":           "1",
		"input_format_allow_errors_num":   "0",
		"input_format_allow_errors_ratio": "0",
		"timeout_overflow_mode":           "throw",
		"send_progress_in_http_headers":   "0",
		"insert_deduplication_token":      "",
		"min_insert_block_size_rows":      "1048449",
		"min_insert_block_size_bytes":     "268402944",
		"run_query_in_background":         "0",
	} {
		assert.Equal(t, []string{want}, u.Query()[name], name)
	}
}

// TestFlushTable_UnknownBackgroundSetting: a ClickHouse that says it does not
// know run_query_in_background, to the check or to an INSERT, gets the INSERTs
// of the next minute without it, and is then asked again.
func TestFlushTable_UnknownBackgroundSetting(t *testing.T) {
	t.Parallel()
	var checkKnows, insertKnows bool
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		q := req.URL.Query()
		switch check := q.Get("query") == checkQuery; {
		case check && !checkKnows, !check && !insertKnows && q.Has("run_query_in_background"):
			return unknownBackground(), nil
		case check:
			return checkedAnswer(), nil
		}
		return okAnswer(), nil
	}}
	w, pub, wait := uncheckedWorker(rt)
	now := time.Now()
	w.now = func() time.Time { return now }
	for i, step := range []struct {
		after                   time.Duration
		checkKnows, insertKnows bool
		want                    []string
	}{
		{0, false, false, []string{"check", "insert"}},
		{time.Minute - time.Nanosecond, true, true, []string{"insert"}},
		{time.Nanosecond, true, true, []string{"check", "insert 0"}},
		{time.Second, true, true, []string{"insert 0"}},
		{time.Second, true, false, []string{"insert 0", "insert"}}, // an older server has its turn
		{time.Minute - time.Nanosecond, true, false, []string{"insert"}},
		{time.Nanosecond, true, true, []string{"check", "insert 0"}},
	} {
		now = now.Add(step.after)
		checkKnows, insertKnows = step.checkKnows, step.insertKnows
		before := len(rt.Captured())
		msgs := eventMsgs(t, "events", 2)
		flush(context.Background(), w, "events", parseAll(t, w, msgs...))
		wait()
		requireAcked(t, msgs)
		assert.Equal(t, step.want, sent(t, rt)[before:], "flush %d", i)
	}
	for i, r := range rt.Captured() {
		u, err := url.Parse(r.URL)
		require.NoError(t, err)
		assert.Equal(t, []string{"test_db"}, u.Query()["database"], sent(t, rt)[i])
		if sent(t, rt)[i] != "check" {
			assert.Equal(t, "[1]\n[2]\n", string(r.Body), "each INSERT carries the whole batch")
		}
	}
	assert.Empty(t, pub.Published())
	assert.Zero(t, w.backoffs.open.Load(), "the refusal opens no backoff")
}

// TestFlushTable_CheckHoldsTheRows: an answer to the check that is not
// ClickHouse's success has no row sent, isolated or parked, whatever its code
// would say of an INSERT. The rows wait under the pool's backoff and are written
// once the check succeeds.
func TestFlushTable_CheckHoldsTheRows(t *testing.T) { //nolint:paralleltest // captures the default logger
	const noHeader = "a proxy does not pass on ClickHouse's X-ClickHouse-* response headers"
	tests := []struct {
		name   string
		answer func() (*http.Response, error)
		class  string
		logged string
	}{
		{"a proxy that removes the headers", func() (*http.Response, error) { return page(200, "1\n"), nil }, "unknown", noHeader},
		{"another server's page", func() (*http.Response, error) { return page(200, "<html>"), nil }, "unknown", noHeader},
		{"a proxy without a ClickHouse", func() (*http.Response, error) { return page(502, "Bad Gateway"), nil }, "unavailable", noHeader},
		{"a proxy that takes no request", func() (*http.Response, error) { return page(413, ""), nil }, "unknown", noHeader},
		{"no connection", func() (*http.Response, error) { return nil, &net.OpError{Op: "dial", Err: net.ErrClosed} }, "unavailable", "dial"},
		{"a wrong password", func() (*http.Response, error) { return chAnswer(401, 194, "Authentication failed"), nil }, "denied", "Code: 194"},
		{"the setting is forbidden", func() (*http.Response, error) {
			return chAnswer(500, 452, "Setting run_query_in_background should not be changed"), nil
		}, "denied", "Setting run_query_in_background"},
		{"a code that would reject an INSERT", func() (*http.Response, error) { return chAnswer(404, 81, "no database"), nil }, "unknown", "Code: 81"},
		{"a code that would split one", func() (*http.Response, error) { return chAnswer(500, 241, "memory limit"), nil }, "unavailable", "Code: 241"},
		{"a code of one table", func() (*http.Response, error) { return chAnswer(403, 497, "not enough privileges"), nil }, "denied", "Code: 497"},
	}
	for _, tt := range tests { //nolint:paralleltest // as above
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelWarn)
			failing := true
			rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
				switch {
				case failing:
					return tt.answer()
				case req.URL.Query().Get("query") == checkQuery:
					return checkedAnswer(), nil
				}
				return okAnswer(), nil
			}}
			w, pub, wait := uncheckedWorker(rt)
			now := time.Now()
			w.now = func() time.Time { return now }
			write := func() []*testutil.MockMessage {
				now = now.Add(testCap) // past any backoff
				msgs := eventMsgs(t, "events", 3)
				flush(context.Background(), w, "events", parseAll(t, w, msgs...))
				wait()
				return msgs
			}
			requireHandedBack(t, write())
			assert.True(t, w.backoffs.isOpen(w.target(tenant.Default), ""), "the pool backs off, not the table")
			requireHandedBack(t, write())
			assert.Equal(t, []string{"check", "check"}, sent(t, rt), "a failed check is not remembered")
			assert.Contains(t, logs.String(), tt.logged)
			assert.Contains(t, logs.String(), `"class":"`+tt.class+`"`)

			failing = false
			requireAcked(t, write())
			assert.Equal(t, []string{"check", "check", "check", "insert 0"}, sent(t, rt))
			assert.Len(t, pub.RecordedData(), 3)
			assert.Empty(t, pub.Published(), "nothing is parked")
		})
	}
}

// TestFlushTable_InsertsSuccessNeedsNoHeader: a proxy that removes ClickHouse's
// headers from an INSERT's answer alone does not turn the success into a failure.
func TestFlushTable_InsertsSuccessNeedsNoHeader(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("query") == checkQuery {
			return checkedAnswer(), nil
		}
		return page(200, ""), nil
	}}
	w, pub, wait := uncheckedWorker(rt)
	msgs := eventMsgs(t, "events", 3)
	flush(context.Background(), w, "events", parseAll(t, w, msgs...))
	wait()
	requireAcked(t, msgs)
	assert.Equal(t, []string{"check", "insert 0"}, sent(t, rt))
	assert.Len(t, pub.RecordedData(), 3)
}

// TestFlushTable_OneCheckForAPool: tables that flush at once share one check, a
// minute long.
func TestFlushTable_OneCheckForAPool(t *testing.T) {
	t.Parallel()
	var checks, inserts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("query") == checkQuery {
			checks.Add(1)
			time.Sleep(50 * time.Millisecond) // for the other flushes to arrive
			w.Header().Set("X-ClickHouse-Query-Id", "q")
			return
		}
		inserts.Add(1)
	}))
	t.Cleanup(srv.Close)
	w, _, wait := uncheckedWorker(http.DefaultTransport)
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{URL: srv.URL, Username: "u", Database: "db"} }
	now := time.Now()
	w.now = func() time.Time { return now }
	for i, step := range []struct {
		after  time.Duration
		checks int32
	}{{0, 1}, {time.Minute - time.Nanosecond, 1}, {time.Nanosecond, 2}} {
		now = now.Add(step.after)
		var all []*testutil.MockMessage
		batches := map[string][]parsedMsg{}
		for table := range 8 {
			name := fmt.Sprintf("events_%d", table)
			msgs := eventMsgs(t, name, 2)
			all = append(all, msgs...)
			batches[name] = parseAll(t, w, msgs...)
		}
		var wg sync.WaitGroup
		for name, batch := range batches {
			wg.Go(func() { flush(context.Background(), w, name, batch) })
		}
		wg.Wait()
		wait()
		requireAcked(t, all)
		assert.Equal(t, step.checks, checks.Load())
		assert.Equal(t, int32(8*(i+1)), inserts.Load())
	}
}

// TestFlushTable_CheckOutlivesItsFlush: the flush that asks runs out of time, and
// the answer still counts for one that waits with it. The check has a time limit of its
// own, though no flush here has one for its statements.
func TestFlushTable_CheckOutlivesItsFlush(t *testing.T) {
	t.Parallel()
	answer := make(chan struct{})
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("query") == checkQuery {
			ends, limited := req.Context().Deadline()
			assert.True(t, limited && time.Until(ends) <= checkTimeout, "the check ends by itself")
			select {
			case <-answer:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		}
		return checkedAnswer(), nil
	}}
	w, _, wait := uncheckedWorker(rt)
	first, second := eventMsgs(t, "events", 2), eventMsgs(t, "clicks", 2)
	firstRows, secondRows := parseAll(t, w, first...), parseAll(t, w, second...)

	ackWait := w.consumer.AckWait
	received := time.Now().Add(FlushMargin(ackWait) - ackWait + 50*time.Millisecond) // leaves the flush 50 ms
	var asks, waits sync.WaitGroup
	asks.Go(func() {
		w.flushTable(context.Background(), "events", firstRows, Limits{}, true, received, triggerSize, false)
	})
	require.Eventually(t, func() bool { return rt.Hits() == 1 }, 10*time.Second, time.Millisecond, "the check is out")
	waits.Go(func() { flush(context.Background(), w, "clicks", secondRows) })
	asks.Wait()
	close(answer)
	waits.Wait()
	wait()
	for i, m := range first {
		assert.True(t, m.Naked.Load(), "row %d is handed back at its flush's deadline", i)
	}
	requireAcked(t, second)
	assert.Equal(t, []string{"check", "insert 0"}, sent(t, rt))
}

// TestFlushTable_CheckKeepsToTheFlushsTime: a check that gets no answer ends with
// the time of each flush that waits for it, and holds up no other pool's.
func TestFlushTable_CheckKeepsToTheFlushsTime(t *testing.T) {
	t.Parallel()
	hangs := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "hangs" {
			<-req.Context().Done()
			return nil, req.Context().Err()
		}
		return checkedAnswer(), nil
	}}
	w, pub, wait := uncheckedWorker(hangs)
	w.target = func(id tenant.ID) chconn.Target {
		return chconn.Target{URL: "http://" + id.String(), Username: "u", Database: "db"}
	}
	parsed := func(id tenant.ID, msgs []*testutil.MockMessage) []parsedMsg {
		for _, m := range msgs {
			m.MsgTopic.Tenant = id
		}
		return parseAll(t, w, msgs...)
	}
	first, second, other := eventMsgs(t, "events", 2), eventMsgs(t, "clicks", 2), eventMsgs(t, "events", 2)
	firstRows, secondRows, otherRows := parsed("hangs", first), parsed("hangs", second), parsed("answers", other)

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { flush(ctx, w, "events", firstRows) })
	require.Eventually(t, func() bool { return hangs.Hits() == 1 }, 10*time.Second, time.Millisecond, "the check is out")

	flush(context.Background(), w, "events", otherRows)
	ackWait := w.consumer.AckWait
	received := time.Now().Add(FlushMargin(ackWait) - ackWait + 50*time.Millisecond) // leaves the flush 50 ms
	w.flushTable(context.Background(), "clicks", secondRows, Limits{}, true, received, triggerSize, false)
	for i, m := range second {
		assert.True(t, m.Naked.Load(), "row %d is handed back at its flush's deadline", i)
		assert.Zero(t, m.NakDelay.Load(), "which is no outage")
	}
	cancel()
	wg.Wait()
	wait()
	requireAcked(t, other)
	requireHandedBack(t, first)
	assert.Equal(t, []string{"check", "check", "insert 0"}, sent(t, hangs))
	assert.Empty(t, pub.Published())
}

// TestFlushTable_RefusedSettingKeepsTheRows: a setting ClickHouse does not know
// or the profile forbids is no verdict on a row. The batch goes back whole, and
// the warning has ClickHouse's message, which names the setting.
func TestFlushTable_RefusedSettingKeepsTheRows(t *testing.T) { //nolint:paralleltest // captures the default logger
	tests := []struct {
		name string
		code int
		text string
		sent []string
	}{
		{"unknown", 115, "Setting async_insert is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings. (UNKNOWN_SETTING)", []string{"insert 0", "insert"}},
		{"forbidden", 452, "Setting async_insert should not be changed. (SETTING_CONSTRAINT_VIOLATION)", []string{"insert 0"}},
	}
	for _, tt := range tests { //nolint:paralleltest // captures the default logger
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelWarn)
			rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) { return chAnswer(404, tt.code, tt.text), nil }}
			w, pub, _, wait := newTestWorker(rt)
			msgs := eventMsgs(t, "events", 3)
			flush(context.Background(), w, "events", parseAll(t, w, msgs...))
			wait()

			assert.Equal(t, tt.sent, sent(t, rt), "no row-by-row isolation")
			assert.Empty(t, pub.Published())
			requireHandedBack(t, msgs)
			assert.Contains(t, logs.String(), "Setting async_insert")
			assert.Contains(t, logs.String(), `"class":"denied"`)
		})
	}
}

// TestFlushTable_ExceptionBehindA200: a 200 with an exception is the exception.
func TestFlushTable_ExceptionBehindA200(t *testing.T) {
	t.Parallel()
	const violated = "Constraint `c` for table db.events is violated at row 2. (VIOLATED_CONSTRAINT)"
	tests := []struct {
		name   string
		answer func() *http.Response
	}{
		{"in the header and the text", func() *http.Response { return chAnswer(200, 469, violated) }},
		{"in the text alone", func() *http.Response { return page(200, "Code: 469. DB::Exception: "+violated) }},
		{"in the header alone", func() *http.Response {
			resp := page(200, "")
			resp.Header.Set("X-ClickHouse-Exception-Code", "469")
			return resp
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
				if body, _ := io.ReadAll(req.Body); strings.Contains(string(body), "[2]") {
					return tt.answer(), nil
				}
				return okAnswer(), nil
			}}
			w, pub, _, wait := newTestWorker(rt)
			msgs := eventMsgs(t, "events", 3)
			flush(context.Background(), w, "events", parseAll(t, w, msgs...))
			wait()

			assert.Equal(t, int32(4), rt.Hits(), "the batch, then each row alone")
			requireAcked(t, msgs)
			require.Len(t, pub.Published(), 1, "only the refused row is parked")
			assert.Contains(t, string(pub.Published()[0].Data), "[2]")
		})
	}
}

// TestFlushTable_AnswerCutShort: a 200 that breaks off is a success. ClickHouse
// sends it once it has stored the rows.
func TestFlushTable_AnswerCutShort(t *testing.T) {
	t.Parallel()
	var inserts atomic.Int32
	srv := httptest.NewServer(clickHouse(func(w http.ResponseWriter, r *http.Request) {
		inserts.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		conn, buf, err := w.(http.Hijacker).Hijack()
		if !assert.NoError(t, err) {
			return
		}
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
		_ = buf.Flush()
		_ = conn.Close()
	}))
	t.Cleanup(srv.Close)
	w, pub, wait := uncheckedWorker(http.DefaultTransport)
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{URL: srv.URL, Username: "u", Database: "db"} }
	msgs := eventMsgs(t, "events", 3)
	flush(context.Background(), w, "events", parseAll(t, w, msgs...))
	wait()

	requireAcked(t, msgs)
	assert.Equal(t, int32(1), inserts.Load())
	assert.Empty(t, pub.Published())
}

// TestFlushTable_Redirect: an INSERT that is answered with a redirect is stored
// only if the redirect takes its rows along. net/http follows a 301, 302 or 303
// with a GET, and any page's 200 would read as the rows' success. A check that
// is answered so has no INSERT sent.
func TestFlushTable_Redirect(t *testing.T) {
	t.Parallel()
	for status, stored := range map[int]bool{
		http.StatusMovedPermanently: false, http.StatusFound: false, http.StatusSeeOther: false,
		http.StatusTemporaryRedirect: true, http.StatusPermanentRedirect: true,
	} {
		for _, always := range []bool{false, true} {
			t.Run(fmt.Sprintf("%d check too %t", status, always), func(t *testing.T) {
				t.Parallel()
				var inserts, rows atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					check := r.URL.Query().Get("query") == checkQuery
					if r.URL.Path != "/new" && (always || !check) {
						if !check {
							inserts.Add(1)
						}
						http.Redirect(w, r, "/new?"+r.URL.RawQuery, status)
						return
					}
					body, _ := io.ReadAll(r.Body)
					rows.Add(int32(strings.Count(string(body), "\n"))) //nolint:gosec // three
					w.Header().Set("X-ClickHouse-Query-Id", "q")
				}))
				t.Cleanup(srv.Close)
				w, pub, _, wait := newTestWorker(nil)
				w.clients = chconn.NewHTTPClients(ingestHTTPClient)
				w.target = func(tenant.ID) chconn.Target { return chconn.Target{URL: srv.URL, Username: "u", Database: "db"} }
				msgs := eventMsgs(t, "events", 3)
				flush(context.Background(), w, "events", parseAll(t, w, msgs...))
				wait()

				assert.Empty(t, pub.Published())
				if stored {
					requireAcked(t, msgs)
					assert.Equal(t, int32(3), rows.Load())
					return
				}
				requireHandedBack(t, msgs)
				assert.Zero(t, rows.Load())
				assert.Equal(t, always, inserts.Load() == 0)
			})
		}
	}
}

// TestFlushTable_EndlessRedirect: the worker gives up on an address that keeps
// redirecting to itself, well before the INSERT's timeout.
func TestFlushTable_EndlessRedirect(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > 50 {
			w.WriteHeader(http.StatusTeapot)
			return
		}
		http.Redirect(w, r, r.URL.String(), http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)
	w, _, _, wait := newTestWorker(nil)
	w.clients = chconn.NewHTTPClients(ingestHTTPClient)
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{URL: srv.URL, Username: "u", Database: "db"} }
	msgs := eventMsgs(t, "events", 1)
	flush(context.Background(), w, "events", parseAll(t, w, msgs...))
	wait()

	requireHandedBack(t, msgs)
	assert.Equal(t, int32(10), requests.Load())
}

// TestFlushTable_WarnsOfAShortTimeLimit: every third flush of a table in a row
// that ClickHouse stops at its time limit names the table and the setting. The
// batch is not split, and its rows stay in the queue.
func TestFlushTable_WarnsOfAShortTimeLimit(t *testing.T) { //nolint:paralleltest // captures the default logger
	logs := logtest.Capture(t, slog.LevelWarn)
	const stored, limit, other = 0, 159, 210
	var code int
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		switch code {
		case limit:
			return chAnswer(408, code, "Timeout exceeded: elapsed 1000 ms, maximum: 1000 ms. (TIMEOUT_EXCEEDED)"), nil
		case other:
			return chAnswer(503, code, "Connection reset by peer. (NETWORK_ERROR)"), nil
		}
		return okAnswer(), nil
	}}
	w, pub, _, wait := newTestWorker(rt)
	now := time.Now()
	w.now = func() time.Time { return now }
	for i, step := range []struct {
		code  int
		warns int // so far
	}{
		{limit, 0},
		{limit, 0},
		{limit, 1},
		{limit, 1},
		{limit, 1},
		{limit, 2},
		{limit, 2},
		{stored, 2}, // a flush that writes starts the count again
		{limit, 2},
		{limit, 2},
		{other, 2}, // and so does one that fails for another reason
		{limit, 2},
		{limit, 2},
		{limit, 3},
	} {
		code = step.code
		now = now.Add(testCap) // past any backoff
		msgs := eventMsgs(t, "events", 2)
		flush(context.Background(), w, "events", parseAll(t, w, msgs...))
		wait()
		if step.code != stored {
			requireHandedBack(t, msgs)
		} else {
			requireAcked(t, msgs)
		}
		assert.Equal(t, int32(i+1), rt.Hits(), "one INSERT a flush")
		assert.Equal(t, step.warns, strings.Count(logs.String(), `"setting":"max_execution_time"`), "flush %d", i)
	}
	assert.Contains(t, logs.String(), `"table":"events","setting":"max_execution_time","user":"test_user","failures_in_a_row":3`)
	assert.Empty(t, pub.Published())
}

func TestInsertClass(t *testing.T) {
	t.Parallel()
	for code, want := range map[int32]chconn.Class{
		115: chconn.Denied, 452: chconn.Denied, // the settings are WaveHouse's own
		469: chconn.Rejected, 159: chconn.Unavailable, 497: chconn.Denied,
	} {
		assert.Equal(t, want, insertClass(&chconn.HTTPError{StatusCode: 500, Code: code}), "code %d", code)
	}
	assert.Equal(t, chconn.Unavailable, insertClass(&net.OpError{Op: "dial", Err: net.ErrClosed}))
	assert.Equal(t, chconn.Unknown, insertClass(errors.New("no verdict")))
}
