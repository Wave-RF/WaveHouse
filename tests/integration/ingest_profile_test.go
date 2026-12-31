//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// These tests run the ingest worker as ClickHouse users whose settings profile
// would have ClickHouse report success for rows it did not store. The rows are
// put on the worker's queue directly, so that a bad one reaches the INSERT.

// userAdmin is a ClickHouse user that may create others; startClickHouse adds it.
const (
	userAdmin    = "it_user_admin"
	userAdminXML = "<clickhouse><users><" + userAdmin + "><password>" + testCHPassword + "</password><networks><ip>::/0</ip></networks>" +
		"<profile>default</profile><quota>default</quota><access_management>1</access_management></" + userAdmin + "></users></clickhouse>"
)

// asUserAdmin runs one statement as userAdmin.
func asUserAdmin(t *testing.T, stmt string) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, env(t).ch.httpURL(), strings.NewReader(stmt))
	require.NoError(t, err)
	req.SetBasicAuth(userAdmin, testCHPassword)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(answer))
}

// createUser creates a ClickHouse user with the given settings in its profile.
func createUser(t *testing.T, settings string) string {
	t.Helper()
	name := fmt.Sprintf("it_user_%d", tableCounter.Add(1))
	asUserAdmin(t, "CREATE USER "+name+" IDENTIFIED BY '"+testCHPassword+"' SETTINGS "+settings)
	t.Cleanup(func() { asUserAdmin(t, "DROP USER IF EXISTS "+name) })
	asUserAdmin(t, "GRANT SELECT, INSERT ON "+testCHDatabase+".* TO "+name)
	return name
}

func knowsSetting(t *testing.T, name string) bool {
	t.Helper()
	var known uint64
	require.NoError(t, env(t).chConn.QueryRow(context.Background(), "SELECT count() FROM system.settings WHERE name = ?", name).Scan(&known))
	return known > 0
}

// requireSetting skips the test on a ClickHouse that does not know the setting.
// On a version named by clickHouseVersionVar it fails the test instead: that run
// is there for the tests that the pinned version skips.
func requireSetting(t *testing.T, name string) {
	t.Helper()
	if knowsSetting(t, name) {
		return
	}
	if version := os.Getenv(clickHouseVersionVar); version != "" {
		t.Fatalf("ClickHouse %s, which %s names, has no setting %s", version, clickHouseVersionVar, name)
	}
	t.Skipf("this ClickHouse has no setting %s", name)
}

// directQueue is an ingest.Queue that hands the test the worker's delivery
// handler and records what the worker parks.
type directQueue struct {
	*testutil.MockPublisher
	handler chan func(*mq.Message)
}

func (q *directQueue) CreateConsumer(context.Context, mq.ConsumerConfig) (mq.Consumer, error) {
	return q, nil
}

func (q *directQueue) Consume(h func(*mq.Message), _ int) (func(), <-chan error, error) {
	q.handler <- h
	return func() {}, make(chan error), nil
}

type directWorker struct {
	queue   *directQueue
	deliver func(*mq.Message)
}

// startWorkerAs starts an ingest worker that writes as user to the ClickHouse
// at address.
func startWorkerAs(t *testing.T, address, user string) directWorker {
	t.Helper()
	q := &directQueue{MockPublisher: &testutil.MockPublisher{}, handler: make(chan func(*mq.Message), 1)}
	target := func(tenant.ID) chconn.Target {
		return chconn.Target{URL: address, Username: user, Password: testCHPassword, Database: testCHDatabase}
	}
	limits := func(tenant.ID) (ingest.Limits, bool) {
		return ingest.Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: 500 * time.Millisecond, InsertTimeout: 30 * time.Second, RetryBackoffMax: 30 * time.Second}, true
	}
	stop, _, err := ingest.StartIngestWorker(context.Background(), q, &testutil.MockCache{}, target, nil, limits, ingest.ConsumerSettings{})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = stop(ctx)
	})
	return directWorker{queue: q, deliver: <-q.handler}
}

// clickHouseBehind is the test ClickHouse behind a proxy that changes the query
// parameters of each request, and may answer it itself.
func clickHouseBehind(t *testing.T, params func(url.Values), answer func(*http.Response)) string {
	t.Helper()
	server, err := url.Parse(env(t).ch.httpURL())
	require.NoError(t, err)
	proxy := httptest.NewServer(&httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(server)
			q := r.Out.URL.Query()
			params(q)
			r.Out.URL.RawQuery = q.Encode()
		},
		ModifyResponse: func(resp *http.Response) error {
			if answer != nil {
				answer(resp)
			}
			return nil
		},
	})
	t.Cleanup(proxy.Close)
	return proxy.URL
}

func isInsert(r *http.Request) bool {
	return strings.HasPrefix(r.URL.Query().Get("query"), "INSERT")
}

// rowsOf is one message per row, a JSON array of an id and a value for n.
func rowsOf(t *testing.T, table string, rows ...string) []*testutil.MockMessage {
	t.Helper()
	msgs := make([]*testutil.MockMessage, len(rows))
	for i, row := range rows {
		data, err := json.Marshal(ingest.EventMessage{
			TableName:         table,
			ReceivedTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Format:            ingest.FormatJSONCompactEachRow,
			Columns:           []string{"id", "n"},
			Row:               json.RawMessage(row),
		})
		require.NoError(t, err)
		msgs[i] = &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: table}, MsgData: data}
	}
	return msgs
}

// write delivers the rows to the worker and waits until each is settled.
func (w directWorker) write(t *testing.T, msgs []*testutil.MockMessage) {
	t.Helper()
	for _, m := range msgs {
		w.deliver(m.Message())
	}
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc(msgs, func(m *testutil.MockMessage) bool { return !m.DoubleAcked.Load() && !m.Naked.Load() })
	}, 30*time.Second, 20*time.Millisecond, "every row is acked or handed back")
}

func handedBack(msgs []*testutil.MockMessage) int {
	n := 0
	for _, m := range msgs {
		if m.Naked.Load() && !m.DoubleAcked.Load() {
			n++
		}
	}
	return n
}

// parkedRows is the rows the worker parked, in id order.
func (w directWorker) parkedRows(t *testing.T) []string {
	t.Helper()
	rows := []string{}
	for _, p := range w.queue.Published() {
		var envelope ingest.EventMessage
		require.NoError(t, json.Unmarshal(p.Data, &envelope))
		rows = append(rows, string(envelope.Row))
	}
	slices.Sort(rows)
	return rows
}

// storedIDs is the id of each row in table, in order.
func storedIDs(t *testing.T, table string) []int {
	t.Helper()
	rows, err := env(t).chConn.Query(context.Background(), "SELECT id FROM "+table+" ORDER BY id")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	ids := []int{}
	for rows.Next() {
		var id uint32
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, int(id))
	}
	require.NoError(t, rows.Err())
	return ids
}

// TestIngest_ProfileLosesNoRow: no value a profile gives a setting has a row
// acked that is neither stored nor parked. Each case runs twice: as WaveHouse
// sends the INSERT, and with the settings that prevent it taken out on the way to
// ClickHouse, which shows that the profile does lose rows without them.
func TestIngest_ProfileLosesNoRow(t *testing.T) {
	t.Parallel()
	const columns, unreadable = "id UInt32, n Date", `[2,"no date"]`
	threeRows := [][]string{{"[1,1]", unreadable, "[3,1]"}}
	type outcome struct {
		stored     []int
		parked     []string
		handedBack int
	}
	isolated := outcome{stored: []int{1, 3}, parked: []string{unreadable}}
	tests := []struct {
		name, profile, options string
		batches                [][]string
		want                   outcome
		// taken out: the settings, and what is left of the rows then
		setting string
		without outcome
	}{
		{
			name:    "an insert nobody waits for",
			profile: "async_insert = 1, wait_for_async_insert = 0", batches: threeRows, want: isolated,
			setting: "async_insert wait_for_async_insert", without: outcome{stored: []int{}, parked: []string{}},
		},
		{
			name:    "an insert nobody waits for on a table of async inserts",
			profile: "async_insert = 0, wait_for_async_insert = 0", options: " SETTINGS async_insert = 1",
			batches: threeRows, want: isolated,
			setting: "wait_for_async_insert", without: outcome{stored: []int{}, parked: []string{}},
		},
		{
			name:    "a number of errors allowed",
			profile: "input_format_allow_errors_num = 10", batches: threeRows, want: isolated,
			setting: "input_format_allow_errors_num", without: outcome{stored: []int{1, 3}, parked: []string{}},
		},
		{
			name:    "a share of errors allowed",
			profile: "input_format_allow_errors_ratio = 1", batches: threeRows, want: isolated,
			setting: "input_format_allow_errors_ratio", without: outcome{stored: []int{1, 3}, parked: []string{}},
		},
		{
			name:    "cut short at the time limit",
			profile: "max_execution_time = 0.000001, timeout_overflow_mode = 'break'", batches: threeRows,
			want:    outcome{stored: []int{}, parked: []string{}, handedBack: 3},
			setting: "timeout_overflow_mode", without: outcome{stored: []int{}, parked: []string{}},
		},
		{
			name:    "one deduplication token for every insert",
			profile: "insert_deduplication_token = 'same'", options: " SETTINGS non_replicated_deduplication_window = 100",
			batches: [][]string{{"[1,1]", "[2,1]"}, {"[3,1]", "[4,1]"}},
			want:    outcome{stored: []int{1, 2, 3, 4}, parked: []string{}},
			setting: "insert_deduplication_token", without: outcome{stored: []int{1, 2}, parked: []string{}},
		},
	}
	for _, tt := range tests {
		for _, sent := range []bool{true, false} {
			name, want := tt.name, tt.want
			if !sent {
				name, want = name+" without "+tt.setting, tt.without
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				address := clickHouseBehind(t, func(q url.Values) {
					if !sent {
						for name := range strings.FieldsSeq(tt.setting) {
							q.Del(name)
						}
					}
				}, nil)
				w := startWorkerAs(t, address, createUser(t, tt.profile))
				table := createTable(t, columns, "ORDER BY id"+tt.options)
				got := outcome{}
				for _, batch := range tt.batches {
					msgs := rowsOf(t, table, batch...)
					w.write(t, msgs)
					got.handedBack += handedBack(msgs)
				}
				got.stored, got.parked = storedIDs(t, table), w.parkedRows(t)
				assert.Equal(t, want, got)
			})
		}
	}
}

// TestIngest_AsyncInsertsAreNotMerged: two workers write one table at once, one
// of them a row that violates a CHECK. ClickHouse merges async inserts that
// arrive together and fails them together, so with the profile's value the good
// batch would be lost where nobody waits for it, and else retried row by row.
func TestIngest_AsyncInsertsAreNotMerged(t *testing.T) {
	t.Parallel()
	for _, wait := range []string{"0", "1"} {
		t.Run("wait "+wait, func(t *testing.T) {
			t.Parallel()
			user := createUser(t, "async_insert = 1, wait_for_async_insert = "+wait+", async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_max_ms = 1000")
			table := createTable(t, "id UInt32, n Int32, CONSTRAINT c CHECK n > 0", "ORDER BY id")
			var inserts atomic.Int32
			counted := clickHouseBehind(t, func(url.Values) {}, func(resp *http.Response) {
				if isInsert(resp.Request) {
					inserts.Add(1)
				}
			})
			good, mixed := startWorkerAs(t, counted, user), startWorkerAs(t, env(t).ch.httpURL(), user)
			goodMsgs, mixedMsgs := rowsOf(t, table, "[1,1]", "[2,1]", "[3,1]"), rowsOf(t, table, "[4,1]", "[5,0]", "[6,1]")
			var wg sync.WaitGroup
			wg.Go(func() { good.write(t, goodMsgs) })
			wg.Go(func() { mixed.write(t, mixedMsgs) })
			wg.Wait()

			assert.Zero(t, handedBack(goodMsgs)+handedBack(mixedMsgs))
			assert.Empty(t, good.parkedRows(t))
			assert.Equal(t, []string{"[5,0]"}, mixed.parkedRows(t))
			assert.Equal(t, []int{1, 2, 3, 4, 6}, storedIDs(t, table))
			assert.Equal(t, int32(1), inserts.Load(), "the good batch is one INSERT")
		})
	}
}

// TestIngest_FailureAfterTheHeaders: a ClickHouse that reports progress in the
// HTTP headers answers an INSERT that fails later with a 200. No row of it is
// acked as stored, with WaveHouse's setting in force and without it.
func TestIngest_FailureAfterTheHeaders(t *testing.T) {
	t.Parallel()
	for _, sent := range []bool{true, false} {
		t.Run(fmt.Sprintf("setting sent %t", sent), func(t *testing.T) {
			t.Parallel()
			var early atomic.Int32 // failures behind a 200
			address := clickHouseBehind(t, func(q url.Values) {
				if !sent {
					q.Del("send_progress_in_http_headers")
				}
			}, func(resp *http.Response) {
				if resp.StatusCode == http.StatusOK && resp.Header.Get("X-ClickHouse-Exception-Code") != "" {
					early.Add(1)
				}
			})
			w := startWorkerAs(t, address, createUser(t, "async_insert = 0, send_progress_in_http_headers = 1, http_headers_progress_interval_ms = 0"))
			table := createTable(t, "id UInt32, n UInt8, CONSTRAINT c CHECK n = 1", "ORDER BY id")
			msgs := rowsOf(t, table, "[1,1]", "[2,0]", "[3,1]")
			w.write(t, msgs)

			assert.Zero(t, handedBack(msgs))
			assert.Equal(t, []string{"[2,0]"}, w.parkedRows(t))
			assert.Equal(t, []int{1, 3}, storedIDs(t, table))
			assert.Equal(t, sent, early.Load() == 0, "%d failures came behind a 200", early.Load())
		})
	}
}

// TestIngest_ProfileRunsQueriesInBackground: the setting keeps the INSERT in the
// foreground, and without it every row is acked and none is stored, since the
// batch fails unseen on its bad row.
func TestIngest_ProfileRunsQueriesInBackground(t *testing.T) {
	t.Parallel()
	requireSetting(t, "run_query_in_background")
	for _, sent := range []bool{true, false} {
		t.Run(fmt.Sprintf("setting sent %t", sent), func(t *testing.T) {
			t.Parallel()
			address := clickHouseBehind(t, func(q url.Values) {
				if !sent {
					q.Del("run_query_in_background")
				}
			}, nil)
			w := startWorkerAs(t, address, createUser(t, "run_query_in_background = 1"))
			table := createTable(t, "id UInt32, n UInt8, CONSTRAINT c CHECK n = 1", "ORDER BY id")
			msgs := rowsOf(t, table, "[1,1]", "[2,0]", "[3,1]")
			w.write(t, msgs)

			assert.Zero(t, handedBack(msgs))
			if sent {
				assert.Equal(t, []string{"[2,0]"}, w.parkedRows(t))
				assert.Equal(t, []int{1, 3}, storedIDs(t, table))
			} else {
				assert.Empty(t, w.parkedRows(t))
				assert.Empty(t, storedIDs(t, table))
			}
		})
	}
}

// TestIngest_ServersOfTwoVersions: an address in front of this server and an
// older one, which refuses the setting, taking turns. Every row is acked and
// stored, also by an INSERT that this server gets without the setting and runs
// in the background.
func TestIngest_ServersOfTwoVersions(t *testing.T) {
	t.Parallel()
	requireSetting(t, "run_query_in_background")
	for _, background := range []string{"0", "1"} {
		t.Run("background "+background, func(t *testing.T) {
			t.Parallel()
			proxied, err := url.Parse(clickHouseBehind(t, func(url.Values) {}, nil))
			require.NoError(t, err)
			forward := httputil.NewSingleHostReverseProxy(proxied)
			var requests, unset atomic.Int32
			address := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				set := r.URL.Query().Has("run_query_in_background")
				if requests.Add(1)%2 == 1 || !set {
					if !set {
						unset.Add(1)
					}
					forward.ServeHTTP(rw, r)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				rw.Header().Set("X-ClickHouse-Exception-Code", "115")
				rw.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(rw, "Code: 115. DB::Exception: Setting run_query_in_background is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings. (UNKNOWN_SETTING)")
			}))
			t.Cleanup(address.Close)
			w := startWorkerAs(t, address.URL, createUser(t, "run_query_in_background = "+background))
			table := createTable(t, "id UInt32, n UInt8", "ORDER BY id")
			var want []int
			for id := 1; id <= 8; id += 2 {
				msgs := rowsOf(t, table, fmt.Sprintf("[%d,1]", id), fmt.Sprintf("[%d,1]", id+1))
				w.write(t, msgs)
				assert.Zero(t, handedBack(msgs))
				want = append(want, id, id+1)
			}
			require.Positive(t, unset.Load(), "this server got INSERTs without the setting")
			require.Eventually(t, func() bool { return len(storedIDs(t, table)) >= len(want) }, 30*time.Second, 100*time.Millisecond)
			assert.Equal(t, want, storedIDs(t, table))
		})
	}
}

// TestIngest_ProxyWithoutClickHousesHeaders: behind a proxy that removes them
// from every answer no row is sent to a ClickHouse that knows
// run_query_in_background. An older one says who it is in the text of its
// refusal of the setting, so its rows are stored and acked, as they are behind a
// proxy that removes the headers from an INSERT's answer alone.
func TestIngest_ProxyWithoutClickHousesHeaders(t *testing.T) { //nolint:paralleltest // captures the default logger
	for _, always := range []bool{true, false} { //nolint:paralleltest // as above
		t.Run(fmt.Sprintf("every answer %t", always), func(t *testing.T) {
			held := always && knowsSetting(t, "run_query_in_background")
			logs := logtest.Capture(t, slog.LevelWarn)
			var inserts atomic.Int32
			address := clickHouseBehind(t, func(url.Values) {}, func(resp *http.Response) {
				insert := isInsert(resp.Request)
				if insert {
					inserts.Add(1)
				}
				for name := range resp.Header {
					if (always || insert) && strings.HasPrefix(name, "X-Clickhouse-") {
						resp.Header.Del(name)
					}
				}
			})
			w := startWorkerAs(t, address, createUser(t, "async_insert = 0"))
			table := createTable(t, "id UInt32, n UInt8", "ORDER BY id")
			msgs := rowsOf(t, table, "[1,1]", "[2,1]")
			w.write(t, msgs)

			assert.Empty(t, w.parkedRows(t))
			if held {
				assert.Equal(t, 2, handedBack(msgs))
				assert.Zero(t, inserts.Load())
				assert.Empty(t, storedIDs(t, table))
				assert.Contains(t, logs.String(), "X-ClickHouse-* response headers")
				return
			}
			assert.Zero(t, handedBack(msgs))
			assert.Equal(t, int32(1), inserts.Load())
			assert.Equal(t, []int{1, 2}, storedIDs(t, table))
		})
	}
}

// TestIngest_ForbiddenSettingKeepsTheRows: a profile that gives a setting
// another value and forbids changing it has the INSERT refused, never run with
// that value. The operator can lift that, so the rows go back to the queue, none
// is parked, and the log has ClickHouse's message, which names the setting.
func TestIngest_ForbiddenSettingKeepsTheRows(t *testing.T) { //nolint:paralleltest // captures the default logger
	tests := []struct{ name, setting, profile string }{
		{"async_insert", "async_insert", "async_insert = 1 CONST"},
		{"wait_for_async_insert", "wait_for_async_insert", "wait_for_async_insert = 0 CONST"},
		{"errors_num", "input_format_allow_errors_num", "input_format_allow_errors_num = 10 CONST"},
		{"errors_num at least 5", "input_format_allow_errors_num", "input_format_allow_errors_num = 10 MIN 5"},
		{"errors_ratio", "input_format_allow_errors_ratio", "input_format_allow_errors_ratio = 1 CONST"},
		{"overflow_mode", "timeout_overflow_mode", "timeout_overflow_mode = 'break' CONST"},
		{"progress", "send_progress_in_http_headers", "send_progress_in_http_headers = 1 CONST"},
		{"token", "insert_deduplication_token", "insert_deduplication_token = 'same' CONST"},
		{"block rows", "min_insert_block_size_rows", "min_insert_block_size_rows = 1 CONST"},
		{"block bytes", "min_insert_block_size_bytes", "min_insert_block_size_bytes = 1 CONST"},
		{"background", "run_query_in_background", "run_query_in_background = 1 CONST"},
		{"readonly 1", "readonly", "readonly = 1"},
		{"readonly 2", "readonly", "readonly = 2"},
	}
	for _, tt := range tests { //nolint:paralleltest // as above
		t.Run(tt.name, func(t *testing.T) {
			requireSetting(t, tt.setting)
			logs := logtest.Capture(t, slog.LevelWarn)
			w := startWorkerAs(t, env(t).ch.httpURL(), createUser(t, tt.profile))
			table := createTable(t, "id UInt32, n Date", "ORDER BY id")
			msgs := rowsOf(t, table, "[1,1]", `[2,"no date"]`, "[3,1]")
			w.write(t, msgs)

			assert.Equal(t, 3, handedBack(msgs))
			for _, m := range msgs {
				assert.Positive(t, m.NakDelay.Load(), "a row comes back after a backoff")
			}
			assert.Empty(t, w.parkedRows(t))
			assert.Empty(t, storedIDs(t, table))
			assert.Contains(t, logs.String(), "no row goes to the DLQ")
			assert.Contains(t, logs.String(), tt.setting)
		})
	}
}

// TestIngest_SettingsForbiddenAtTheirOwnValue: a profile that fixes the settings
// at the values WaveHouse sends does not stand in its way.
func TestIngest_SettingsForbiddenAtTheirOwnValue(t *testing.T) {
	t.Parallel()
	w := startWorkerAs(t, env(t).ch.httpURL(), createUser(t, "async_insert = 0 CONST, wait_for_async_insert = 1 CONST, input_format_allow_errors_num = 0 CONST, input_format_allow_errors_ratio = 0 CONST, "+
		"timeout_overflow_mode = 'throw' CONST, send_progress_in_http_headers = 0 CONST, insert_deduplication_token = '' CONST, "+
		"min_insert_block_size_rows = 1048449 CONST, min_insert_block_size_bytes = 268402944 CONST"))
	table := createTable(t, "id UInt32, n Date", "ORDER BY id")
	msgs := rowsOf(t, table, "[1,1]", "[2,1]")
	w.write(t, msgs)
	assert.Zero(t, handedBack(msgs))
	assert.Empty(t, w.parkedRows(t))
	assert.Equal(t, []int{1, 2}, storedIDs(t, table))
}

// TestIngest_OneBatchIsOneBlock: one batch is stored as one block, also where
// the profile asks for blocks of one row.
func TestIngest_OneBatchIsOneBlock(t *testing.T) {
	t.Parallel()
	w := startWorkerAs(t, env(t).ch.httpURL(), createUser(t, "async_insert = 0, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1"))
	table := createTable(t, "id UInt32, n UInt8, CONSTRAINT is_one CHECK n = 1", "ORDER BY id")
	rows, want := make([]string, 20), []int{}
	for i := range rows {
		rows[i] = fmt.Sprintf("[%d,1]", i+1)
		want = append(want, i+1)
	}
	rows[14], want = "[15,2]", slices.Delete(want, 14, 15)
	msgs := rowsOf(t, table, rows...)
	w.write(t, msgs)

	assert.Zero(t, handedBack(msgs))
	assert.Equal(t, []string{"[15,2]"}, w.parkedRows(t))
	assert.Equal(t, want, storedIDs(t, table))
}

// TestIngest_TooManyPartitionsIsSplit: a batch ClickHouse refuses because it
// spans too many partitions (code 252) is stored row by row.
func TestIngest_TooManyPartitionsIsSplit(t *testing.T) {
	t.Parallel()
	var codes sync.Map
	address := clickHouseBehind(t, func(url.Values) {}, func(resp *http.Response) {
		if code, err := strconv.Atoi(resp.Header.Get("X-ClickHouse-Exception-Code")); err == nil {
			codes.Store(code, true)
		}
	})
	w := startWorkerAs(t, address, createUser(t, "max_partitions_per_insert_block = 2"))
	table := createTable(t, "id UInt32, n UInt8", "PARTITION BY id ORDER BY id")
	msgs := rowsOf(t, table, "[1,1]", "[2,1]", "[3,1]", "[4,1]")
	w.write(t, msgs)

	_, refused := codes.Load(252)
	assert.True(t, refused, "ClickHouse refused the batch")
	assert.Zero(t, handedBack(msgs))
	assert.Empty(t, w.parkedRows(t))
	assert.Equal(t, []int{1, 2, 3, 4}, storedIDs(t, table))
}

// TestIngest_ViewsAreWrittenBeforeTheAck: a table with a materialized view is
// acked once the view's rows are stored too, however slow the view is, and a row
// that the view refuses is parked, never acked as stored.
func TestIngest_ViewsAreWrittenBeforeTheAck(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, view string
		inView     []int
		parked     []string
	}{
		{"slow", "SELECT id, sleepEachRow(0.7) AS n FROM %s", []int{1, 2, 3}, []string{}},
		{"fails on a row", "SELECT id, throwIf(id = 2) AS n FROM %s", []int{1, 3}, []string{"[2,1]"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			table, target := createTable(t, "id UInt32, n UInt8", "ORDER BY id"), createTable(t, "id UInt32, n UInt8", "ORDER BY id")
			view := table + "_view"
			require.NoError(t, env(t).chConn.Exec(context.Background(), "CREATE MATERIALIZED VIEW "+view+" TO "+target+" AS "+fmt.Sprintf(tt.view, table)))
			t.Cleanup(func() { _ = env(t).chConn.Exec(context.Background(), "DROP VIEW IF EXISTS "+view) })
			w := startWorkerAs(t, env(t).ch.httpURL(), createUser(t, "send_progress_in_http_headers = 1, http_headers_progress_interval_ms = 0"))
			msgs := rowsOf(t, table, "[1,1]", "[2,1]", "[3,1]")
			w.write(t, msgs)

			assert.Equal(t, tt.inView, storedIDs(t, target))
			assert.Zero(t, handedBack(msgs))
			assert.Equal(t, tt.parked, w.parkedRows(t))
		})
	}
}
