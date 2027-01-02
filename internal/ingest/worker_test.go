package ingest

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/Wave-RF/WaveHouse/internal/cache"
	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Shared mocks come from internal/testutil: MockMessage, MockPublisher,
// MockRoundTripper, MockCache.

// newTestWorker builds an IngestWorker wired to in-process mocks. wait() blocks
// until all background ack goroutines kicked off by handleSuccess finish.
func newTestWorker(rt http.RoundTripper) (*IngestWorker, *testutil.MockPublisher, *testutil.MockCache, func()) {
	pub := &testutil.MockPublisher{}
	cache := &testutil.MockCache{}
	w := &IngestWorker{
		queue:   pub,
		failed:  make(chan error, 1),
		clients: chconn.NewHTTPClients(func(*tls.Config) *http.Client { return &http.Client{Transport: rt} }),
		cache:   cache,
		target: func(tenant.ID) chconn.Target {
			return chconn.Target{URL: "http://test-clickhouse:8123", Username: "test_user", Password: "test_pass", Database: "test_db"}
		},
		// No batching: every row flushes at once; a test that batches sets its
		// own. The backoff cap is the seed's.
		limits:   limitsOf(Limits{RetryBackoffMax: testCap}),
		consumer: ConsumerSettings{}.withDefaults(),
	}
	return w, pub, cache, func() { w.ackWg.Wait() }
}

// flush is flushTable under the worker's own limits for the batch's tenant,
// read as the batcher reads them at a batch's first row, as a batch at its
// byte target.
func flush(ctx context.Context, w *IngestWorker, table string, msgs []parsedMsg) {
	var id tenant.ID
	if len(msgs) > 0 {
		id = msgs[0].tenant
	}
	lim, ok := w.limits(id)
	w.flushTable(ctx, table, msgs, lim, ok, w.clock(), triggerSize, false)
}

// limitsOf is a limits getter that answers lim for every tenant.
func limitsOf(lim Limits) func(tenant.ID) (Limits, bool) {
	return func(tenant.ID) (Limits, bool) { return lim, true }
}

// rowBytes is the size of the row makeEnvelope encodes for data: what a
// batch's byte trigger counts, so a test can size the trigger in rows.
func rowBytes(t *testing.T, data map[string]any) int {
	t.Helper()
	return len(compactRow(t, slices.Sorted(maps.Keys(data)), data))
}

// makeEnvelope returns the JSON wire format the worker reads off NATS. Column
// order is the sorted key order, which is deterministic; production uses the
// table's declaration order.
func makeEnvelope(t *testing.T, tableName, scope string, data map[string]any) []byte {
	t.Helper()
	return makeEnvelopeCols(t, tableName, scope, slices.Sorted(maps.Keys(data)), data)
}

// makeEnvelopeCols is makeEnvelope with an explicit column list, for the tests
// that publish two different schemas for one table.
func makeEnvelopeCols(t *testing.T, tableName, scope string, cols []string, data map[string]any) []byte {
	t.Helper()
	out, err := json.Marshal(EventMessage{
		TableName:         tableName,
		Scope:             scope,
		ReceivedTimestamp: "2026-01-01T00:00:00Z",
		Format:            FormatJSONCompactEachRow,
		Columns:           cols,
		Row:               compactRow(t, cols, data),
	})
	require.NoError(t, err)
	return out
}

// compactRow renders data as one JSONCompactEachRow row in cols order, a
// column the record omits encoding as null. Production rows are ClickHouse's
// own export (internal/typelayer) and the worker only forwards bytes, so a
// hand-built row is the right fixture here.
func compactRow(t *testing.T, cols []string, data map[string]any) json.RawMessage {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, c := range cols {
		if i > 0 {
			buf.WriteByte(',')
		}
		v, ok := data[c]
		if !ok {
			buf.WriteString("null")
			continue
		}
		b, err := json.Marshal(v)
		require.NoError(t, err)
		buf.Write(b)
	}
	buf.WriteByte(']')
	return json.RawMessage(buf.Bytes())
}

// newIngestMsg builds a MockMessage shaped exactly the way the
// /v1/ingest producer (internal/api/ingest.go) publishes events:
//
//	topic    = mq.Topic{Tenant: tenant.Default, Table: table, Scope: scope}                  // raw, not encoded
//	envelope = { table_name: table, scope: scope, ... }              // raw, not encoded
//
// Tests should use this helper instead of hand-rolling MsgTopic/MsgData pairs
// so the topic and envelope can't silently drift from the producer's contract.
func newIngestMsg(t *testing.T, table, scope string, data map[string]any) *testutil.MockMessage {
	t.Helper()
	return &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: table, Scope: scope},
		MsgData:  makeEnvelope(t, table, scope, data),
	}
}

// ---------------------------------------------------------------------------
// StartIngestWorker — constructor argument validation
// ---------------------------------------------------------------------------

func TestStartIngestWorker_Validation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		setup      func(t *testing.T) (Queue, cache.Cache)
		limits     func(tenant.ID) (Limits, bool)
		wantErrSub string
	}{
		{
			name:       "nil queue",
			setup:      func(*testing.T) (Queue, cache.Cache) { return nil, &testutil.MockCache{} },
			limits:     limitsOf(Limits{}),
			wantErrSub: "message queue is nil",
		},
		{
			name: "nil cache",
			setup: func(t *testing.T) (Queue, cache.Cache) {
				emb := testutil.NewEmbeddedMQ(t, 1024*1024)
				return emb, nil
			},
			limits:     limitsOf(Limits{}),
			wantErrSub: "cache is nil",
		},
		{
			name: "nil limits",
			setup: func(t *testing.T) (Queue, cache.Cache) {
				return testutil.NewEmbeddedMQ(t, 1024*1024), &testutil.MockCache{}
			},
			limits:     nil,
			wantErrSub: "batch limits are nil",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q, c := tt.setup(t)
			_, _, err := StartIngestWorker(context.Background(), q, c,
				func(tenant.ID) chconn.Target { return chconn.Target{URL: "http://localhost:8123"} }, nil, tt.limits, ConsumerSettings{})
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErrSub)
		})
	}
}

// recordingQueue is a Queue that records what the worker asks of its durable
// consumer: the ConsumerConfig it is created with, and the prefetch its
// delivery is started with.
type recordingQueue struct {
	Queue
	cfg      mq.ConsumerConfig
	prefetch chan int
}

func (q *recordingQueue) CreateConsumer(ctx context.Context, cfg mq.ConsumerConfig) (mq.Consumer, error) {
	q.cfg = cfg
	cons, err := q.Queue.CreateConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &recordingConsumer{Consumer: cons, prefetch: q.prefetch}, nil
}

type recordingConsumer struct {
	mq.Consumer
	prefetch chan int
}

func (c *recordingConsumer) Consume(handler func(*mq.Message), prefetch int) (func(), <-chan error, error) {
	c.prefetch <- prefetch
	return c.Consumer.Consume(handler, prefetch)
}

// The worker asks the queue's durable consumer for the ConsumerSettings it is
// started with — the ack wait the adoption-time rule is checked against, the
// unacked cap and the prefetch — and for mq's defaults where it is started
// with none, so the consumer the rows go through is the one boot config
// describes.
func TestStartIngestWorker_ConsumerSettingsReachTheConsumer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		in   ConsumerSettings
		want ConsumerSettings
	}{
		{
			name: "configured",
			in:   ConsumerSettings{AckWait: 90 * time.Second, MaxAckPending: 2000, Prefetch: 50},
			want: ConsumerSettings{AckWait: 90 * time.Second, MaxAckPending: 2000, Prefetch: 50},
		},
		{
			name: "zero takes mq's defaults",
			in:   ConsumerSettings{},
			want: ConsumerSettings{AckWait: mq.DefaultAckWait, MaxAckPending: mq.DefaultMaxAckPending, Prefetch: mq.DefaultPrefetch},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q := &recordingQueue{Queue: testutil.NewEmbeddedMQ(t, 1024*1024), prefetch: make(chan int, 1)}
			stopFn, _, err := StartIngestWorker(context.Background(), q, &testutil.MockCache{},
				func(tenant.ID) chconn.Target { return chconn.Target{URL: "http://localhost:8123"} }, nil, limitsOf(Limits{}), tt.in)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, stopFn(context.Background())) })

			assert.Equal(t, BufferConsumerName, q.cfg.Durable)
			assert.Equal(t, tt.want.AckWait, q.cfg.AckWait)
			assert.Equal(t, tt.want.MaxAckPending, q.cfg.MaxAckPending)
			select {
			case got := <-q.prefetch:
				assert.Equal(t, tt.want.Prefetch, got)
			case <-time.After(10 * time.Second):
				t.Fatal("delivery was not started")
			}
		})
	}
}

// TestStartIngestWorker_EndToEnd exercises the full happy path:
// embedded NATS + httptest-backed ClickHouse stub. We publish an envelope on
// the ingest subject, then verify (a) the worker POSTs the inner payload to
// ClickHouse, (b) the message is ACKed (consumer's AckFloor moves), and
// (c) the cache is invalidated for the table + scope.
//
// This also covers runLoop + StartIngestWorker's setup logic.
func TestStartIngestWorker_EndToEnd(t *testing.T) {
	t.Parallel()

	// ── Embedded MQ ──
	emb := testutil.NewEmbeddedMQ(t, 4*1024*1024)

	// ── ClickHouse stub: capture each request body, return 200 ──
	var (
		gotMu  sync.Mutex
		bodies []string
		params []string
	)
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotMu.Lock()
		bodies = append(bodies, string(body))
		params = append(params, r.URL.Query().Get("param_target_table"))
		gotMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(chSrv.Close)

	u, err := url.Parse(chSrv.URL)
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)

	cache := &testutil.MockCache{}

	ctx, cancel := context.WithCancel(context.Background())

	cons, err := emb.CreateConsumer(ctx, mq.ConsumerConfig{
		Durable:       BufferConsumerName,
		MaxAckPending: 1000,
	})
	require.NoError(t, err)

	// Construct the worker directly so the flush timer can use a short batch
	// wait — the single-event batch then flushes on the timer in ~200ms
	// instead of the seed's 5s. StartIngestWorker's own setup is covered by
	// TestStartIngestWorker_Validation + _StopFunc.
	worker := &IngestWorker{
		queue:   emb,
		clients: chconn.NewHTTPClients(ingestHTTPClient),
		cache:   cache,
		target: func(tenant.ID) chconn.Target {
			return chconn.Target{URL: fmt.Sprintf("http://%s:%s", host, port), Username: "u", Password: "p", Database: "db"}
		},
		limits:   limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: 200 * time.Millisecond}),
		consumer: ConsumerSettings{}.withDefaults(),
	}
	worker.wg.Add(1)
	go func() { worker.dispatchLoop(ctx, cons); worker.wg.Done() }()
	t.Cleanup(func() {
		cancel()
		worker.wg.Wait()
	})

	// ── Publish an envelope on ingest.events ──
	envelope := makeEnvelope(t, "events", "org_42", map[string]any{"id": 1, "v": "x"})
	err = emb.Publish(ctx, mq.Topic{Tenant: tenant.Default, Table: "events", Scope: "org_42"}, envelope)
	require.NoError(t, err)

	// ── Wait for the worker to insert + ack ──
	require.Eventually(t, func() bool {
		gotMu.Lock()
		defer gotMu.Unlock()
		return len(bodies) >= 1
	}, 6*time.Second, 25*time.Millisecond, "ClickHouse stub never received the insert")

	gotMu.Lock()
	require.Len(t, bodies, 1)
	assert.Equal(t, "[1,\"x\"]\n", bodies[0])
	assert.Equal(t, "events", params[0])
	gotMu.Unlock()

	// Cache invalidation should run with the table+scope namespace.
	require.Eventually(t, func() bool {
		for _, ns := range cache.GetNamespaces() {
			if ns.Table == "events" && ns.Scope == "org_42" {
				return true
			}
		}
		return false
	}, 4*time.Second, 25*time.Millisecond, "cache must be invalidated for the table+scope namespace")

	// Shutdown (cancel + drain) is handled by t.Cleanup above.
}

// TestStartIngestWorker_StopFunc_RespectsShutdownDeadline verifies that if
// the shutdown context expires before background ack goroutines drain, stopFn
// returns the context error instead of blocking indefinitely.
func TestStartIngestWorker_StopFunc_RespectsShutdownDeadline(t *testing.T) {
	t.Parallel()

	emb := testutil.NewEmbeddedMQ(t, 1024*1024)

	// ClickHouse stub that blocks until we say go — keeps the worker's
	// flush goroutine alive past the stop call.
	release := make(chan struct{})
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(chSrv.Close)
	u, _ := url.Parse(chSrv.URL)
	host, port, _ := net.SplitHostPort(u.Host)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	stopFn, _, err := StartIngestWorker(ctx, emb, &testutil.MockCache{},
		func(tenant.ID) chconn.Target {
			return chconn.Target{URL: fmt.Sprintf("http://%s:%s", host, port), Username: "u", Password: "p", Database: "db"}
		}, nil, limitsOf(Limits{}), ConsumerSettings{})
	require.NoError(t, err)
	// The deadline below abandons the worker, not its insert: finish the insert
	// and join the worker before the broker closes under its ack.
	t.Cleanup(func() {
		close(release)
		assert.NoError(t, stopFn(context.Background()))
	})

	// Publish so there's an in-flight insert blocking on `release`.
	err = emb.Publish(ctx, mq.Topic{Tenant: tenant.Default, Table: "events"}, makeEnvelope(t, "events", "", map[string]any{"id": 1}))
	require.NoError(t, err)

	// Give the worker a moment to pick up the message and start the request.
	time.Sleep(150 * time.Millisecond)

	// Shut down with a tight deadline — the blocked HTTP request keeps the
	// background goroutine alive longer than this, so stopFn must return
	// context.DeadlineExceeded.
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	t.Cleanup(shutCancel)

	err = stopFn(shutCtx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestStartIngestWorker_StopFunc_CleanShutdown verifies the graceful path: with
// no in-flight work, stopFn drains the dispatch loop and returns nil well within
// the deadline — the success arm of waitOrDeadline. Complements the
// deadline-exceeded test above.
func TestStartIngestWorker_StopFunc_CleanShutdown(t *testing.T) {
	t.Parallel()

	emb := testutil.NewEmbeddedMQ(t, 1024*1024)

	// chURL is never dialed: with no messages there is no flush, so a dummy
	// host/port is fine.
	stopFn, _, err := StartIngestWorker(context.Background(), emb, &testutil.MockCache{},
		func(tenant.ID) chconn.Target { return chconn.Target{URL: "http://localhost:8123"} }, nil, limitsOf(Limits{}), ConsumerSettings{})
	require.NoError(t, err)

	// Nothing to flush, so shutdown drains immediately and returns nil before the
	// ample deadline.
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	require.NoError(t, stopFn(shutCtx))
}

// ---------------------------------------------------------------------------
// insertToClickHouse — HTTP request shape

// insertBatch is one bulk INSERT, as flushGroup's first attempt makes it.
func (w *IngestWorker) insertBatch(ctx context.Context, table string, cols []string, msgs []parsedMsg, timeout time.Duration) error {
	return w.insertToClickHouse(ctx, table, cols, msgs, timeout)
}

// ---------------------------------------------------------------------------

func TestInsertToClickHouse_BuildsCorrectRequest(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			assert.Equal(t, "POST", req.Method)
			assert.Equal(t, "test-clickhouse:8123", req.URL.Host)
			assert.Equal(t, "http", req.URL.Scheme)

			q := req.URL.Query()
			assert.Equal(t, "test_db", q.Get("database"))
			assert.Equal(t, "events", q.Get("param_target_table"))
			assert.Equal(t, "INSERT INTO {target_table:Identifier} (`id`) FORMAT JSONCompactEachRow", q.Get("query"))
			// The settings are exactly the ones the API judged the rows
			// under (async_insert=0 among them), and nothing else.
			want := map[string]string{
				"database":           "test_db",
				"param_target_table": "events",
				"query":              q.Get("query"),
			}
			for k, v := range typelayer.InsertSettings() {
				want[k] = v
			}
			got := map[string]string{}
			for k := range q {
				got[k] = q.Get(k)
			}
			assert.Equal(t, want, got)
			assert.Equal(t, "best_effort", q.Get("date_time_input_format"), "#372: older 'basic' defaults reject a zone suffix")

			assert.Equal(t, "application/json", req.Header.Get("Content-Type"))
			assert.Equal(t, "test_user", req.Header.Get("X-ClickHouse-User"))
			assert.Equal(t, "test_pass", req.Header.Get("X-ClickHouse-Key"))

			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			assert.Equal(t, "[1]\n", string(body))

			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
	}, 0)
	require.NoError(t, err)
	assert.Equal(t, int32(1), rt.Hits())
}

func TestInsertToClickHouse_MultipleMessages_JSONCompactEachRow(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			// JSONCompactEachRow: newline-separated, each row a positional array.
			assert.Equal(t, "[1]\n[2]\n[3]\n", string(body))
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
		{row: []byte(`[2]`)},
		{row: []byte(`[3]`)},
	}, 0)
	require.NoError(t, err)
}

func TestInsertToClickHouse_SafelyParameterizesTableName(t *testing.T) {
	t.Parallel()
	malicious := "users; DROP TABLE users;--"
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			q := req.URL.Query()
			// Static table reference — no interpolation of the table name.
			assert.Equal(t, "INSERT INTO {target_table:Identifier} (`id`) FORMAT JSONCompactEachRow", q.Get("query"))
			// Malicious table name lives in the out-of-band parameter,
			// where ClickHouse will quote it as an Identifier.
			assert.Equal(t, malicious, q.Get("param_target_table"))
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), malicious, []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
	}, 0)
	require.NoError(t, err)
}

func TestInsertToClickHouse_HTTPError_ReturnsBody(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Body:       io.NopCloser(bytes.NewBufferString("Code: 60. DB::Exception: Table db.missing_table does not exist. (UNKNOWN_TABLE) (version 26.8.34.13 (official build))\n")),
			}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), "missing_table", []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
	}, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HTTP 400")
	assert.Contains(t, err.Error(), "Table db.missing_table does not exist. (UNKNOWN_TABLE)")
}

func TestInsertToClickHouse_500Error(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Body:       io.NopCloser(bytes.NewBufferString("internal error")),
			}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
	}, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HTTP 500")
}

func TestInsertToClickHouse_NetworkError(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return nil, errors.New("connection refused")
		},
	}
	w, _, _, _ := newTestWorker(rt)

	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{
		{row: []byte(`[1]`)},
	}, 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection refused")
}

// ---------------------------------------------------------------------------
// handleSuccess — cache invalidation + DoubleAck
// ---------------------------------------------------------------------------

func TestHandleSuccess(t *testing.T) {
	t.Parallel()

	// handleSuccess invalidates one namespace per distinct scope in the batch: the
	// raw table paired with the raw scope (envelope.scope). Invalidate turns
	// an empty scope into a whole-table bump and a non-empty scope into a per-scope
	// bump, so the worker only needs to emit the table+scope pairs it saw.

	tests := []struct {
		name            string
		table           string
		scopes          []string // raw per-message scopes (envelope.scope)
		cacheErr        error    // applied via MockCache.InvErr before the call
		msgDoubleAckErr error    // applied to every MockMessage
		wantNamespaces  []cache.Namespace
	}{
		{
			name:           "invalidates each unique scope",
			table:          "events",
			scopes:         []string{"org_1", "org_2"},
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: "org_1"}, {Tenant: tenant.Default, Table: "events", Scope: "org_2"}},
		},
		{
			// 3 msgs, 2 distinct scopes → 2 namespaces.
			name:           "deduplicates repeated scopes",
			table:          "events",
			scopes:         []string{"org_1", "org_1", "org_2"},
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: "org_1"}, {Tenant: tenant.Default, Table: "events", Scope: "org_2"}},
		},
		{
			// Scopeless message → empty-scope namespace (a whole-table bump).
			name:           "scopeless message yields whole-table namespace",
			table:          "events",
			scopes:         []string{""},
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: ""}},
		},
		{
			// A scopeless message bumps the whole table, which subsumes every scope,
			// so the worker collapses the batch to just the whole-table namespace.
			name:           "scopeless message subsumes other scopes",
			table:          "events",
			scopes:         []string{"org_1", "", "org_2"},
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: ""}},
		},
		{
			// Table and scope reach the cache raw, as the reader
			// (internal/api/structured_query.go) passes them; the cache escapes.
			name:           "table and scope reach the cache raw",
			table:          "events.staging",
			scopes:         []string{"org.1"},
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events.staging", Scope: "org.1"}},
		},
		{
			// Cache failure must not prevent ack — failure is logged, non-fatal.
			name:           "cache error still acks",
			table:          "events",
			scopes:         []string{"org_1"},
			cacheErr:       errors.New("cache backend down"),
			wantNamespaces: []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: "org_1"}},
		},
		{
			// DoubleAck error is logged but DoubleAcked flag still flips.
			name:            "double ack error does not panic",
			table:           "events",
			scopes:          []string{"org_1"},
			msgDoubleAckErr: errors.New("server unavailable"),
			wantNamespaces:  []cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: "org_1"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, _, mc, wait := newTestWorker(&testutil.MockRoundTripper{})
			mc.InvErr = tt.cacheErr

			msgs := make([]*testutil.MockMessage, len(tt.scopes))
			parsed := make([]parsedMsg, len(tt.scopes))
			for i, scope := range tt.scopes {
				// handleSuccess reads the tenant and scope off parsedMsg, not the
				// MQ message itself.
				msgs[i] = &testutil.MockMessage{DoubleAckErr: tt.msgDoubleAckErr}
				parsed[i] = parsedMsg{msg: msgs[i].Message(), tenant: tenant.Default, scope: scope}
			}

			w.handleSuccess(context.Background(), tt.table, parsed)
			wait()

			assert.ElementsMatch(t, tt.wantNamespaces, mc.GetNamespaces())
			for i, m := range msgs {
				assert.True(t, m.DoubleAcked.Load(),
					"msg %d (scope=%q) must be DoubleAcked", i, tt.scopes[i])
			}
		})
	}
}

// invalidate bumps the namespaces of the tenant it is handed — the batch's,
// which handleSuccess reads off the message — so the parameter is what must
// reach the cache.
func TestInvalidate_BumpsTheGivenTenant(t *testing.T) {
	t.Parallel()
	w, _, mc, _ := newTestWorker(&testutil.MockRoundTripper{})

	msgs := []parsedMsg{{scope: "org_1"}, {scope: ""}}
	w.invalidate(context.Background(), "acme", "events", msgs)

	assert.Equal(t, []cache.Namespace{{Tenant: "acme", Table: "events"}}, mc.GetNamespaces())
}

// Through the real cache: a batch inserted for one tenant orphans that
// tenant's cached results for the table and leaves the other tenant's — same
// table, same scope, same query — in place.
func TestInvalidate_ReachesOneTenantsEntries(t *testing.T) {
	t.Parallel()
	l1, err := cache.NewLocal(1 << 20)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l1.Close() })
	w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w.cache = l1

	ctx := context.Background()
	acme := []cache.Namespace{{Tenant: "acme", Table: "events", Scope: "org_1"}}
	globex := []cache.Namespace{{Tenant: "globex", Table: "events", Scope: "org_1"}}
	get := func(id tenant.ID, deps []cache.Namespace) (cache.Entry, cache.Snapshot) {
		e, snap, err := l1.Lookup(ctx, id, "q", deps)
		require.NoError(t, err)
		return e, snap
	}
	_, snap := get("acme", acme)
	require.NoError(t, l1.Set(ctx, snap, []byte("acme rows"), time.Minute))
	_, snap = get("globex", globex)
	require.NoError(t, l1.Set(ctx, snap, []byte("globex rows"), time.Minute))
	l1.Wait()

	w.invalidate(ctx, "acme", "events", []parsedMsg{{scope: "org_1"}})

	e, _ := get("acme", acme)
	assert.Nil(t, e.Value, "acme's entry is orphaned by acme's insert")
	e, _ = get("globex", globex)
	assert.Equal(t, []byte("globex rows"), e.Value, "globex's entry survives acme's insert")
}

// From an envelope carrying the raw table and scope (makeEnvelope) to the
// real cache: an insert into a table whose name holds a dot or a space —
// scoped or not — orphans the whole-table result a structured query on that
// table filed, under the raw name the request carries (the namespace
// internal/api's TestStructuredQuery_RawTableNameMeetsTheInsertsBump reads
// through), and leaves another table's.
func TestFlushTable_BumpsWhatTheReadFiles(t *testing.T) {
	t.Parallel()
	ok := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
	}}
	for _, tc := range []struct{ table, scope string }{
		{"default.clicks", ""}, {"my table", ""}, {"default.clicks", "org.1"}, {"my table", "org 1"},
	} {
		t.Run(tc.table+"/"+tc.scope, func(t *testing.T) {
			t.Parallel()
			l1, err := cache.NewLocal(1 << 20)
			require.NoError(t, err)
			t.Cleanup(func() { _ = l1.Close() })
			w, _, _, wait := newTestWorker(ok)
			w.cache = l1

			ctx := context.Background()
			read := []cache.Namespace{{Tenant: tenant.Default, Table: tc.table}}
			other := []cache.Namespace{{Tenant: tenant.Default, Table: "clicks"}}
			for _, deps := range [][]cache.Namespace{read, other} {
				_, snap, err := l1.Lookup(ctx, tenant.Default, "q", deps)
				require.NoError(t, err)
				require.NoError(t, l1.Set(ctx, snap, []byte(deps[0].Table), time.Minute))
			}
			l1.Wait()

			msgs := parseAll(t, w, newIngestMsg(t, tc.table, tc.scope, map[string]any{"id": 1}))
			flush(ctx, w, msgs[0].tableName, msgs)
			wait()

			e, _, err := l1.Lookup(ctx, tenant.Default, "q", read)
			require.NoError(t, err)
			assert.Nil(t, e.Value, "the insert orphans the read's entry")
			e, _, err = l1.Lookup(ctx, tenant.Default, "q", other)
			require.NoError(t, err)
			assert.Equal(t, []byte("clicks"), e.Value, "another table's entry survives")
		})
	}
}

// ---------------------------------------------------------------------------
// sendToDLQ — DLQ publish + headers + ack-only-on-success
// ---------------------------------------------------------------------------

func TestSendToDLQ(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		table         string
		msgData       []byte
		msgTopic      mq.Topic
		errMsg        string
		pubErr        error // applied to MockPublisher.Err before the call
		wantPublished int   // expected number of DeadLetter calls recorded
		wantData      []byte
		wantAcked     bool
		extraCheck    func(t *testing.T, m testutil.PublishedMessage)
	}{
		{
			name:          "publishes with headers and acks original",
			table:         "events",
			msgData:       []byte(`{"bad":"row"}`),
			msgTopic:      mq.Topic{Tenant: tenant.Default, Table: "events"},
			errMsg:        "Code: 60. DB::Exception: ...",
			wantPublished: 1,
			wantData:      []byte(`{"bad":"row"}`),
			wantAcked:     true,
			extraCheck: func(t *testing.T, m testutil.PublishedMessage) {
				assert.Equal(t, "events", m.Headers.Get("X-DLQ-Table"))
				assert.Contains(t, m.Headers.Get("X-DLQ-Error"), "Code: 60")
				assert.NotEmpty(t, m.Headers.Get("X-DLQ-Timestamp"))
				_, err := time.Parse(time.RFC3339, m.Headers.Get("X-DLQ-Timestamp"))
				assert.NoError(t, err, "X-DLQ-Timestamp must be RFC3339")
			},
		},
		{
			// No ack on original — NATS must redeliver until DLQ recovers,
			// otherwise we'd lose the row.
			name:          "publish failure means no ack",
			table:         "events",
			msgData:       []byte(`{"bad":"row"}`),
			msgTopic:      mq.Topic{Tenant: tenant.Default, Table: "events"},
			errMsg:        "boom",
			pubErr:        errors.New("nats unavailable"),
			wantPublished: 0,
			wantAcked:     false,
		},
		{
			// Parked under the topic the message arrived on, scope included;
			// how that is named on the DLQ is the MQ's.
			name:          "parks under the message's own topic",
			table:         "events.staging",
			msgData:       []byte("payload"),
			msgTopic:      mq.Topic{Tenant: tenant.Default, Table: "events.staging", Scope: "org_42"},
			errMsg:        "err",
			wantPublished: 1,
			wantData:      []byte("payload"),
			wantAcked:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})
			pub.Err = tt.pubErr

			original := &testutil.MockMessage{
				MsgData:  tt.msgData,
				MsgTopic: tt.msgTopic,
			}
			pm := parsedMsg{msg: original.Message()}

			w.sendToDLQ(context.Background(), tt.table, pm, tt.errMsg)

			published := pub.Published()
			require.Len(t, published, tt.wantPublished)
			if tt.wantPublished > 0 {
				got := published[0]
				assert.True(t, got.DeadLetter, "parked on the DLQ, not republished to ingest")
				assert.Equal(t, tt.msgTopic, got.Topic)
				if tt.wantData != nil {
					assert.Equal(t, tt.wantData, got.Data)
				}
				if tt.extraCheck != nil {
					tt.extraCheck(t, got)
				}
			}
			assert.Equal(t, tt.wantAcked, original.DoubleAcked.Load(), "DoubleAcked flag")
		})
	}
}

// ---------------------------------------------------------------------------
// parseMsg + flushTable — parse/route, then per-table insert / ack / DLQ
// ---------------------------------------------------------------------------

// parseAll runs each mock message through the worker's real parseMsg path and
// returns the parsedMsgs, failing the test if any envelope is malformed.
func parseAll(t *testing.T, w *IngestWorker, msgs ...*testutil.MockMessage) []parsedMsg {
	t.Helper()
	out := make([]parsedMsg, 0, len(msgs))
	for _, m := range msgs {
		pm, ok := w.parseMsg(context.Background(), m.Message())
		w.ackWg.Wait() // poison disposal is backgrounded now
		require.True(t, ok, "parseMsg unexpectedly dropped a message")
		out = append(out, pm)
	}
	return out
}

func TestParseMsg(t *testing.T) {
	t.Parallel()

	t.Run("valid envelope populates routing fields", func(t *testing.T) {
		t.Parallel()
		w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
		m := newIngestMsg(t, "events", "org_42", map[string]any{"id": 1})

		pm, ok := w.parseMsg(context.Background(), m.Message())
		require.True(t, ok)
		w.ackWg.Wait() // poison disposal is backgrounded now
		assert.Equal(t, "events", pm.tableName, "raw table name drives per-table routing")
		assert.Equal(t, "org_42", pm.scope)
		assert.JSONEq(t, `[1]`, string(pm.row))
		assert.Equal(t, []string{"id"}, pm.columns)
		assert.False(t, m.DoubleAcked.Load(), "valid message must not be acked by parseMsg")
	})

	t.Run("malformed envelope is acked-and-dropped", func(t *testing.T) {
		t.Parallel()
		w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
		bad := &testutil.MockMessage{
			MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
			MsgData:  []byte("not valid json"),
		}

		_, ok := w.parseMsg(context.Background(), bad.Message())
		w.ackWg.Wait() // poison disposal is backgrounded now
		assert.False(t, ok, "malformed envelope must be dropped")
		assert.True(t, bad.DoubleAcked.Load(), "poison pill must be acked so NATS won't redeliver it")
	})
}

func TestFlushTable_EmptyBatch_NoOp(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{}
	w, _, _, _ := newTestWorker(rt)

	// Must not panic, must not call HTTP.
	flush(context.Background(), w, "events", nil)
	flush(context.Background(), w, "events", []parsedMsg{})
	assert.Equal(t, int32(0), rt.Hits())
}

func TestFlushTable_HappyPath(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, mc, wait := newTestWorker(rt)

	m1 := newIngestMsg(t, "events", "org_1", map[string]any{"id": 1})
	m2 := newIngestMsg(t, "events", "org_1", map[string]any{"id": 2})

	flush(context.Background(), w, "events", parseAll(t, w, m1, m2))
	wait()

	// One HTTP request — both rows in a single bulk insert.
	assert.Equal(t, int32(1), rt.Hits())

	// Both messages acked.
	assert.True(t, m1.DoubleAcked.Load())
	assert.True(t, m2.DoubleAcked.Load())

	// Cache invalidation: one namespace for the single shared scope.
	assert.ElementsMatch(t,
		[]cache.Namespace{{Tenant: tenant.Default, Table: "events", Scope: "org_1"}},
		mc.GetNamespaces(),
	)
}

// A written batch is recorded for replay, whole and in its order, before any
// of its rows is acked: the ack lets the queue drop the row, and from then on
// the history is the only place a replay finds it.
func TestFlushTable_RecordsTheBatchBeforeItsAcks(t *testing.T) {
	t.Parallel()
	w, pub, _, wait := newTestWorker(&testutil.MockRoundTripper{})
	msgs := []*testutil.MockMessage{
		newIngestMsg(t, "events", "", map[string]any{"id": 1}),
		newIngestMsg(t, "events", "", map[string]any{"id": 2}),
		newIngestMsg(t, "events", "", map[string]any{"id": 3}),
	}
	ackedAtRecord := -1
	pub.OnRecord = func([]*mq.Message) {
		ackedAtRecord = 0
		for _, m := range msgs {
			if m.DoubleAcked.Load() {
				ackedAtRecord++
			}
		}
	}

	flush(context.Background(), w, "events", parseAll(t, w, msgs...))
	wait()

	assert.Equal(t, []string{string(msgs[0].MsgData), string(msgs[1].MsgData), string(msgs[2].MsgData)}, pub.RecordedData())
	assert.Zero(t, ackedAtRecord, "no row was acked before the batch was recorded")
	for i, m := range msgs {
		assert.True(t, m.DoubleAcked.Load(), "row %d is acked once recorded", i)
	}
}

// The history is best effort: rows it could not take are acked all the same,
// since they are in ClickHouse and one left unacked would be written again.
// The failure is logged, with how many rows the batch held.
func TestFlushTable_AHistoryWriteThatFailsStillAcks(t *testing.T) { //nolint:paralleltest // captures the default logger
	logs := logtest.Capture(t, slog.LevelWarn)
	rt := &testutil.MockRoundTripper{}
	w, pub, mc, wait := newTestWorker(rt)
	pub.RecordErr = errors.New("history unavailable")
	m1 := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	m2 := newIngestMsg(t, "events", "", map[string]any{"id": 2})

	flush(context.Background(), w, "events", parseAll(t, w, m1, m2))
	wait()

	assert.Equal(t, int32(1), rt.Hits(), "the rows are written once")
	assert.True(t, m1.DoubleAcked.Load())
	assert.True(t, m2.DoubleAcked.Load())
	assert.False(t, m1.Naked.Load() || m2.Naked.Load(), "a written row is never handed back")
	assert.NotEmpty(t, mc.GetNamespaces(), "the write still invalidates the cache")
	assert.Contains(t, logs.String(), "not all recorded for replay")
	assert.Contains(t, logs.String(), "history unavailable")
}

// TestFlushTable_MultiScope covers a single table with multiple scopes: one bulk
// HTTP insert, but each unique scope still gets its own namespace invalidated.
func TestFlushTable_MultiScope(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, mc, wait := newTestWorker(rt)

	msgs := parseAll(t, w,
		newIngestMsg(t, "events", "org_1", map[string]any{"id": 1}),
		newIngestMsg(t, "events", "org_2", map[string]any{"id": 2}),
		newIngestMsg(t, "events", "org_1", map[string]any{"id": 3}),
	)

	flush(context.Background(), w, "events", msgs)
	wait()

	// One bulk HTTP request despite multiple scopes.
	assert.Equal(t, int32(1), rt.Hits())

	// Cache: one namespace per unique scope, deduped.
	assert.ElementsMatch(t,
		[]cache.Namespace{
			{Tenant: tenant.Default, Table: "events", Scope: "org_1"},
			{Tenant: tenant.Default, Table: "events", Scope: "org_2"},
		},
		mc.GetNamespaces(),
	)
}

func TestFlushTable_BulkFails_FallsBackToOneByOne(t *testing.T) {
	t.Parallel()
	// Mock: fail on multi-row body, succeed on single-row body.
	// This forces flush into the 1-by-1 isolation path and verifies it
	// successfully acks each row that inserts cleanly on its own.
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			lines := strings.Count(string(body), "\n")
			if lines > 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBufferString("Code: 117. bulk failed")),
				}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, pub, _, wait := newTestWorker(rt)

	m1 := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	m2 := newIngestMsg(t, "events", "", map[string]any{"id": 2})

	flush(context.Background(), w, "events", parseAll(t, w, m1, m2))
	wait()

	// 1 bulk attempt (failed) + 2 single-row retries = 3 HTTP requests.
	assert.Equal(t, int32(3), rt.Hits())

	// Both messages acked via the per-row success path.
	assert.True(t, m1.DoubleAcked.Load())
	assert.True(t, m2.DoubleAcked.Load())

	// Nothing went to the DLQ — every row inserted cleanly on its own.
	assert.Empty(t, pub.Published(), "no DLQ publishes when 1-by-1 retries all succeed")
}

// TestFlushTable_EveryInsertIsSynchronous: the batch and each isolated row
// turn async_insert off, so a verdict is the INSERT's own rather than that of
// an async flush it shared with another writer's rows.
func TestFlushTable_EveryInsertIsSynchronous(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var seen []string // "<rows>:<async_insert>" per request
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			rows := strings.Count(string(body), "\n")
			mu.Lock()
			seen = append(seen, fmt.Sprintf("%d:%s", rows, req.URL.Query().Get("async_insert")))
			mu.Unlock()
			assert.False(t, req.URL.Query().Has("wait_for_async_insert"))
			if rows > 1 {
				return chAnswer(http.StatusInternalServerError, 469, "Constraint `c` is violated at row 2"), nil
			}
			return okAnswer(), nil
		},
	}
	w, _, _, wait := newTestWorker(rt)

	flush(context.Background(), w, "events", parseAll(t, w,
		newIngestMsg(t, "events", "", map[string]any{"id": 1}),
		newIngestMsg(t, "events", "", map[string]any{"id": 2})))
	wait()

	assert.Equal(t, []string{"2:0", "1:0", "1:0"}, seen)
}

func TestFlushTable_BadRow_Isolated_GoesToDLQ(t *testing.T) {
	t.Parallel()
	// Bulk insert fails; on per-row retry, the row whose `poison` column is true
	// fails again. That single row should end up in the DLQ while the rest of the
	// batch is acked normally. Every row carries the same columns, so the batch is
	// one group and one bulk attempt — see groupByColumns.
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			s := string(body)

			// Multi-row body: bulk attempt, always fails.
			if strings.Count(s, "\n") > 1 {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBufferString("Code: 117. bulk failed")),
				}, nil
			}

			// Single-row body: fail only if the poison column is set. The row is
			// positional now, so the marker is the value, not a named field.
			if strings.Contains(s, "true") {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBufferString("Code: 60. bad row")),
				}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, pub, _, wait := newTestWorker(rt)

	goodA := newIngestMsg(t, "events", "", map[string]any{"id": 1, "poison": false})
	poison := newIngestMsg(t, "events", "", map[string]any{"id": 2, "poison": true})
	goodB := newIngestMsg(t, "events", "", map[string]any{"id": 3, "poison": false})

	flush(context.Background(), w, "events", parseAll(t, w, goodA, poison, goodB))
	wait()

	// 1 bulk + 3 single-row retries = 4 HTTP requests.
	assert.Equal(t, int32(4), rt.Hits())

	// Good rows are acked via handleSuccess.
	assert.True(t, goodA.DoubleAcked.Load(), "good row A must be acked")
	assert.True(t, goodB.DoubleAcked.Load(), "good row B must be acked")

	// Poison row is DLQ'd, and sendToDLQ also DoubleAcks the original.
	assert.True(t, poison.DoubleAcked.Load(), "poison row must be acked after DLQ publish")

	published := pub.Published()
	require.Len(t, published, 1, "exactly one row should reach the DLQ")
	assert.True(t, published[0].DeadLetter)
	assert.Equal(t, mq.Topic{Tenant: tenant.Default, Table: "events"}, published[0].Topic)
	assert.Equal(t, "events", published[0].Headers.Get("X-DLQ-Table"))
	assert.Contains(t, published[0].Headers.Get("X-DLQ-Error"), "Code: 60")
	// Isolated rows are written, and so recorded, one at a time.
	assert.ElementsMatch(t, []string{string(goodA.MsgData), string(goodB.MsgData)}, pub.RecordedData(),
		"only a written row is recorded for replay: a dead-lettered one never is")
}

func TestFlushTable_BadRow_DLQDisabledForTable_LeftUnacked(t *testing.T) {
	t.Parallel()
	// Same poison batch, but the settings say the DLQ is off for this table:
	// the poison row must be neither published nor acked, so NATS redelivers
	// it — nothing is ever dropped — while the good rows still ack normally.
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			s := string(body)
			if strings.Count(s, "\n") > 1 || strings.Contains(s, "true") {
				return &http.Response{
					StatusCode: http.StatusBadRequest,
					Body:       io.NopCloser(bytes.NewBufferString("Code: 60. bad row")),
				}, nil
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, pub, _, wait := newTestWorker(rt)
	w.dlqEnabled = func(_ tenant.ID, table string) bool { return table != "events" }

	good := newIngestMsg(t, "events", "", map[string]any{"id": 1, "poison": false})
	poison := newIngestMsg(t, "events", "", map[string]any{"id": 2, "poison": true})

	flush(context.Background(), w, "events", parseAll(t, w, good, poison))
	wait()

	assert.True(t, good.DoubleAcked.Load(), "good row must still be acked")
	assert.False(t, poison.DoubleAcked.Load(), "poison row must stay unacked for redelivery")
	assert.Empty(t, pub.Published(), "nothing reaches the DLQ while it is disabled for the table")
	assert.Equal(t, []string{string(good.MsgData)}, pub.RecordedData(), "a row left in the queue is not in the history")
}

// ---------------------------------------------------------------------------
// tableBatcher — coalescing, the queued latch, and drain.

//
// These are white-box: they drive the per-table state machine's methods
// directly (the way tableLoop's select does), setting `flushing`/`queued`
// to simulate "a flush is in flight" so the coalesce/latch/drain branches are
// exercised deterministically without timing races.
// ---------------------------------------------------------------------------

func okRoundTripper() *testutil.MockRoundTripper {
	return &testutil.MockRoundTripper{
		Fn: func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
}

// closedChan returns an already-closed signal channel, simulating a flush that
// has finished (so "<-b.flushing" returns immediately).
func closedChan() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

// newTestBatcher builds a tableBatcher backed by mocks: a batch of three rows
// of the shape these tests add, and a batch wait so long the deadline timer
// never fires during them; wait() drains background acks.
func newTestBatcher(t *testing.T, rt http.RoundTripper) (b *tableBatcher, w *IngestWorker, wait func()) {
	t.Helper()
	w, _, _, wait = newTestWorker(rt)
	w.limits = limitsOf(Limits{MaxBatchBytes: 3 * rowBytes(t, map[string]any{"id": 1}), MaxBatchWait: time.Hour})
	b = newTableBatcher(w, "events")
	// As add would have read them for a batch a test sets up directly.
	b.limits, b.ok = w.limits(tenant.Default)
	b.started = w.clock()
	t.Cleanup(func() { b.timer.Stop() })
	return b, w, wait
}

func TestTableBatcher_RequestFlush_EmptyBatchNoOp(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, _, _ := newTestBatcher(t, rt)

	b.requestFlush(context.Background(), triggerSize, false) // nothing buffered

	assert.Equal(t, int32(0), rt.Hits(), "no insert for an empty batch")
	assert.Nil(t, b.flushing)
	assert.Empty(t, b.queued)
}

func TestTableBatcher_RequestFlush_LatchesWhileFlushing(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, _ := newTestBatcher(t, rt)

	// Simulate a flush already in flight (tableLoop would have set this).
	b.flushing = make(chan struct{})
	b.batch = parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1}))

	b.requestFlush(context.Background(), triggerSize, false)

	assert.Equal(t, triggerSize, b.queued, "a trigger during an in-flight flush must latch, not start a 2nd flush")
	assert.Len(t, b.batch, 1, "rows stay buffered for the deferred flush")
	assert.Equal(t, int32(0), rt.Hits(), "at most one concurrent insert per table")
}

func TestTableBatcher_OnFlushDone(t *testing.T) {
	t.Parallel()

	t.Run("queued flush starts when the slot frees", func(t *testing.T) {
		t.Parallel()
		rt := okRoundTripper()
		b, w, wait := newTestBatcher(t, rt)

		// A flush just finished (closed channel), another was latched, rows wait.
		b.flushing = closedChan()
		b.queued = triggerSize
		b.batch = parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1}))

		b.onFlushDone(context.Background())
		require.NotNil(t, b.flushing, "latched flush must start")
		<-b.flushing // let it complete
		wait()       // drain background acks

		assert.Equal(t, int32(1), rt.Hits())
		assert.Empty(t, b.queued)
		assert.Empty(t, b.batch)
	})

	t.Run("no queued flush leaves a partial batch waiting", func(t *testing.T) {
		t.Parallel()
		rt := okRoundTripper()
		b, w, _ := newTestBatcher(t, rt)

		b.flushing = closedChan()
		b.queued = ""
		b.batch = parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1}))

		b.onFlushDone(context.Background())

		assert.Nil(t, b.flushing, "slot freed")
		assert.Equal(t, int32(0), rt.Hits(), "partial batch waits for its own size/timer")
		assert.Len(t, b.batch, 1)
	})
}

func TestTableBatcher_DrainAndExit(t *testing.T) {
	t.Parallel()

	t.Run("waits for in-flight flush then flushes leftover", func(t *testing.T) {
		t.Parallel()
		rt := okRoundTripper()
		b, w, wait := newTestBatcher(t, rt)

		// An in-flight flush (already completed → closed channel) plus a leftover row.
		b.flushing = closedChan()
		b.batch = parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1}))

		b.drainAndExit(context.Background())
		wait()

		assert.Equal(t, int32(1), rt.Hits(), "leftover row is flushed on the way out")
	})

	t.Run("idle with empty batch flushes nothing", func(t *testing.T) {
		t.Parallel()
		rt := okRoundTripper()
		b, _, _ := newTestBatcher(t, rt)

		b.drainAndExit(context.Background()) // flushing nil, batch empty

		assert.Equal(t, int32(0), rt.Hits())
	})
}

func TestDispatchLoop_PerTableBatching_NoCrossTableContamination(t *testing.T) {
	t.Parallel()

	const (
		// The batch wait is deliberately far longer than the assertion
		// window below (the seed's 5s), so a size-trigger flush and a batch
		// stranded waiting out the timer (the regression pinned here) can't
		// blur together on a slow CI runner.
		maxWait = 30 * time.Second

		// test values
		batchA = 5 // intentionally under the byte trigger
		batchB = 100
	)
	// The byte trigger is exactly table B's rows: A's five never reach it.
	batchBytes := 0
	for i := range batchB {
		batchBytes += rowBytes(t, map[string]any{"id": i})
	}

	emb := testutil.NewEmbeddedMQ(t, 8*1024*1024)

	// CH stub: count rows (newlines in the JSONCompactEachRow body) per target table.
	var (
		mu          sync.Mutex
		rowsByTable = map[string]int{}
	)
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		table := r.URL.Query().Get("param_target_table")
		mu.Lock()
		rowsByTable[table] += bytes.Count(body, []byte("\n"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(chSrv.Close)

	u, err := url.Parse(chSrv.URL)
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	cons, err := emb.CreateConsumer(ctx, mq.ConsumerConfig{
		Durable:       BufferConsumerName,
		MaxAckPending: 1000,
	})
	require.NoError(t, err)

	worker := &IngestWorker{
		queue:   emb,
		clients: chconn.NewHTTPClients(ingestHTTPClient),
		cache:   &testutil.MockCache{},
		target: func(tenant.ID) chconn.Target {
			return chconn.Target{URL: fmt.Sprintf("http://%s:%s", host, port), Username: "u", Password: "p", Database: "db"}
		},
		limits:   limitsOf(Limits{MaxBatchBytes: batchBytes, MaxBatchWait: maxWait}),
		consumer: ConsumerSettings{}.withDefaults(),
	}
	worker.wg.Add(1)
	go func() { worker.dispatchLoop(ctx, cons); worker.wg.Done() }()
	t.Cleanup(func() {
		cancel()
		worker.wg.Wait()
	})

	// 1. Prime table A — too few events to hit either trigger on its own.
	for i := range batchA {
		err = emb.Publish(ctx, mq.Topic{Tenant: tenant.Default, Table: "tableA"},
			makeEnvelope(t, "tableA", "", map[string]any{"id": i}))
		require.NoError(t, err)
	}

	// 2. Then publish exactly a batch's worth of events to table B — should
	//    hit B's own size trigger and flush immediately, regardless of what A did.
	for i := range batchB {
		err = emb.Publish(ctx, mq.Topic{Tenant: tenant.Default, Table: "tableB"},
			makeEnvelope(t, "tableB", "", map[string]any{"id": i}))
		require.NoError(t, err)
	}

	// All B rows must reach ClickHouse within the seed's 5s batch wait —
	// proof they flushed on B's own size trigger faster than that timer
	// bound, not on this test's (30s) timer.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return rowsByTable["tableB"] >= batchB
	}, 5*time.Second, 25*time.Millisecond,
		"table B hit the byte trigger and should flush on its own size trigger "+
			"before the seed's 5s timer bound "+
			"(table A's prior events must not strand B rows in a batch "+
			"that waits for the maxWait timer)",
	)
}

// TestDispatchLoop_PartialBatchWaitsForOwnTrigger pins the leftover-after-a-size-
// flush behavior: when a full batch flushes on the size trigger and a few rows
// remain, those rows must NOT flush merely because the first flush completed —
// they wait for their own size or timer trigger. maxWait is long here, so the
// leftover should stay buffered. (The old code flushed it on flush completion.)
func TestDispatchLoop_PartialBatchWaitsForOwnTrigger(t *testing.T) {
	t.Parallel()

	const (
		full    = 3                // rows that reach the byte trigger
		maxWait = 30 * time.Second // long: the leftover row's timer never fires during this test
		total   = 4                // 3 → one full batch on the size trigger; 1 leftover
	)
	batchBytes := full * rowBytes(t, map[string]any{"id": 0}) // every row below is one digit

	emb := testutil.NewEmbeddedMQ(t, 8*1024*1024)

	// CH stub counts rows and sleeps briefly, so the 4th row is reliably buffered
	// before the first (3-row) flush completes — that's when the old code would
	// have wrongly flushed it.
	var (
		mu   sync.Mutex
		rows int
	)
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		rows += bytes.Count(body, []byte("\n"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(chSrv.Close)

	u, err := url.Parse(chSrv.URL)
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	cons, err := emb.CreateConsumer(ctx, mq.ConsumerConfig{
		Durable:       BufferConsumerName,
		MaxAckPending: 1000,
	})
	require.NoError(t, err)

	worker := &IngestWorker{
		queue:   emb,
		clients: chconn.NewHTTPClients(ingestHTTPClient),
		cache:   &testutil.MockCache{},
		target: func(tenant.ID) chconn.Target {
			return chconn.Target{URL: fmt.Sprintf("http://%s:%s", host, port), Username: "u", Password: "p", Database: "db"}
		},
		limits:   limitsOf(Limits{MaxBatchBytes: batchBytes, MaxBatchWait: maxWait}),
		consumer: ConsumerSettings{}.withDefaults(),
	}
	worker.wg.Add(1)
	go func() { worker.dispatchLoop(ctx, cons); worker.wg.Done() }()
	t.Cleanup(func() {
		cancel()
		worker.wg.Wait()
	})

	for i := range total {
		err = emb.Publish(ctx, mq.Topic{Tenant: tenant.Default, Table: "tableX"},
			makeEnvelope(t, "tableX", "", map[string]any{"id": i}))
		require.NoError(t, err)
	}

	// The first full batch flushes on the size trigger.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return rows >= full
	}, 3*time.Second, 25*time.Millisecond, "first full batch should flush on the size trigger")

	// The leftover row must NOT flush just because that flush completed — with a
	// long maxWait it stays buffered until shutdown drains it.
	assert.Never(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return rows > full
	}, 750*time.Millisecond, 50*time.Millisecond,
		"leftover row must wait for its own size/timer, not flush when the prior flush completes")
}

// v1Envelope is the pre-v2 wire shape: table_name/scope/received_timestamp plus
// a `data` object, and crucially no `format` field at all.
func v1Envelope(t *testing.T, table string, data map[string]any) []byte {
	t.Helper()
	raw, err := json.Marshal(data)
	require.NoError(t, err)
	out, err := json.Marshal(map[string]any{
		"table_name":         table,
		"received_timestamp": "2026-01-01T00:00:00Z",
		"data":               json.RawMessage(raw),
	})
	require.NoError(t, err)
	return out
}

// TestParseMsg_PoisonEnvelope_ParkedOnDLQ: an envelope the worker can never
// insert — one of an unknown format (the pre-v2 shape carries none), malformed
// JSON, or columns and a row that can't be paired — is preserved on the DLQ
// rather than dropped, so it costs an operator a replay rather than the rows
// themselves.
func TestParseMsg_PoisonEnvelope_ParkedOnDLQ(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		data []byte
	}{
		{"pre-v2 envelope (no format)", v1Envelope(t, "events", map[string]any{"id": 1})},
		{"malformed json", []byte(`{"table_name":`)},
		{"columns without a row", []byte(`{"table_name":"events","format":"JSONCompactEachRow","columns":["id"]}`)},
		// The pairing is checked here rather than left to fail at ClickHouse, so
		// the DLQ entry names the real problem instead of an INSERT error.
		{"row shorter than its columns", []byte(`{"table_name":"events","format":"JSONCompactEachRow","columns":["id","v"],"row":[1]}`)},
		{"row longer than its columns", []byte(`{"table_name":"events","format":"JSONCompactEachRow","columns":["id"],"row":[1,2]}`)},
		{"row is not an array", []byte(`{"table_name":"events","format":"JSONCompactEachRow","columns":["id"],"row":{"id":1}}`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})
			m := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"}, MsgData: tt.data}

			_, ok := w.parseMsg(context.Background(), m.Message())
			w.ackWg.Wait() // poison disposal is backgrounded now
			require.False(t, ok, "poison must not be routed to a table loop")

			published := pub.Published()
			require.Len(t, published, 1, "the row is parked, not dropped")
			assert.True(t, published[0].DeadLetter)
			assert.Equal(t, mq.Topic{Tenant: tenant.Default, Table: "events"}, published[0].Topic)
			assert.Equal(t, tt.data, published[0].Data, "the original bytes are preserved verbatim")
			assert.NotEmpty(t, published[0].Headers.Get("X-DLQ-Error"))
			assert.True(t, m.DoubleAcked.Load(), "acked once parked, so NATS stops redelivering it")
		})
	}
}

// TestParseMsg_DuplicateColumn_Unpairable: `columns` naming one column twice
// has no single reading. ClickHouse would reject the INSERT loudly (code 15,
// DUPLICATE_COLUMN), but the same envelope also reaches the SSE fan-out, where
// pairRow's name-keyed map would keep the last value and silently drop the
// first — and that map is what a row-level filter is evaluated against. Refused
// once, at the parse boundary, so neither consumer has to.
//
// Not reachable from our own producer: the envelope's columns come from
// system.columns, where ClickHouse forbids two columns of one name, and the
// embedded NATS server runs DontListen so only in-process code publishes here.
// This is defence for an envelope we did not write — a hand-replayed DLQ
// message, or a future out-of-process publisher.
func TestParseMsg_DuplicateColumn_Unpairable(t *testing.T) {
	t.Parallel()
	w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})

	payload, err := json.Marshal(EventMessage{
		TableName:         "events",
		ReceivedTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
		Format:            FormatJSONCompactEachRow,
		Columns:           []string{"tenant", "tenant"},
		Row:               json.RawMessage(`["a","b"]`),
	})
	require.NoError(t, err)

	m := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"}, MsgData: payload}
	_, ok := w.parseMsg(context.Background(), m.Message())
	require.False(t, ok, "a repeated column name is unpairable")
	w.ackWg.Wait()

	require.Len(t, pub.Published(), 1, "parked on the DLQ, not dropped")
	assert.Contains(t, pub.Published()[0].Headers.Get("X-DLQ-Error"), "appears more than once")
}

// TestParseMsg_PoisonEnvelope_DLQDisabled_AckedAndDropped: with the DLQ off for
// the table there is nowhere to park it, and redelivering a message that can
// never insert would wedge the consumer behind it — so it is acked and dropped,
// loudly.
func TestParseMsg_PoisonEnvelope_DLQDisabled_AckedAndDropped(t *testing.T) {
	t.Parallel()
	w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w.dlqEnabled = func(tenant.ID, string) bool { return false }

	m := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  v1Envelope(t, "events", map[string]any{"id": 1}),
	}
	_, ok := w.parseMsg(context.Background(), m.Message())
	require.False(t, ok)
	w.ackWg.Wait() // poison disposal is backgrounded now

	assert.Empty(t, pub.Published(), "nothing reaches the DLQ while it is disabled")
	assert.True(t, m.DoubleAcked.Load(), "dropped rather than redelivered forever")
}

// TestParseMsg_PoisonEnvelope_DLQPublishFails_LeftUnacked: a DLQ outage is
// transient, so the message stays unacked and retries — losing a row to a
// temporarily unavailable DLQ would be worse than redelivering it.
func TestParseMsg_PoisonEnvelope_DLQPublishFails_LeftUnacked(t *testing.T) {
	t.Parallel()
	w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	pub.Err = errors.New("jetstream unavailable")

	m := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  v1Envelope(t, "events", map[string]any{"id": 1}),
	}
	_, ok := w.parseMsg(context.Background(), m.Message())
	require.False(t, ok)
	w.ackWg.Wait() // poison disposal is backgrounded now
	assert.False(t, m.DoubleAcked.Load(), "left unacked so it retries once the DLQ recovers")
}

// TestGroupByColumns splits a table's batch by column list — the whole reason
// it exists is that a schema change mid-stream must produce separate INSERTs
// rather than one statement whose column list fits only some of the rows.
func TestGroupByColumns(t *testing.T) {
	t.Parallel()
	msg := func(sig string, cols ...string) parsedMsg {
		return parsedMsg{colSig: sig, columns: cols, row: json.RawMessage(`[` + sig + `]`)}
	}
	a := columnSignature([]string{"id", "page"})
	b := columnSignature([]string{"id", "page", "country"})

	t.Run("one signature is one group", func(t *testing.T) {
		t.Parallel()
		got := groupByColumns([]parsedMsg{msg(a, "id", "page"), msg(a, "id", "page")})
		require.Len(t, got, 1)
		assert.Len(t, got[0], 2)
	})

	t.Run("interleaved signatures split, order preserved within each", func(t *testing.T) {
		t.Parallel()
		got := groupByColumns([]parsedMsg{
			{colSig: a, columns: []string{"id", "page"}, row: json.RawMessage(`[1]`)},
			{colSig: b, columns: []string{"id", "page", "country"}, row: json.RawMessage(`[2]`)},
			{colSig: a, columns: []string{"id", "page"}, row: json.RawMessage(`[3]`)},
		})
		require.Len(t, got, 2, "two column lists cannot share one INSERT")

		// Groups follow first appearance; rows keep arrival order within a group.
		assert.Equal(t, []string{"id", "page"}, got[0][0].columns)
		require.Len(t, got[0], 2)
		assert.JSONEq(t, `[1]`, string(got[0][0].row))
		assert.JSONEq(t, `[3]`, string(got[0][1].row))

		assert.Equal(t, []string{"id", "page", "country"}, got[1][0].columns)
		require.Len(t, got[1], 1)
		assert.JSONEq(t, `[2]`, string(got[1][0].row))
	})

	t.Run("empty batch yields no groups", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, groupByColumns(nil))
	})
}

// TestFlushTable_MixedColumnLists_TwoInserts drives the split end to end: a
// batch carrying two column lists must produce two INSERT statements, each
// naming its own columns, with every row acked.
func TestFlushTable_MixedColumnLists_TwoInserts(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var queries, bodies []string
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			body, _ := io.ReadAll(req.Body)
			mu.Lock()
			queries = append(queries, req.URL.Query().Get("query"))
			bodies = append(bodies, string(body))
			mu.Unlock()
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, _, wait := newTestWorker(rt)

	narrow := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id"}, map[string]any{"id": 1}),
	}
	wide := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id", "v"}, map[string]any{"id": 2, "v": "x"}),
	}
	flush(context.Background(), w, "events", parseAll(t, w, narrow, wide))
	wait()

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, queries, 2, "one INSERT per column list")
	assert.Contains(t, queries, "INSERT INTO {target_table:Identifier} (`id`) FORMAT JSONCompactEachRow")
	assert.Contains(t, queries, "INSERT INTO {target_table:Identifier} (`id`, `v`) FORMAT JSONCompactEachRow")
	assert.ElementsMatch(t, []string{"[1]\n", "[2,\"x\"]\n"}, bodies)
	assert.True(t, narrow.DoubleAcked.Load())
	assert.True(t, wide.DoubleAcked.Load())
}

// TestRejectPoison_CountedByDisposition: every unreadable envelope is counted,
// whichever way it was disposed of. Before the read-side SSE counter was
// removed, an operator running with the DLQ *on* — the recommended setting —
// still had a metric for this class; without counting the parked path they
// would have had none, and the drain-was-missed signal the upgrade runbook
// points at would be invisible in exactly that configuration.
//
// The publish-failure case is the reason the count hangs off parkOnDLQ's
// verdict rather than the rejection: that message stays unacked and redelivers,
// so counting on rejection would re-count it on every retry of a DLQ outage.
func TestRejectPoison_CountedByDisposition(t *testing.T) {
	// The counter binds to the first global provider, so a later run in the
	// same process would record into a dead reader: swap the counter itself.
	reader := sdkmetric.NewManualReader()
	counter, err := newPoisonCounter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	saved := poisonCounter
	poisonCounter = counter
	t.Cleanup(func() { poisonCounter = saved })

	dispositions := func() map[string]int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		out := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, md := range sm.Metrics {
				if md.Name != "wavehouse_ingest_poison_total" {
					continue
				}
				sum, ok := md.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				for _, dp := range sum.DataPoints {
					d, _ := dp.Attributes.Value(attribute.Key("disposition"))
					out[d.AsString()] += dp.Value
				}
			}
		}
		return out
	}

	poison := func() *testutil.MockMessage {
		return &testutil.MockMessage{
			MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
			MsgData:  v1Envelope(t, "events", map[string]any{"id": 1}),
		}
	}

	// Parked on the DLQ — the path that had no metric at all.
	w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	_, ok := w.parseMsg(context.Background(), poison().Message())
	require.False(t, ok)
	w.ackWg.Wait()
	assert.Equal(t, map[string]int64{"parked": 1}, dispositions())

	// DLQ off for the table: acked and dropped, counted separately.
	w2, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w2.dlqEnabled = func(tenant.ID, string) bool { return false }
	_, ok = w2.parseMsg(context.Background(), poison().Message())
	require.False(t, ok)
	w2.ackWg.Wait()
	assert.Equal(t, map[string]int64{"parked": 1, "dropped": 1}, dispositions())

	// A DLQ outage parks nothing, so it counts nothing — the message is still
	// unacked and will be counted once, when a retry actually parks it.
	w3, pub3, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	pub3.Err = errors.New("jetstream unavailable")
	_, ok = w3.parseMsg(context.Background(), poison().Message())
	require.False(t, ok)
	w3.ackWg.Wait()
	assert.Equal(t, map[string]int64{"parked": 1, "dropped": 1}, dispositions(),
		"a failed park must not be counted as one")

	// The drop side has the same hazard from the other direction: a failed ack
	// leaves the message in the stream to be redelivered and refused again, so
	// counting before the ack would report a row as gone forever — the meaning
	// deployment.md gives "dropped" — once per redelivery, while it is still there.
	w4, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w4.dlqEnabled = func(tenant.ID, string) bool { return false }
	unackable := poison()
	unackable.DoubleAckErr = errors.New("ack timed out")
	_, ok = w4.parseMsg(context.Background(), unackable.Message())
	require.False(t, ok)
	w4.ackWg.Wait()
	assert.Equal(t, map[string]int64{"parked": 1, "dropped": 1}, dispositions(),
		"a failed ack must not be counted as a drop")

	// The park side has the identical hazard, and it is worse there: the publish
	// already succeeded, so a failed ack means the next redelivery parks a SECOND
	// copy on the DLQ. Counting the first would overstate the parked total the
	// upgrade runbook tells an operator to read, by one per redelivery.
	w5, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	parkedUnackable := poison()
	parkedUnackable.DoubleAckErr = errors.New("ack timed out")
	_, ok = w5.parseMsg(context.Background(), parkedUnackable.Message())
	require.False(t, ok)
	w5.ackWg.Wait()
	assert.Equal(t, map[string]int64{"parked": 1, "dropped": 1}, dispositions(),
		"a park whose ack failed must not be counted as a parking")
}

// blockingFakeConsumer delivers n messages to the handler from its own
// goroutines, the way the JetStream client does, and closes done once every
// delivery has returned — so a handler that never returns is observable.
type blockingFakeConsumer struct {
	n    int
	done chan struct{}
}

func (f *blockingFakeConsumer) Consume(handler func(*mq.Message), _ int) (func(), <-chan error, error) {
	var wg sync.WaitGroup
	for range f.n {
		wg.Go(func() {
			handler((&testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "t"}, MsgData: []byte("not json")}).Message())
		})
	}
	go func() {
		wg.Wait()
		close(f.done)
	}()
	return func() {}, nil, nil
}

// failingFakeConsumer delivers msgs, then reports that delivery ended — or,
// with startErr set, refuses to start at all.
//
// The handler only enqueues, so "delivered" is not "routed": reporting the end
// straight after the last handler call would let dispatchLoop's select pick
// the failure while msgs still sit unrouted in its channel. sentinel closes
// that gap without reaching into the loop: it is delivered last, the loop
// handles its channel in order on one goroutine, and an unreadable envelope
// with the DLQ off is acked-and-dropped — so once sentinel is acked, every
// message before it has been routed.
type failingFakeConsumer struct {
	msgs     []*testutil.MockMessage
	sentinel *testutil.MockMessage
	endWith  error
	startErr error
	stopped  atomic.Bool
}

func (f *failingFakeConsumer) Consume(handler func(*mq.Message), _ int) (func(), <-chan error, error) {
	if f.startErr != nil {
		return nil, nil, f.startErr
	}
	failed := make(chan error, 1)
	go func() {
		for _, m := range f.msgs {
			handler(m.Message())
		}
		if f.sentinel != nil {
			handler(f.sentinel.Message())
			for deadline := time.Now().Add(5 * time.Second); !f.sentinel.DoubleAcked.Load() && time.Now().Before(deadline); {
				time.Sleep(time.Millisecond)
			}
		}
		failed <- f.endWith
	}()
	return func() { f.stopped.Store(true) }, failed, nil
}

// TestDispatchLoop_DeliveryEndedFailsLoud pins the worker's answer to a
// consumer that dies underneath it (deleted, connection closed): no message
// will ever arrive to say so, so the loop must not sit on msgChan. It flushes
// and acks what it already holds, then reports the failure and exits.
func TestDispatchLoop_DeliveryEndedFailsLoud(t *testing.T) {
	t.Parallel()

	rt := &testutil.MockRoundTripper{}
	w, _, _, _ := newTestWorker(rt)
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour}) // only the shutdown flush can write the row
	w.dlqEnabled = func(tenant.ID, string) bool { return false }                 // the sentinel is acked-and-dropped, no publish

	held := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	sentinel := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"}, MsgData: []byte("not json")}
	ended := fmt.Errorf("%w: consumer deleted", mq.ErrDeliveryEnded)
	cons := &failingFakeConsumer{msgs: []*testutil.MockMessage{held}, sentinel: sentinel, endWith: ended}

	w.wg.Add(1)
	go func() { w.dispatchLoop(context.Background(), cons); w.wg.Done() }()

	select {
	case err := <-w.failed:
		require.ErrorIs(t, err, mq.ErrDeliveryEnded)
	case <-time.After(5 * time.Second):
		t.Fatal("the worker kept waiting on a consumer that will never deliver again")
	}
	w.wg.Wait()

	assert.True(t, cons.stopped.Load(), "the consumer is stopped on the way out")
	require.True(t, sentinel.DoubleAcked.Load(), "the handshake held: the row was routed before delivery ended")
	assert.Equal(t, int32(1), rt.Hits(), "the row already in hand was flushed, not abandoned")
	assert.True(t, held.DoubleAcked.Load(), "and acked, so it is not redelivered as a duplicate")
}

// TestDispatchLoop_ConsumerStartFailureFailsLoud: a consumer that cannot start
// leaves a worker that will never ingest, which must not look like a running one.
func TestDispatchLoop_ConsumerStartFailureFailsLoud(t *testing.T) {
	t.Parallel()

	w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w.wg.Add(1)
	go func() {
		w.dispatchLoop(context.Background(), &failingFakeConsumer{startErr: errors.New("consume refused")})
		w.wg.Done()
	}()

	select {
	case err := <-w.failed:
		require.ErrorContains(t, err, "consume refused")
	case <-time.After(5 * time.Second):
		t.Fatal("a worker whose consumer never started reported nothing")
	}
	w.wg.Wait()
}

// TestDispatchLoop_HandoffReturnsOnCancel pins the delivery handoff's
// cancellation: Consumer.Consume's stop does not wait for a handler already
// in flight, so once dispatchLoop has stopped draining msgChan, a delivery
// blocked on a full channel must return on ctx rather than pin the client's
// delivery goroutine for the life of the process.
func TestDispatchLoop_HandoffReturnsOnCancel(t *testing.T) {
	t.Parallel()

	w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	w.consumer.Prefetch = 1                                      // msgChan holds 2
	w.dlqEnabled = func(tenant.ID, string) bool { return false } // any message parsed is acked-and-dropped, no publish

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already stopping: the loop exits at its first ctx.Done pick, leaving msgChan full

	cons := &blockingFakeConsumer{n: 64, done: make(chan struct{})}
	w.wg.Add(1)
	go func() { w.dispatchLoop(ctx, cons); w.wg.Done() }()
	w.wg.Wait()

	select {
	case <-cons.done:
	case <-time.After(5 * time.Second):
		t.Fatal("deliveries blocked on a full msgChan never returned after the loop stopped")
	}
}

// ---------------------------------------------------------------------------
// The tenant is the topic's (#583 story 5): read off each message, never held.
// ---------------------------------------------------------------------------

func TestParseMsg_ReadsTheTenantOffTheTopic(t *testing.T) {
	t.Parallel()
	w, _, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	m := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: "acme", Table: "events"},
		MsgData:  makeEnvelope(t, "events", "", map[string]any{"id": 1}),
	}
	pm, ok := w.parseMsg(context.Background(), m.Message())
	require.True(t, ok)
	assert.Equal(t, tenant.ID("acme"), pm.tenant)
	assert.Equal(t, "events", pm.tableName)
}

// An envelope the worker cannot read still has a tenant — the topic's — to
// resolve its dead-letter switch under and to be parked for.
func TestParseMsg_PoisonEnvelope_SwitchIsTheTopicsTenants(t *testing.T) {
	t.Parallel()
	w, pub, _, _ := newTestWorker(&testutil.MockRoundTripper{})
	var asked []tenant.ID
	w.dlqEnabled = func(id tenant.ID, _ string) bool {
		asked = append(asked, id)
		return true
	}
	m := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: "acme", Table: "events"}, MsgData: []byte("not json")}
	_, ok := w.parseMsg(context.Background(), m.Message())
	require.False(t, ok)
	w.ackWg.Wait()

	assert.Equal(t, []tenant.ID{"acme"}, asked)
	published := pub.Published()
	require.Len(t, published, 1)
	assert.Equal(t, mq.Topic{Tenant: "acme", Table: "events"}, published[0].Topic, "parked under the tenant's own topic")
}

// Two tenants, one table name, and ClickHouse refusing every row: each row
// reaches the dead-letter decision under its own tenant. acme's switch is off,
// so its row stays unacked for redelivery; globex's is on, so its row is parked
// under globex's topic and acked.
func TestFlushTable_DLQSwitchIsTheRowsTenants(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{
		Fn: func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(bytes.NewBufferString("Code: 60. bad row"))}, nil
		},
	}
	w, pub, _, wait := newTestWorker(rt)
	var asked []tenant.ID
	w.dlqEnabled = func(id tenant.ID, table string) bool {
		asked = append(asked, id)
		return id == "globex" && table == "events"
	}
	acme := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: "acme", Table: "events"}, MsgData: makeEnvelope(t, "events", "", map[string]any{"id": 1})}
	globex := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: "globex", Table: "events"}, MsgData: makeEnvelope(t, "events", "", map[string]any{"id": 1})}

	// One flush per tenant table, as dispatchLoop batches them.
	flush(context.Background(), w, "events", parseAll(t, w, acme))
	flush(context.Background(), w, "events", parseAll(t, w, globex))
	wait()

	assert.Equal(t, []tenant.ID{"acme", "globex"}, asked)
	assert.False(t, acme.DoubleAcked.Load(), "acme's row stays unacked: its DLQ is off")
	assert.True(t, globex.DoubleAcked.Load(), "globex's row is parked and acked")
	published := pub.Published()
	require.Len(t, published, 1)
	assert.Equal(t, mq.Topic{Tenant: "globex", Table: "events"}, published[0].Topic, "parked under the tenant's own topic")
}

// Two tenants, one table name: each tenant's rows batch on their own, so an
// INSERT never mixes tenants — what a per-tenant ClickHouse target and cache
// namespace (stories 6 and 8) rely on — and each batch invalidates its own
// tenant's namespaces and goes to its own tenant's target. Published
// interleaved, so batching by table alone would put both tenants' first rows
// in one INSERT.
func TestDispatchLoop_BatchesPerTenantTable(t *testing.T) {
	t.Parallel()
	const batchRows = 2

	emb := testutil.NewEmbeddedMQ(t, 8*1024*1024, "acme", "globex")

	// CH stub: record each INSERT's body under the database it named.
	var (
		mu     sync.Mutex
		bodies = map[string]string{}
	)
	chSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies[r.URL.Query().Get("database")] = string(body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(chSrv.Close)
	u, err := url.Parse(chSrv.URL)
	require.NoError(t, err)
	host, port, err := net.SplitHostPort(u.Host)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cons, err := emb.CreateConsumer(ctx, mq.ConsumerConfig{Durable: BufferConsumerName, MaxAckPending: 1000})
	require.NoError(t, err)
	mc := &testutil.MockCache{}
	worker := &IngestWorker{
		queue:   emb,
		clients: chconn.NewHTTPClients(ingestHTTPClient),
		cache:   mc,
		// Each tenant's target names its own database.
		target: func(id tenant.ID) chconn.Target {
			return chconn.Target{URL: fmt.Sprintf("http://%s:%s", host, port), Username: "u", Password: "p", Database: "db_" + string(id)}
		},
		// Two of acme's rows reach the trigger; globex's are longer, so two
		// of its do too, and one of either does not.
		limits:   limitsOf(Limits{MaxBatchBytes: batchRows * rowBytes(t, map[string]any{"id": "acme-0"}), MaxBatchWait: 30 * time.Second}), // the size trigger is the one under test
		consumer: ConsumerSettings{}.withDefaults(),
	}
	worker.wg.Add(1)
	go func() { worker.dispatchLoop(ctx, cons); worker.wg.Done() }()
	t.Cleanup(func() {
		cancel()
		worker.wg.Wait()
	})

	for i := range batchRows {
		for _, id := range []tenant.ID{"acme", "globex"} {
			require.NoError(t, emb.Publish(ctx, mq.Topic{Tenant: id, Table: "events"},
				makeEnvelope(t, "events", "", map[string]any{"id": fmt.Sprintf("%s-%d", id, i)})))
		}
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(bodies) == 2
	}, 5*time.Second, 25*time.Millisecond, "each tenant's table hits its own size trigger")
	// Invalidation follows the INSERT's answer, on the worker's side.
	require.Eventually(t, func() bool { return len(mc.GetNamespaces()) == 2 }, 5*time.Second, 25*time.Millisecond)
	assert.ElementsMatch(t, []cache.Namespace{{Tenant: "acme", Table: "events"}, {Tenant: "globex", Table: "events"}}, mc.GetNamespaces(),
		"each batch bumps its own tenant's namespaces")
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"acme", "globex"} {
		body, ok := bodies["db_"+id]
		require.True(t, ok, "tenant %s's batch reached its own target", id)
		assert.Equal(t, batchRows, strings.Count(body, "\n"), "a full batch: %q", body)
		assert.Equal(t, batchRows, strings.Count(body, id), "only tenant %s's rows: %q", id, body)
	}
}

// TestInsertToClickHouse_SetsConfiguredHeaders: the target's headers ride on
// every INSERT, and WaveHouse's own — the credentials, the content type —
// win over a configured value of the same name.
func TestInsertToClickHouse_SetsConfiguredHeaders(t *testing.T) {
	t.Parallel()
	var got http.Header
	rt := &testutil.MockRoundTripper{
		Fn: func(req *http.Request) (*http.Response, error) {
			got = req.Header.Clone()
			return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
		},
	}
	w, _, _, _ := newTestWorker(rt)
	w.target = func(tenant.ID) chconn.Target {
		return chconn.Target{
			URL: "http://test-clickhouse:8123", Username: "test_user", Password: "test_pass", Database: "test_db",
			Headers: map[string]string{"X-Proxy-Token": "abc", "Content-Type": "text/plain", "X-ClickHouse-User": "someone-else"},
		}
	}
	require.NoError(t, w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{{row: []byte(`[1]`)}}, 0))
	assert.Equal(t, "abc", got.Get("X-Proxy-Token"))
	assert.Equal(t, "application/json", got.Get("Content-Type"))
	assert.Equal(t, "test_user", got.Get("X-ClickHouse-User"))
}

// TestInsertToClickHouse_AppliesTheTenantsDeadline: each INSERT carries the
// tenant's insert timeout as its request deadline — the flush reads it with
// the tenant's limits, and the shared client sets none of its own — and a
// timed-out insert fails as unavailable, to be retried, never parked.
func TestInsertToClickHouse_AppliesTheTenantsDeadline(t *testing.T) {
	t.Parallel()
	var (
		deadline    time.Time
		hasDeadline bool
	)
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		deadline, hasDeadline = req.Context().Deadline()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
	}}
	w, _, _, wait := newTestWorker(rt)
	require.NoError(t, w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{{row: []byte(`[1]`)}}, 0))
	assert.False(t, hasDeadline, "no timeout, no deadline")

	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, InsertTimeout: 7 * time.Second})
	before := time.Now()
	flush(context.Background(), w, "events", parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1})))
	wait()
	require.True(t, hasDeadline, "the flush applies the tenant's insert timeout")
	assert.WithinDuration(t, before.Add(7*time.Second), deadline, time.Second)
	assert.Zero(t, ingestHTTPClient(nil).Timeout, "the shared client sets no timeout of its own")

	stop := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select { // answers only once the client has given up
		case <-r.Context().Done():
		case <-stop:
		}
	}))
	t.Cleanup(slow.Close)
	t.Cleanup(func() { close(stop) }) // runs first: lets the handler return before Close waits on it
	w.clients = chconn.NewHTTPClients(ingestHTTPClient)
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{URL: slow.URL, Database: "db"} }
	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{{row: []byte(`[1]`)}}, 50*time.Millisecond)
	require.Error(t, err)
	assert.Equal(t, chconn.Unavailable, chconn.Classify(err), "a timed-out insert is retried, never dead-lettered")
}

// TestInsertToClickHouse_UsesTargetTLS: an https target is dialed with the
// target's TLS config — here a private authority — and without it the
// same server is refused by certificate verification.
func TestInsertToClickHouse_UsesTargetTLS(t *testing.T) {
	t.Parallel()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	target := func(cfg *tls.Config) func(tenant.ID) chconn.Target {
		return func(tenant.ID) chconn.Target {
			return chconn.Target{URL: srv.URL, Username: "u", Password: "p", Database: "db", TLS: cfg}
		}
	}
	w, _, _, _ := newTestWorker(nil)
	w.clients = chconn.NewHTTPClients(ingestHTTPClient)
	insert := func() error {
		return w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{{row: []byte(`[1]`)}}, 0)
	}

	w.target = target(&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	require.NoError(t, insert())

	w.target = target(nil)
	require.ErrorContains(t, insert(), "unknown authority")
}

// TestInsertToClickHouse_NoTargetIsAnError: a tenant on no pool — its tuple
// could not be opened, such as by the connection ceiling — has no HTTP
// target, and its insert fails naming the tenant before any request is
// built, into the same failure path an unreachable ClickHouse takes.
func TestInsertToClickHouse_NoTargetIsAnError(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		t.Fatal("no request must be made without a target")
		return nil, nil
	}}
	w, _, _, _ := newTestWorker(rt)
	var asked []tenant.ID
	w.target = func(id tenant.ID) chconn.Target {
		asked = append(asked, id)
		return chconn.Target{}
	}
	err := w.insertBatch(context.Background(), "events", []string{"id"}, []parsedMsg{{row: []byte(`[1]`), tenant: "acme"}}, 0)
	require.ErrorContains(t, err, "no ClickHouse connection is open for tenant acme")
	assert.Equal(t, []tenant.ID{"acme"}, asked, "the target is the batch's own tenant's")
	assert.Zero(t, rt.Hits())
}

// A served tenant with no batch limits — its values refused against the
// ack wait with none to keep (internal/app) — keeps accepting rows at the
// API, so the worker hands each one back to the queue for an ack wait rather
// than parking good rows: no request, nothing on the DLQ, no batch and no
// timer, counted under reason unconfigured. A tenant with no limits and no
// pool is no longer served: its rows are flushed at once and parked, as a
// tenant's on no pool always were.
func TestTableBatcher_Add_HandsBackTheRowsOfATenantWithNoLimits(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{}
	b, w, wait := newTestBatcher(t, rt)
	w.consumer.AckWait = 45 * time.Second
	w.limits = func(tenant.ID) (Limits, bool) { return Limits{}, false }
	pub := w.queue.(*testutil.MockPublisher)

	held := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, held)[0])
	assert.Empty(t, b.batch, "nothing is buffered for a tenant with no limits")
	assert.Nil(t, b.flushing, "and nothing flushed")
	assert.False(t, b.timer.Stop(), "no timer is armed")
	assert.True(t, held.Naked.Load(), "handed back")
	assert.Equal(t, 45*time.Second, time.Duration(held.NakDelay.Load()), "for one ack wait")
	assert.False(t, held.DoubleAcked.Load())
	assert.Empty(t, rt.Captured(), "no request is made")
	assert.Empty(t, pub.Published(), "nothing is parked")

	// The same tenant, no longer served: its row is flushed at once and parked.
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{} }
	w.dlqEnabled = func(tenant.ID, string) bool { return true }
	gone := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	b.add(context.Background(), parseAll(t, w, gone)[0])
	require.NotNil(t, b.flushing, "flushed at once")
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.False(t, gone.Naked.Load())
	require.Len(t, pub.Published(), 1)
	assert.Equal(t, "no ClickHouse connection is open for tenant 0", pub.Published()[0].Headers.Get("X-DLQ-Error"))
	assert.True(t, gone.DoubleAcked.Load())
}

// A batch begun while its tenant had no limits and no pool — latched behind
// an in-flight flush, so more rows joined it — is flushed after a reload gave
// the tenant a pool: nothing sized or timed it, so it goes back to the queue
// for an ack wait rather than being inserted with no deadline.
func TestTableBatcher_BatchBegunWithoutLimitsIsHandedBackOnceThePoolReturns(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	w.consumer.AckWait = 45 * time.Second
	w.limits = func(tenant.ID) (Limits, bool) { return Limits{}, false }
	var onPool atomic.Bool
	w.target = func(tenant.ID) chconn.Target {
		if onPool.Load() {
			return chconn.Target{URL: "http://test-clickhouse:8123", Database: "db"}
		}
		return chconn.Target{}
	}
	pub := w.queue.(*testutil.MockPublisher)
	inflight := make(chan struct{}) // the previous batch's park, still running
	b.flushing = inflight

	row := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, row)[0])
	require.Len(t, b.batch, 1, "latched behind the flush in flight")
	require.Equal(t, triggerNone, b.queued, "no limits sized it: not a size flush")

	onPool.Store(true) // a reload serves the tenant again meanwhile
	close(inflight)
	b.onFlushDone(context.Background())
	require.NotNil(t, b.flushing)
	<-b.flushing
	wait()
	assert.Zero(t, rt.Hits(), "never inserted")
	assert.True(t, row.Naked.Load(), "handed back")
	assert.Equal(t, 45*time.Second, time.Duration(row.NakDelay.Load()))
	assert.False(t, row.DoubleAcked.Load())
	assert.Empty(t, pub.Published(), "nothing parked")
}

// A batch keeps the limits read at its first row: a reload between its rows
// changes neither its byte target nor its insert deadline, which the flush
// takes from the same read.
func TestTableBatcher_KeepsTheLimitsReadAtItsFirstRow(t *testing.T) {
	t.Parallel()
	var deadline time.Time
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		deadline, _ = req.Context().Deadline()
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString("OK"))}, nil
	}}
	b, w, wait := newTestBatcher(t, rt)
	row := map[string]any{"id": 1}
	first := Limits{MaxBatchBytes: 2 * rowBytes(t, row), MaxBatchWait: time.Hour, InsertTimeout: 7 * time.Second}
	later := Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, InsertTimeout: 20 * time.Second}
	var reads atomic.Int32
	w.limits = func(tenant.ID) (Limits, bool) {
		if reads.Add(1) == 1 {
			return first, true
		}
		return later, true
	}

	before := time.Now()
	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", row))[0])
	require.Nil(t, b.flushing, "one row is under the first read's target")
	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", row))[0])
	require.NotNil(t, b.flushing, "the second row reaches the first read's target, whatever the getter says now")
	assert.Equal(t, int32(1), reads.Load(), "read once, at the first row")
	<-b.flushing
	wait()
	require.Equal(t, int32(1), rt.Hits())
	assert.WithinDuration(t, before.Add(7*time.Second), deadline, time.Second, "the insert deadline is the first read's too")
}

// A tenant on no pool — no longer served, or refused one by the connection
// ceiling — has no ClickHouse to insert into, so its batch, whatever its
// column lists, skips the row-by-row retry and meets its DLQ switch once:
// parked under its own topic and acked with the switch on — what the wiring's
// dlqFor answers for a tenant it no longer serves — or left unacked for
// redelivery with it off. No request is made for it, and the served tenant
// beside it inserts its own rows into its own ClickHouse alone.
func TestFlushTable_NoTargetParksTheBatchInOnePass(t *testing.T) {
	t.Parallel()
	for _, dlqOn := range []bool{true, false} {
		t.Run(fmt.Sprintf("dlq enabled %v", dlqOn), func(t *testing.T) {
			t.Parallel()
			rt := &testutil.MockRoundTripper{}
			w, pub, _, wait := newTestWorker(rt)
			w.target = func(id tenant.ID) chconn.Target {
				if id == "acme" {
					return chconn.Target{}
				}
				return chconn.Target{URL: "http://globex-clickhouse:8123", Username: "u", Password: "p", Database: "globex"}
			}
			var asked []tenant.ID
			w.dlqEnabled = func(id tenant.ID, _ string) bool {
				asked = append(asked, id)
				return dlqOn
			}
			msg := func(id tenant.ID, data map[string]any) *testutil.MockMessage {
				return &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: id, Table: "events"}, MsgData: makeEnvelope(t, "events", "", data)}
			}
			// Two column lists — a schema change mid-batch — are two INSERTs
			// for a tenant with a pool, and still one decision without one.
			acme := []*testutil.MockMessage{msg("acme", map[string]any{"id": "acme-1"}), msg("acme", map[string]any{"id": "acme-2", "page": "/"})}
			globex := msg("globex", map[string]any{"id": "globex-1"})

			flush(context.Background(), w, "events", parseAll(t, w, acme...))
			flush(context.Background(), w, "events", parseAll(t, w, globex))
			wait()

			assert.Equal(t, []tenant.ID{"acme"}, asked, "the switch is asked once for the batch")
			captured := rt.Captured()
			require.Len(t, captured, 1, "no request is made for acme's rows")
			assert.Contains(t, captured[0].URL, "globex-clickhouse")
			assert.NotContains(t, string(captured[0].Body), "acme")
			assert.True(t, globex.DoubleAcked.Load())

			published := pub.Published()
			if !dlqOn {
				assert.Empty(t, published)
				for _, m := range acme {
					assert.False(t, m.DoubleAcked.Load(), "left unacked for redelivery")
				}
				return
			}
			require.Len(t, published, 2)
			for i, p := range published {
				assert.True(t, p.DeadLetter)
				assert.Equal(t, mq.Topic{Tenant: "acme", Table: "events"}, p.Topic, "parked under its own topic")
				assert.Equal(t, "no ClickHouse connection is open for tenant acme", p.Headers.Get("X-DLQ-Error"))
				assert.True(t, acme[i].DoubleAcked.Load())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// ClickHouse availability vs a rejected row (#613 workstream A)
// ---------------------------------------------------------------------------

// chAnswer is a ClickHouse HTTP-interface answer carrying an exception code
// in both places the server puts it.
func chAnswer(status int, code int, text string) *http.Response {
	h := http.Header{}
	h.Set("X-ClickHouse-Exception-Code", fmt.Sprint(code))
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(bytes.NewBufferString(fmt.Sprintf("Code: %d. DB::Exception: %s", code, text))),
	}
}

func okAnswer() *http.Response {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(""))}
}

func isBulk(req *http.Request) (bool, string) {
	body, _ := io.ReadAll(req.Body)
	return strings.Count(string(body), "\n") > 1, string(body)
}

// TestFlushTable_ClickHouseUnavailable_RetriedNeverDeadLettered: whatever
// shape the outage takes, the batch is handed back for a delayed redelivery
// in one piece — one request, no row-by-row isolation, nothing acked, nothing
// on the DLQ. A splittable failure costs one more request: the batch is split,
// and its first row fails the same way.
func TestFlushTable_ClickHouseUnavailable_RetriedNeverDeadLettered(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		answer func() (*http.Response, error)
		split  bool
	}{
		{"connection refused", func() (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
		}, false},
		{"timeout", func() (*http.Response, error) { return nil, context.DeadlineExceeded }, false},
		{"TOO_MANY_SIMULTANEOUS_QUERIES", func() (*http.Response, error) { return chAnswer(500, 202, "Too many simultaneous queries"), nil }, false},
		{"SERVER_OVERLOADED", func() (*http.Response, error) { return chAnswer(500, 745, "CPU is overloaded"), nil }, false},
		{"MEMORY_LIMIT_EXCEEDED", func() (*http.Response, error) { return chAnswer(500, 241, "Memory limit exceeded"), nil }, true},
		{"READONLY", func() (*http.Response, error) { return chAnswer(500, 164, "readonly"), nil }, false},
		{"TOO_MANY_PARTS", func() (*http.Response, error) { return chAnswer(500, 252, "Too many parts"), nil }, true},
		{"KEEPER_EXCEPTION", func() (*http.Response, error) { return chAnswer(500, 999, "Coordination error"), nil }, false},
		{"AUTHENTICATION_FAILED", func() (*http.Response, error) { return chAnswer(403, 516, "Authentication failed"), nil }, false},
		{"SETTING_CONSTRAINT_VIOLATION", func() (*http.Response, error) {
			return chAnswer(500, 452, "Setting async_insert should not be changed"), nil
		}, false},
		{"proxy 502", func() (*http.Response, error) {
			return &http.Response{StatusCode: 502, Body: io.NopCloser(bytes.NewBufferString("Bad Gateway"))}, nil
		}, false},
		{"500 with no code", func() (*http.Response, error) {
			return &http.Response{StatusCode: 500, Body: io.NopCloser(bytes.NewBufferString("internal error"))}, nil
		}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) { return tt.answer() }}
			w, pub, mc, wait := newTestWorker(rt)

			msgs := []*testutil.MockMessage{
				newIngestMsg(t, "events", "", map[string]any{"id": 1}),
				newIngestMsg(t, "events", "", map[string]any{"id": 2}),
				newIngestMsg(t, "events", "", map[string]any{"id": 3}),
			}
			flush(context.Background(), w, "events", parseAll(t, w, msgs...))
			wait()

			wantHits := int32(1)
			if tt.split {
				wantHits = 2
			}
			assert.Equal(t, wantHits, rt.Hits(), "one bulk attempt, and isolation only to split a splittable failure")
			assert.Empty(t, pub.Published(), "an unavailable ClickHouse never dead-letters a row")
			assert.Empty(t, pub.RecordedData(), "nor is a row it could not take recorded as written")
			assert.Empty(t, mc.GetNamespaces(), "nothing was written, so nothing is invalidated")
			for i, m := range msgs {
				assert.False(t, m.DoubleAcked.Load(), "row %d must stay in the queue", i)
				assert.True(t, m.Naked.Load(), "row %d is handed back for redelivery", i)
				assert.Positive(t, m.NakDelay.Load(), "row %d comes back after a backoff, not at once", i)
			}
		})
	}
}

// TestFlushTable_RejectedRow_StillDeadLettered: a row ClickHouse refuses to
// parse still takes today's path — isolated and parked — and the rows around
// it still insert.
func TestFlushTable_RejectedRow_StillDeadLettered(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		bulk, body := isBulk(req)
		if bulk || strings.Contains(body, `"bad"`) {
			return chAnswer(400, 72, `Cannot parse input: expected number, got "bad" (CANNOT_PARSE_NUMBER)`), nil
		}
		return okAnswer(), nil
	}}
	w, pub, _, wait := newTestWorker(rt)

	good := newIngestMsg(t, "events", "", map[string]any{"n": 1})
	bad := newIngestMsg(t, "events", "", map[string]any{"n": "bad"})
	flush(context.Background(), w, "events", parseAll(t, w, good, bad))
	wait()

	assert.Equal(t, int32(3), rt.Hits(), "bulk + one isolated try per row")
	assert.True(t, good.DoubleAcked.Load())
	assert.False(t, good.Naked.Load())
	assert.True(t, bad.DoubleAcked.Load(), "parked, then acked")
	assert.False(t, bad.Naked.Load(), "a rejected row is not retried")
	published := pub.Published()
	require.Len(t, published, 1)
	assert.Contains(t, published[0].Headers.Get("X-DLQ-Error"), "Code: 72")
}

// TestFlushTable_SplittableBatch_InsertsRowByRow: a batch refused for its size
// alone — too many partitions for one INSERT, the memory limit — is split, and
// every row inserts. Nothing is handed back, nothing is parked, and no backoff
// opens.
func TestFlushTable_SplittableBatch_InsertsRowByRow(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		code int
		text string
	}{
		{"TOO_MANY_PARTS", 252, "Too many partitions for single INSERT block (more than 100)"},
		{"MEMORY_LIMIT_EXCEEDED", 241, "Memory limit (total) exceeded"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
				if bulk, _ := isBulk(req); bulk {
					return chAnswer(500, tt.code, tt.text), nil
				}
				return okAnswer(), nil
			}}
			w, pub, _, wait := newTestWorker(rt)

			msgs := []*testutil.MockMessage{
				newIngestMsg(t, "events", "", map[string]any{"id": 1}),
				newIngestMsg(t, "events", "", map[string]any{"id": 2}),
				newIngestMsg(t, "events", "", map[string]any{"id": 3}),
			}
			flush(context.Background(), w, "events", parseAll(t, w, msgs...))
			wait()

			assert.Equal(t, int32(4), rt.Hits(), "bulk + one insert per row")
			assert.Empty(t, pub.Published())
			for i, m := range msgs {
				assert.True(t, m.DoubleAcked.Load(), "row %d inserted", i)
				assert.False(t, m.Naked.Load(), "row %d is not handed back", i)
			}
			assert.Zero(t, w.backoffs.open.Load(), "a batch that split cleanly opens no backoff")
		})
	}
}

// TestFlushTable_SplittableLoneRow_Retried: a one-row batch that fails a
// splittable way has nothing left to split, so it is retried after a backoff.
func TestFlushTable_SplittableLoneRow_Retried(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		return chAnswer(500, 252, "Too many parts"), nil
	}}
	w, pub, _, wait := newTestWorker(rt)

	m := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	flush(context.Background(), w, "events", parseAll(t, w, m))
	wait()

	assert.Equal(t, int32(1), rt.Hits(), "a lone row is not split again")
	assert.Empty(t, pub.Published())
	assert.False(t, m.DoubleAcked.Load())
	assert.True(t, m.Naked.Load())
	assert.Positive(t, m.NakDelay.Load())
}

// TestFlushTable_ClickHouseDownMidIsolation_StopsAndRetries: the bulk insert
// is rejected, isolation starts, then ClickHouse goes away. The row already
// inserted stays acked, the rejected one before the outage stays parked, and
// the row the outage hit — plus every row after it, never tried — goes back
// for redelivery rather than to the DLQ.
func TestFlushTable_ClickHouseDownMidIsolation_StopsAndRetries(t *testing.T) {
	t.Parallel()
	var singles atomic.Int32
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if bulk, _ := isBulk(req); bulk {
			return chAnswer(400, 117, "bulk rejected"), nil
		}
		switch singles.Add(1) {
		case 1:
			return okAnswer(), nil
		case 2:
			return chAnswer(400, 117, "this row is bad"), nil
		default:
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
	}}
	w, pub, _, wait := newTestWorker(rt)

	inserted := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	rejected := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	hitByOutage := newIngestMsg(t, "events", "", map[string]any{"id": 3})
	neverTried := newIngestMsg(t, "events", "", map[string]any{"id": 4})
	flush(context.Background(), w, "events", parseAll(t, w, inserted, rejected, hitByOutage, neverTried))
	wait()

	assert.Equal(t, int32(4), rt.Hits(), "bulk + three singles; isolation stops at the outage")
	assert.True(t, inserted.DoubleAcked.Load())
	assert.True(t, rejected.DoubleAcked.Load())
	require.Len(t, pub.Published(), 1, "only the row ClickHouse rejected is parked")
	for _, m := range []*testutil.MockMessage{hitByOutage, neverTried} {
		assert.False(t, m.DoubleAcked.Load(), "an unjudged row stays in the queue")
		assert.True(t, m.Naked.Load())
		assert.Positive(t, m.NakDelay.Load())
	}
}

// TestFlushTable_OutageStopsLaterColumnGroups: a batch split by column list
// stops at the first group ClickHouse cannot take; the later group is handed
// back untried.
func TestFlushTable_OutageStopsLaterColumnGroups(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		return chAnswer(500, 209, "Timeout exceeded while reading from socket"), nil
	}}
	w, pub, _, wait := newTestWorker(rt)
	narrow := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id"}, map[string]any{"id": 1}),
	}
	wide := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id", "v"}, map[string]any{"id": 2, "v": "x"}),
	}
	flush(context.Background(), w, "events", parseAll(t, w, narrow, wide))
	wait()

	assert.Equal(t, int32(1), rt.Hits(), "the second column group is not tried against a down ClickHouse")
	assert.Empty(t, pub.Published())
	assert.True(t, narrow.Naked.Load())
	assert.True(t, wide.Naked.Load())
}

// TestFlushTable_PoolBacksOffTogether: once one table meets a down ClickHouse,
// another table on the same pool is turned away without a request until the
// backoff elapses; then one probe goes, and its success reopens the pool.
func TestFlushTable_PoolBacksOffTogether(t *testing.T) {
	t.Parallel()
	var down atomic.Bool
	down.Store(true)
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		if down.Load() {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
		return okAnswer(), nil
	}}
	w, pub, _, wait := newTestWorker(rt)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }

	a := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	flush(context.Background(), w, "events", parseAll(t, w, a))
	require.Equal(t, int32(1), rt.Hits())
	require.True(t, a.Naked.Load())

	// Another table on the same pool, inside the backoff: no request at all.
	b := newIngestMsg(t, "clicks", "", map[string]any{"id": 2})
	flush(context.Background(), w, "clicks", parseAll(t, w, b))
	assert.Equal(t, int32(1), rt.Hits(), "a backing-off pool is not asked again")
	assert.True(t, b.Naked.Load())
	assert.Positive(t, b.NakDelay.Load())

	// The backoff elapses and ClickHouse is back: the next flush probes,
	// succeeds, and the pool is open again for everyone.
	clock = clock.Add(testCap)
	down.Store(false)
	c := newIngestMsg(t, "clicks", "", map[string]any{"id": 3})
	flush(context.Background(), w, "clicks", parseAll(t, w, c))
	d := newIngestMsg(t, "events", "", map[string]any{"id": 4})
	flush(context.Background(), w, "events", parseAll(t, w, d))
	wait()

	assert.Equal(t, int32(3), rt.Hits())
	assert.True(t, c.DoubleAcked.Load())
	assert.True(t, d.DoubleAcked.Load())
	assert.Empty(t, pub.Published())
}

// TestFlushTable_OtherPoolUnaffected: a pool's backoff is its own; a tenant on
// another ClickHouse keeps inserting.
func TestFlushTable_OtherPoolUnaffected(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "down:8123" {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
		return okAnswer(), nil
	}}
	w, _, _, wait := newTestWorker(rt)
	w.target = func(id tenant.ID) chconn.Target {
		if id == "down" {
			return chconn.Target{URL: "http://down:8123", Username: "u", Database: "d"}
		}
		return chconn.Target{URL: "http://up:8123", Username: "u", Database: "d"}
	}
	onDown := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: "down", Table: "events"}, MsgData: makeEnvelope(t, "events", "", map[string]any{"id": 1})}
	onUp := &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: "up", Table: "events"}, MsgData: makeEnvelope(t, "events", "", map[string]any{"id": 2})}

	flush(context.Background(), w, "events", parseAll(t, w, onDown))
	flush(context.Background(), w, "events", parseAll(t, w, onUp))
	wait()

	assert.True(t, onDown.Naked.Load())
	assert.True(t, onUp.DoubleAcked.Load())
}

// TestTableBatcher_Add_HandsRowsBackWhileThePoolBacksOff: during a backoff the
// batcher holds nothing — a row that arrives is handed straight back to the
// MQ, so an outage's backlog waits in the queue rather than in the worker —
// and once the window elapses rows batch again, for the probe to carry.
func TestTableBatcher_Add_HandsRowsBackWhileThePoolBacksOff(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	wait, _, _ := w.backoffs.forTarget(w.target(tenant.Default)).fail(clock, testCap)

	early := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, early)[0])
	assert.Empty(t, b.batch, "nothing is buffered for a pool that is backing off")
	assert.True(t, early.Naked.Load())
	assert.Positive(t, early.NakDelay.Load())

	clock = clock.Add(wait)
	late := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	b.add(context.Background(), parseAll(t, w, late)[0])
	assert.Len(t, b.batch, 1, "after the window rows batch again")
	assert.False(t, late.Naked.Load())
}

// TestTableBatcher_Add_ResolvesNoTargetWhileNothingBacksOff: the per-row
// backoff check is one atomic load while no pool or table has failed — the
// target, which formats a URL, is resolved only once some backoff is open.
func TestTableBatcher_Add_ResolvesNoTargetWhileNothingBacksOff(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	var resolved atomic.Int32
	target := w.target
	w.target = func(id tenant.ID) chconn.Target { resolved.Add(1); return target(id) }

	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 1}))[0])
	assert.Zero(t, resolved.Load(), "no target is resolved while every backoff is closed")

	w.backoffs.forTable(target(tenant.Default), "other").fail(w.clock(), testCap)
	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 2}))[0])
	assert.Equal(t, int32(1), resolved.Load(), "an open backoff anywhere makes the check resolve the target")
	assert.Len(t, b.batch, 2, "another table's backoff does not hold this one's rows")
}

// TestFlushTable_ReadOnlyTable_BacksOffAlone: a table ClickHouse reports as
// read-only backs off on its own. Its healthy neighbour on the same pool keeps
// inserting, and that neighbour's success does not reopen the read-only table.
// Before, the two shared one breaker, which flapped open/closed on every flush.
func TestFlushTable_ReadOnlyTable_BacksOffAlone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		code int
	}{
		{"TABLE_IS_PERMANENTLY_READ_ONLY", 774},
		{"ACCESS_DENIED on one table", 497},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tableBacksOffAlone(t, tc.code)
		})
	}
}

func tableBacksOffAlone(t *testing.T, code int) {
	t.Helper()
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("param_target_table") == "ro" {
			return chAnswer(500, code, "this table cannot take inserts"), nil
		}
		return okAnswer(), nil
	}}
	w, pub, _, wait := newTestWorker(rt)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }

	ro := newIngestMsg(t, "ro", "", map[string]any{"id": 1})
	flush(context.Background(), w, "ro", parseAll(t, w, ro))
	require.True(t, ro.Naked.Load())
	require.Equal(t, int32(1), rt.Hits())

	healthy := newIngestMsg(t, "ok", "", map[string]any{"id": 2})
	flush(context.Background(), w, "ok", parseAll(t, w, healthy))
	wait()
	assert.True(t, healthy.DoubleAcked.Load(), "a read-only neighbour does not hold back the pool")
	assert.Equal(t, int32(2), rt.Hits())

	again := newIngestMsg(t, "ro", "", map[string]any{"id": 3})
	flush(context.Background(), w, "ro", parseAll(t, w, again))
	assert.Equal(t, int32(2), rt.Hits(), "the healthy table's success did not reopen the read-only one")
	assert.True(t, again.Naked.Load())
	assert.Empty(t, pub.Published())
}

// TestTableBatcher_Add_HandsRowsBackWhileTheProbeIsOut: once the window has
// elapsed and one flush is probing, arriving rows are still handed back, with
// a floored delay, rather than batched for a flush that would bounce them.
func TestTableBatcher_Add_HandsRowsBackWhileTheProbeIsOut(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	pool := w.backoffs.forTarget(w.target(tenant.Default))
	wait, _, _ := pool.fail(clock, testCap)
	clock = clock.Add(wait)
	_, ok := pool.allow(clock, testCap)
	require.True(t, ok, "the probe is claimed")

	m := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, m)[0])
	assert.Empty(t, b.batch)
	assert.True(t, m.Naked.Load())
	assert.GreaterOrEqual(t, time.Duration(m.NakDelay.Load()), retryBase/2)
}

// The worker folds each tenant's cap into the backoff of a pool tenants
// share (backoff.adopt) at every path a row or flush meets it: a row
// arriving under a window another tenant opened with a larger cap — into an
// empty batch, or one in progress, whose own limits carry the cap — is
// handed back for at most its own tenant's cap, and so is a batch whose
// flush asks to try under that window, whether the pool's backoff or its
// table's own holds it.
func TestTableBatcher_HandsRowsBackUnderTheTenantsOwnCap(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	own := Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, RetryBackoffMax: 5 * time.Second}
	w.limits = limitsOf(own)
	ctx := context.Background()
	tgt := w.target(tenant.Default)
	pool, table := w.backoffs.forTarget(tgt), w.backoffs.forTable(tgt, "events")
	openUnder2m := func(bo *backoff) { // another tenant's 2m cap: a window of a minute or more
		for range 10 {
			wait, _, _ := bo.fail(clock, 2*time.Minute)
			clock = clock.Add(wait)
		}
		wait, _, _ := bo.fail(clock, 2*time.Minute)
		require.GreaterOrEqual(t, wait, time.Minute)
	}
	row := func(id int) (*testutil.MockMessage, parsedMsg) {
		m := newIngestMsg(t, "events", "", map[string]any{"id": id})
		return m, parseAll(t, w, m)[0]
	}
	handedBackUnderOwnCap := func(m *testutil.MockMessage, what string) {
		t.Helper()
		require.True(t, m.Naked.Load(), what+": handed back")
		delay := time.Duration(m.NakDelay.Load())
		assert.GreaterOrEqual(t, delay, own.RetryBackoffMax, what)
		assert.Less(t, delay, own.RetryBackoffMax+retryBase, what+": at most its own cap, plus the spread")
	}

	openUnder2m(pool)
	m, pm := row(1)
	b.add(ctx, pm)
	assert.Empty(t, b.batch)
	handedBackUnderOwnCap(m, "a row into an empty batch")
	pool.succeed(clock)

	_, pm = row(2)
	b.add(ctx, pm)
	require.Len(t, b.batch, 1)
	openUnder2m(pool)
	m, pm = row(3)
	b.add(ctx, pm)
	assert.Len(t, b.batch, 1)
	handedBackUnderOwnCap(m, "a row into a batch in progress")
	pool.succeed(clock)

	openUnder2m(pool)
	m, pm = row(4)
	w.flushTable(ctx, "events", []parsedMsg{pm}, own, true, w.clock(), triggerSize, false)
	handedBackUnderOwnCap(m, "a flush under the pool's window")
	pool.succeed(clock)

	openUnder2m(table)
	m, pm = row(5)
	w.flushTable(ctx, "events", []parsedMsg{pm}, own, true, w.clock(), triggerSize, false)
	handedBackUnderOwnCap(m, "a flush under the table's own window")
	table.succeed(clock)

	openUnder2m(table)
	m, pm = row(6)
	b.add(ctx, pm)
	assert.Len(t, b.batch, 1)
	handedBackUnderOwnCap(m, "a row under the table's own window")
}

// A tenant's failing flushes escalate up to its own retry_backoff_max, and
// never past it: each flush probes once its window has elapsed, and the
// delays settle within half the cap and the cap.
func TestFlushTable_EscalatesToTheTenantsCap(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	}}
	w, _, _, _ := newTestWorker(rt)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	own := Limits{RetryBackoffMax: 4 * time.Second}
	w.limits = limitsOf(own)
	var delays []time.Duration
	for i := range 8 {
		m := newIngestMsg(t, "events", "", map[string]any{"id": i})
		w.flushTable(context.Background(), "events", parseAll(t, w, m), own, true, w.clock(), triggerSize, false)
		require.True(t, m.Naked.Load())
		d := time.Duration(m.NakDelay.Load())
		delays = append(delays, d)
		clock = clock.Add(d)
	}
	require.Equal(t, int32(8), rt.Hits(), "each flush probed once its window elapsed: %v", delays)
	for _, d := range delays[4:] { // half of 1s, 2s, 4s, then the cap: 4s halved and spread
		assert.GreaterOrEqual(t, d, own.RetryBackoffMax/2, "escalated to the cap: %v", delays)
		assert.Less(t, d, own.RetryBackoffMax, "never past the tenant's cap: %v", delays)
	}
}

// A served tenant with no limits adopted (its rows go back to the queue as
// unconfigured) brings no cap to a backoff another tenant's flush opened on
// the pool they share: its rows do not cut that window, so the other
// tenant's next flush is still turned away.
func TestTableBatcher_Add_AnUnconfiguredTenantDoesNotCutTheWindow(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	configured := Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, InsertTimeout: time.Second, RetryBackoffMax: 2 * time.Minute}
	w.limits = func(id tenant.ID) (Limits, bool) {
		if id == tenant.Default {
			return Limits{}, false // served, on the shared target, no limits adopted
		}
		return configured, true
	}
	pool := w.backoffs.forTarget(w.target(tenant.Default))
	for range 10 { // the configured tenant's 2m cap: a window of a minute or more
		wait, _, _ := pool.fail(clock, configured.RetryBackoffMax)
		clock = clock.Add(wait)
	}
	wait, _, _ := pool.fail(clock, configured.RetryBackoffMax)
	require.GreaterOrEqual(t, wait, time.Minute)

	m := newIngestMsg(t, "events", "", map[string]any{"id": 1}) // the unconfigured tenant's
	b.add(context.Background(), parseAll(t, w, m)[0])
	require.True(t, m.Naked.Load(), "handed back")

	clock = clock.Add(2 * time.Second)
	_, ok := pool.allow(clock, configured.RetryBackoffMax)
	assert.False(t, ok, "the configured tenant's window was not cut to the floor")
}

// scriptedConsumer hands the worker's handler to the test and records, in
// order, what became of each row and when the consumer was stopped.
type scriptedConsumer struct {
	mu      sync.Mutex
	handler func(*mq.Message)
	events  []string
}

func (c *scriptedConsumer) Consume(h func(*mq.Message), _ int) (func(), <-chan error, error) {
	c.mu.Lock()
	c.handler = h
	c.mu.Unlock()
	return func() { c.record("stop") }, make(chan error), nil
}

func (c *scriptedConsumer) record(e string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, e)
}

func (c *scriptedConsumer) log() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

func (c *scriptedConsumer) deliver(t *testing.T, id string) {
	t.Helper()
	msg := mq.NewMessage(context.Background(), mq.Topic{Tenant: tenant.Default, Table: "events"},
		makeEnvelope(t, "events", "", map[string]any{"id": id}), time.Now(),
		func(context.Context) error { c.record("ack " + id); return nil },
		func() error { c.record("ack " + id); return nil },
		func() error { c.record("nak " + id); return nil })
	c.mu.Lock()
	h := c.handler
	c.mu.Unlock()
	h(msg)
}

// haltingConsumer is a scriptedConsumer that halts ahead of its stop, and
// delivers one more row while halting, as a fetch in flight would.
type haltingConsumer struct {
	*scriptedConsumer
	t *testing.T
}

func (c haltingConsumer) Halt() {
	c.record("halt")
	c.deliver(c.t, "late")
}

// scriptedWorker runs a worker over cons whose ClickHouse records each
// insert on cons and then waits for gate, if set, and whose queue records
// each batch it is given for the replay history.
func scriptedWorker(t *testing.T, cons mq.Consumer, rec func(string), gate func()) (cancel func(), done <-chan struct{}) {
	t.Helper()
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec(fmt.Sprintf("insert %d", strings.Count(string(body), "\n")))
		if gate != nil {
			gate()
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ch.Close)
	w := &IngestWorker{
		queue:   &testutil.MockPublisher{OnRecord: func(msgs []*mq.Message) { rec(fmt.Sprintf("record %d", len(msgs))) }},
		clients: chconn.NewHTTPClients(ingestHTTPClient),
		cache:   &testutil.MockCache{},
		target:  func(tenant.ID) chconn.Target { return chconn.Target{URL: ch.URL, Database: "db"} },
		// Flushed only at the stop.
		limits:   limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour}),
		consumer: ConsumerSettings{}.withDefaults(),
	}
	ctx, stop := context.WithCancel(context.Background())
	finished := make(chan struct{})
	w.wg.Add(1)
	go func() { w.dispatchLoop(ctx, cons); w.wg.Done(); close(finished) }()
	t.Cleanup(func() { stop(); <-finished })
	return stop, finished
}

// Stopping halts the consumer before the final flush, writes what it still
// delivered while halting, records the written rows for replay before it acks
// any of them, and stops it — giving its units up — only after.
func TestIngestWorker_StopHaltsBeforeTheFlushAndStopsAfter(t *testing.T) {
	t.Parallel()
	cons := haltingConsumer{scriptedConsumer: &scriptedConsumer{}, t: t}
	cancel, done := scriptedWorker(t, cons, cons.record, nil)
	require.Eventually(t, func() bool { cons.mu.Lock(); defer cons.mu.Unlock(); return cons.handler != nil }, 5*time.Second, time.Millisecond)
	cons.deliver(t, "a")
	cons.deliver(t, "b")
	cancel()
	<-done
	log := cons.log()
	require.Len(t, log, 7, "%v", log)
	require.Equal(t, "halt", log[0], "%v", log)
	assert.Equal(t, "insert 3", log[1], "the row delivered while halting is written with the rest: %v", log)
	assert.Equal(t, "record 3", log[2], "a row is in the history before the queue lets it go: %v", log)
	assert.ElementsMatch(t, []string{"ack a", "ack b", "ack late"}, log[3:6])
	assert.Equal(t, []string{"stop"}, log[6:], "stopped only after the flush: %v", log)
}

// A consumer that cannot halt may still deliver while the worker flushes:
// those rows are NAKed, in the order they arrived, before its stop.
func TestIngestWorker_StopNaksWhatArrivesAfterItStopsReading(t *testing.T) {
	t.Parallel()
	cons := &scriptedConsumer{}
	flushing, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cancel, done := scriptedWorker(t, cons, cons.record, func() { once.Do(func() { close(flushing) }); <-release })
	require.Eventually(t, func() bool { cons.mu.Lock(); defer cons.mu.Unlock(); return cons.handler != nil }, 5*time.Second, time.Millisecond)
	cons.deliver(t, "a")
	cancel()
	<-flushing
	for _, id := range []string{"x", "y", "z"} {
		cons.deliver(t, id)
	}
	close(release)
	<-done
	assert.Equal(t, []string{"insert 1", "record 1", "ack a", "nak x", "nak y", "nak z", "stop"}, cons.log())
}

// The flush stops writing a margin ahead of its batch's ack wait: a tenth of
// the ack wait, never more than five seconds, plus the five seconds the
// history write between a batch's INSERT and its acks may take.
func TestFlushDeadline(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ ackWait, margin time.Duration }{
		{60 * time.Second, 10 * time.Second},
		{50 * time.Second, 10 * time.Second},
		{10 * time.Second, 6 * time.Second},
		{2 * time.Second, 5200 * time.Millisecond},
		{10 * time.Minute, 10 * time.Second},
	} {
		assert.Equal(t, tt.margin, FlushMargin(tt.ackWait), "ack wait %s", tt.ackWait)
		assert.Equal(t, min(tt.ackWait/10, 5*time.Second), tt.margin-mq.RecordTimeout, "ack wait %s", tt.ackWait)
		w := &IngestWorker{consumer: ConsumerSettings{AckWait: tt.ackWait}}
		started := time.Unix(1_000, 0)
		assert.Equal(t, started.Add(tt.ackWait-tt.margin), w.flushDeadline(started), "ack wait %s", tt.ackWait)
	}
}

// deadlineWorker is a test worker on a clock the test moves, with a 30s
// insert timeout against a 65s ack wait: a batch's flush stops writing 55s
// after its first row, the margin being 10s.
func deadlineWorker(t *testing.T, rt http.RoundTripper) (w *IngestWorker, pub *testutil.MockPublisher, lim Limits, clock *time.Time, wait func()) {
	t.Helper()
	w, pub, _, wait = newTestWorker(rt)
	now := time.Unix(1_000, 0)
	w.now = func() time.Time { return now }
	lim = Limits{InsertTimeout: 30 * time.Second, RetryBackoffMax: testCap}
	w.limits = limitsOf(lim)
	w.consumer.AckWait = 65 * time.Second
	require.Equal(t, 55*time.Second, w.flushDeadline(now).Sub(now))
	return w, pub, lim, &now, wait
}

// handedBackUnwritten asserts m went back to the queue at once, unacked and
// not dead-lettered, and that no backoff opened for it.
func handedBackUnwritten(t *testing.T, w *IngestWorker, what string, msgs ...*testutil.MockMessage) {
	t.Helper()
	for _, m := range msgs {
		assert.True(t, m.Naked.Load(), what+": handed back")
		assert.Zero(t, m.NakDelay.Load(), what+": at once, since nothing failed")
		assert.False(t, m.DoubleAcked.Load(), what)
	}
	target := w.target(tenant.Default)
	for _, bo := range []*backoff{w.backoffs.forTarget(target), w.backoffs.forTable(target, "events")} {
		_, open := bo.waiting(w.clock(), testCap)
		assert.False(t, open, what+": running out of time is not an outage")
		_, ok := bo.allow(w.clock(), testCap)
		assert.True(t, ok, what+": no probe is left out")
	}
}

// A batch that reaches its flush with its ack wait nearly out — it waited
// behind the table's previous flush — is not written: an INSERT begun now
// could still be running when the queue redelivers the rows.
func TestFlushTable_ABatchOutOfTimeIsHandedBackUnwritten(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	w, pub, lim, clock, wait := deadlineWorker(t, rt)
	a, b := newIngestMsg(t, "events", "", map[string]any{"id": 1}), newIngestMsg(t, "events", "", map[string]any{"id": 2})
	w.flushTable(context.Background(), "events", parseAll(t, w, a, b), lim, true, clock.Add(-55*time.Second), triggerTimer, true)
	wait()

	assert.Zero(t, rt.Hits(), "no INSERT is sent")
	assert.Empty(t, pub.Published())
	handedBackUnwritten(t, w, "a batch out of time", a, b)

	// One second earlier there is a second left, and the batch is written.
	c := newIngestMsg(t, "events", "", map[string]any{"id": 3})
	w.flushTable(context.Background(), "events", parseAll(t, w, c), lim, true, clock.Add(-54*time.Second), triggerTimer, true)
	wait()
	assert.Equal(t, int32(1), rt.Hits())
	assert.True(t, c.DoubleAcked.Load())
}

// Each INSERT of a flush runs under the tenant's insert timeout, or under
// what is left of the batch's ack wait when that is less.
func TestFlushTable_AnInsertGetsTheTimeLeft(t *testing.T) {
	t.Parallel()
	var left []time.Duration
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		by, ok := req.Context().Deadline()
		if !ok {
			return nil, errors.New("the INSERT has no deadline")
		}
		left = append(left, time.Until(by))
		return okAnswer(), nil
	}}
	w, _, lim, clock, wait := deadlineWorker(t, rt)
	for _, age := range []time.Duration{0, 30 * time.Second, 50 * time.Second} {
		m := newIngestMsg(t, "events", "", map[string]any{"id": 1})
		w.flushTable(context.Background(), "events", parseAll(t, w, m), lim, true, clock.Add(-age), triggerTimer, false)
		wait()
		require.True(t, m.DoubleAcked.Load())
	}
	require.Len(t, left, 3)
	assert.InDelta(t, 30*time.Second, left[0], float64(2*time.Second), "a fresh batch: the tenant's timeout")
	assert.InDelta(t, 25*time.Second, left[1], float64(2*time.Second), "30s old: the 25s left of 55s")
	assert.InDelta(t, 5*time.Second, left[2], float64(2*time.Second), "50s old: the 5s left")
}

// A flush of several column lists stops at the deadline: the lists already
// written are acked, and the ones it has not reached go back unwritten.
func TestFlushTable_DeadlineStopsLaterColumnGroups(t *testing.T) {
	t.Parallel()
	var w *IngestWorker
	var clock *time.Time
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		*clock = clock.Add(56 * time.Second) // the first INSERT used the batch's time
		return okAnswer(), nil
	}}
	w, pub, lim, clock, wait := deadlineWorker(t, rt)
	narrow := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id"}, map[string]any{"id": 1}),
	}
	wide := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id", "v"}, map[string]any{"id": 2, "v": "x"}),
	}
	w.flushTable(context.Background(), "events", parseAll(t, w, narrow, wide), lim, true, *clock, triggerSize, false)
	wait()

	assert.Equal(t, int32(1), rt.Hits(), "the second column list is not started")
	assert.True(t, narrow.DoubleAcked.Load(), "the list already written is acked")
	assert.Empty(t, pub.Published())
	handedBackUnwritten(t, w, "the column list not reached", wide)
}

// Row-by-row isolation inherits the flush's deadline: it stops there, and the
// rows it has not judged go back unwritten, none of them dead-lettered.
func TestFlushTable_DeadlineStopsIsolation(t *testing.T) {
	t.Parallel()
	var clock *time.Time
	var singles atomic.Int32
	rt := &testutil.MockRoundTripper{Fn: func(req *http.Request) (*http.Response, error) {
		if bulk, _ := isBulk(req); bulk {
			return chAnswer(400, 117, "bulk rejected"), nil
		}
		if singles.Add(1) == 2 {
			*clock = clock.Add(56 * time.Second)
			return chAnswer(400, 117, "this row is bad"), nil
		}
		return okAnswer(), nil
	}}
	w, pub, lim, clock, wait := deadlineWorker(t, rt)
	inserted := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	rejected := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	notReached := newIngestMsg(t, "events", "", map[string]any{"id": 3})
	neither := newIngestMsg(t, "events", "", map[string]any{"id": 4})
	w.flushTable(context.Background(), "events", parseAll(t, w, inserted, rejected, notReached, neither), lim, true, *clock, triggerSize, false)
	wait()

	assert.Equal(t, int32(3), rt.Hits(), "the bulk INSERT and two rows; isolation stops at the deadline")
	assert.True(t, inserted.DoubleAcked.Load())
	assert.True(t, rejected.DoubleAcked.Load(), "a row judged before the deadline is settled")
	require.Len(t, pub.Published(), 1, "only the row ClickHouse rejected is parked")
	handedBackUnwritten(t, w, "a row isolation had not reached", notReached, neither)
}

// An INSERT cut short to the time left that times out at the deadline was
// stopped by the flush, not by ClickHouse: its rows go back at once and no
// backoff opens. The same timeout with the tenant's whole insert timeout
// spent is an outage.
func TestFlushTable_ACutInsertThatTimesOutOpensNoBackoff(t *testing.T) {
	t.Parallel()
	var clock *time.Time
	var spent time.Duration
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		*clock = clock.Add(spent)
		return nil, context.DeadlineExceeded
	}}
	w, pub, lim, clock, wait := deadlineWorker(t, rt)

	spent = 5 * time.Second
	cut := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	w.flushTable(context.Background(), "events", parseAll(t, w, cut), lim, true, clock.Add(-50*time.Second), triggerTimer, true)
	wait()
	assert.Equal(t, int32(1), rt.Hits())
	assert.Empty(t, pub.Published())
	handedBackUnwritten(t, w, "an INSERT the flush cut short", cut)

	spent = 30 * time.Second
	whole := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	w.flushTable(context.Background(), "events", parseAll(t, w, whole), lim, true, *clock, triggerSize, false)
	wait()
	require.True(t, whole.Naked.Load())
	assert.Positive(t, whole.NakDelay.Load(), "the tenant's whole timeout spent: an outage, retried with backoff")
	_, open := w.backoffs.forTarget(w.target(tenant.Default)).waiting(w.clock(), testCap)
	assert.True(t, open)
}

// The batcher counts a batch's deadline from its first row, whenever its
// later rows arrive and however long it then waits for its flush.
func TestTableBatcher_TheDeadlineCountsFromTheFirstRow(t *testing.T) {
	t.Parallel()
	b, w, wait := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	ctx := context.Background()
	row := func(id int) parsedMsg {
		return parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": id}))[0]
	}

	b.add(ctx, row(1))
	first := clock
	clock = clock.Add(3 * time.Second)
	b.add(ctx, row(2))
	assert.Equal(t, first, b.started, "a later row does not move it")

	b.add(ctx, row(3)) // the byte target: the batch leaves
	<-b.flushing
	b.onFlushDone(ctx)
	wait()
	clock = clock.Add(time.Minute)
	b.add(ctx, row(4))
	assert.Equal(t, clock, b.started, "the next batch counts from its own first row")
}

// Both backoffs are shared with flushes that run beside this one: a pool's by
// its tables, and a table's by the tenants on one ClickHouse tuple that have
// a table of that name. A flush let through while a backoff was closed holds
// no probe, so when it runs out of time it must not hand back the probe of
// another flush that opened the backoff meanwhile.
func TestFlushTable_ADeadlineLeavesAnotherFlushsProbeOut(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name   string
		shared func(w *IngestWorker) *backoff
	}{
		{"the pool's, shared by its tables", func(w *IngestWorker) *backoff { return w.backoffs.forTarget(w.target(tenant.Default)) }},
		{"the table's, shared by tenants on one ClickHouse", func(w *IngestWorker) *backoff {
			return w.backoffs.forTable(w.target(tenant.Default), "events")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			aDeadlineLeavesAnotherFlushsProbeOut(t, tt.shared)
		})
	}
}

func aDeadlineLeavesAnotherFlushsProbeOut(t *testing.T, shared func(*IngestWorker) *backoff) {
	t.Helper()
	var w *IngestWorker
	var clock *time.Time
	var pool *backoff
	rt := &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		// While this flush's first INSERT runs, another flush fails, and
		// once that window is over a third takes the probe.
		wait, _, _ := pool.fail(*clock, testCap)
		*clock = clock.Add(wait + retryBase)
		_, ok, probe := pool.allowProbe(*clock, testCap)
		if !ok || probe == 0 {
			return nil, errors.New("the other flush was not given the probe")
		}
		*clock = clock.Add(56 * time.Second) // and this flush's time is out
		return okAnswer(), nil
	}}
	w, _, lim, clock, wait := deadlineWorker(t, rt)
	pool = shared(w)
	narrow := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id"}, map[string]any{"id": 1}),
	}
	wide := &testutil.MockMessage{
		MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
		MsgData:  makeEnvelopeCols(t, "events", "", []string{"id", "v"}, map[string]any{"id": 2, "v": "x"}),
	}
	w.flushTable(context.Background(), "events", parseAll(t, w, narrow, wide), lim, true, *clock, triggerSize, false)
	wait()

	require.True(t, narrow.DoubleAcked.Load())
	require.True(t, wide.Naked.Load(), "the column list not reached is handed back")
	assert.Zero(t, wide.NakDelay.Load())
	_, ok := pool.allow(*clock, testCap)
	assert.False(t, ok, "the other flush's probe is still out: no second one is given")
}

// receivedMsg is a parsed row whose message says when this process received
// it from the queue.
func receivedMsg(t *testing.T, w *IngestWorker, id int, at time.Time) parsedMsg {
	t.Helper()
	nop := func() error { return nil }
	m := mq.NewMessage(context.Background(), mq.Topic{Tenant: tenant.Default, Table: "events"},
		makeEnvelope(t, "events", "", map[string]any{"id": id}), at, func(context.Context) error { return nil }, nop, nop)
	pm, ok := w.parseMsg(context.Background(), m)
	require.True(t, ok)
	return pm
}

// A row's ack wait started when the queue delivered it, not when the batcher
// took it: the deadline counts from when this process received the batch's
// oldest row, so the time a row waited inside the worker is not time the
// flush still has.
func TestTableBatcher_TheDeadlineCountsFromTheOldestRowsReceipt(t *testing.T) {
	t.Parallel()
	b, w, _ := newTestBatcher(t, okRoundTripper())
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	ctx := context.Background()

	b.add(ctx, receivedMsg(t, w, 1, clock.Add(-4*time.Second)))
	assert.Equal(t, clock.Add(-4*time.Second), b.started, "the row waited 4s in the worker before the batcher took it")
	b.add(ctx, receivedMsg(t, w, 2, clock.Add(-9*time.Second)))
	assert.Equal(t, clock.Add(-9*time.Second), b.started, "a row received earlier reaches the batch later: the deadline is the oldest row's")
}

// A row that waited in the worker past its flush's deadline starts a batch
// that is already out of time: it is handed back, not written under an ack
// wait the queue has nearly run out.
func TestTableBatcher_ARowHeldPastTheDeadlineIsHandedBack(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	var naked atomic.Int32
	nak := func() error { naked.Add(1); return nil }
	old := clock.Add(-56 * time.Second)
	ctx := context.Background()
	for id := range 3 { // the third reaches the byte target, and the batch flushes
		m := mq.NewMessage(ctx, mq.Topic{Tenant: tenant.Default, Table: "events"},
			makeEnvelope(t, "events", "", map[string]any{"id": id + 1}), old, func(context.Context) error { return nil }, nak, nak)
		pm, ok := w.parseMsg(ctx, m)
		require.True(t, ok)
		b.add(ctx, pm)
	}
	<-b.flushing
	wait()
	assert.Zero(t, rt.Hits(), "no INSERT is sent")
	assert.Equal(t, int32(3), naked.Load(), "every row goes back to the queue")
}

// TestFlushTable_InsertsTheSourceText: a cell the envelope carries a source for
// goes to ClickHouse as the client wrote it, and rows with and without one
// share an INSERT.
func TestFlushTable_InsertsTheSourceText(t *testing.T) {
	t.Parallel()
	rt := &testutil.MockRoundTripper{}
	w, _, _, wait := newTestWorker(rt)
	message := func(row, source string) *testutil.MockMessage {
		return &testutil.MockMessage{
			MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
			MsgData:  []byte(`{"table_name":"events","scope":"","received_timestamp":"t","format":"JSONCompactEachRow","columns":["id","v"],"row":` + row + source + `}`),
		}
	}
	flush(context.Background(), w, "events", parseAll(t, w, message(`[1,20]`, `,"source":{"v":20.0}`), message(`[2,20]`, ``)))
	wait()

	captured := rt.Captured()
	require.Len(t, captured, 1)
	assert.Equal(t, "[1,20.0]\n[2,20]\n", string(captured[0].Body))
}
