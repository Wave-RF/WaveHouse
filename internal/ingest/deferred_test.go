package ingest

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/coord"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deferredQueue is a queue's deferred side (mq.Deferrer) in memory: per table,
// the rows moved there, in order. A fetched row is out until it is acked,
// which removes it, or naked, which puts it back: at once, or for a delayed
// nak once the test calls due.
type deferredQueue struct {
	// fetchBy is the deadline the last fetch was given.
	fetchBy time.Time
	mu      sync.Mutex
	rows    map[mq.Topic][]*deferredRow
	// room is how many more rows Defer stores; negative is no limit. full is
	// the topics it stores none on.
	room int
	full map[mq.Topic]bool
	// deferErr fails every Defer, fetchErr every FetchDeferred.
	deferErr, fetchErr error
	fetches            int
	// nakErr fails every nak of a fetched row; naks counts them.
	nakErr error
	naks   atomic.Int32
	// looks counts the HasDeferred calls, which lookErr fails.
	looks   int
	lookErr error
}

type deferredRow struct {
	topic        mq.Topic
	data         []byte
	out, delayed bool
}

func newDeferredQueue() *deferredQueue {
	return &deferredQueue{rows: map[mq.Topic][]*deferredRow{}, room: -1}
}

func tableOf(t mq.Topic) mq.Topic { return mq.Topic{Tenant: t.Tenant, Table: t.Table} }

func (h *deferredQueue) Defer(_ context.Context, msgs []*mq.Message) ([]bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	stored := make([]bool, len(msgs))
	if h.deferErr != nil {
		return stored, h.deferErr
	}
	var err error
	for i, m := range msgs {
		topic := m.Topic()
		if h.room == 0 || h.full[topic] {
			err = mq.ErrQueueFull
			continue
		}
		h.room--
		stored[i] = true
		h.rows[tableOf(topic)] = append(h.rows[tableOf(topic)], &deferredRow{topic: topic, data: m.Data})
	}
	return stored, err
}

func (h *deferredQueue) FetchDeferred(ctx context.Context, table mq.Topic, limit int) ([]*mq.Message, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fetches++
	h.fetchBy, _ = ctx.Deadline()
	if h.fetchErr != nil {
		return nil, false, h.fetchErr
	}
	var msgs []*mq.Message
	for _, r := range h.rows[table] {
		if r.out || len(msgs) == limit {
			continue
		}
		r.out = true
		ack := func() error {
			h.mu.Lock()
			defer h.mu.Unlock()
			for i, have := range h.rows[table] {
				if have == r {
					h.rows[table] = append(h.rows[table][:i:i], h.rows[table][i+1:]...)
				}
			}
			return nil
		}
		msgs = append(msgs, mq.NewMessage(context.Background(), r.topic, r.data, time.Now(),
			func(context.Context) error { return ack() }, ack,
			func() error {
				h.naks.Add(1)
				if h.nakErr != nil {
					return h.nakErr
				}
				h.put(r, false)
				return nil
			},
			mq.WithNakDelay(func(d time.Duration) error { h.put(r, d > 0); return nil })))
	}
	return msgs, len(h.rows[table]) == 0, nil
}

// put takes a naked row back.
func (h *deferredQueue) put(r *deferredRow, delayed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	r.out, r.delayed = delayed, delayed
}

// due lets every row naked with a delay be fetched again.
func (h *deferredQueue) due() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, rows := range h.rows {
		for _, r := range rows {
			if r.delayed {
				r.out, r.delayed = false, false
			}
		}
	}
}

func (h *deferredQueue) DeferredTables(context.Context) ([]mq.Topic, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	var tables []mq.Topic
	for t, rows := range h.rows {
		if len(rows) > 0 {
			tables = append(tables, t)
		}
	}
	return tables, nil
}

func (h *deferredQueue) DeferredUnit(mq.Topic) string { return "" }

func (h *deferredQueue) HasDeferred(_ context.Context, table mq.Topic) (bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.looks++
	return len(h.rows[table]) > 0, h.lookErr
}

func (h *deferredQueue) looked() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.looks
}

// deferred is the ids of the rows deferred for the default tenant's table, in
// order.
func (h *deferredQueue) deferred(t *testing.T, table string) []int {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := []int{}
	for _, r := range h.rows[mq.Topic{Tenant: tenant.Default, Table: table}] {
		ids = append(ids, rowID(t, r.data))
	}
	return ids
}

func (h *deferredQueue) fetched() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.fetches
}

// seed defers rows of the default tenant's table with these ids, as an
// earlier flush or another process would have.
func (h *deferredQueue) seed(t *testing.T, table string, ids ...int) {
	t.Helper()
	for _, id := range ids {
		m := newIngestMsg(t, table, "", map[string]any{"id": id})
		_, err := h.Defer(context.Background(), []*mq.Message{m.Message()})
		require.NoError(t, err)
	}
}

// rowID is the id of the one-column row an ingest envelope carries.
func rowID(t *testing.T, envelope []byte) int {
	t.Helper()
	var w IngestWorker
	pm, ok := w.parseMsg(context.Background(), mq.NewMessage(context.Background(), mq.Topic{Tenant: tenant.Default, Table: "t"}, envelope, time.Time{}, nil, nil, nil))
	require.True(t, ok)
	id := 0
	for _, c := range strings.Trim(string(pm.row), "[]") {
		id = id*10 + int(c-'0')
	}
	return id
}

// insertedIDs is the ids each INSERT rt took carried, request by request.
func insertedIDs(rt *testutil.MockRoundTripper) [][]int {
	var out [][]int
	for _, req := range rt.Captured() {
		var ids []int
		for _, line := range strings.Split(strings.TrimSpace(string(req.Body)), "\n") {
			id := 0
			for _, c := range strings.Trim(line, "[]") {
				id = id*10 + int(c-'0')
			}
			ids = append(ids, id)
		}
		out = append(out, ids)
	}
	return out
}

// deferringWorker is a test worker over a queue with a deferred side, and a
// ClickHouse that refuses connections while down is set.
func deferringWorker(t *testing.T) (w *IngestWorker, h *deferredQueue, rt *testutil.MockRoundTripper, down *atomic.Bool, wait func()) {
	t.Helper()
	down = &atomic.Bool{}
	rt = &testutil.MockRoundTripper{Fn: func(*http.Request) (*http.Response, error) {
		if down.Load() {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}
		return okAnswer(), nil
	}}
	w, _, _, wait = newTestWorker(rt)
	// A byte target no test's rows reach, so deferred rows are read back in
	// one batch unless a test sets a smaller one.
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, RetryBackoffMax: testCap})
	h = newDeferredQueue()
	w.deferrer = h
	return w, h, rt, down, wait
}

// flushDeferred is flushBatch for the default tenant's table under the worker's
// limits, as the batcher would call it for a batch at its byte target.
func flushDeferred(w *IngestWorker, table string, msgs []parsedMsg, deferred, read bool) flushOutcome {
	lim, ok := w.limits(tenant.Default)
	return w.flushBatch(context.Background(), tenant.Default, table, msgs, lim, ok, w.clock(), triggerSize, false, deferredState{has: deferred, read: read})
}

func ingestMsgs(t *testing.T, table string, ids ...int) []*testutil.MockMessage {
	t.Helper()
	msgs := make([]*testutil.MockMessage, len(ids))
	for i, id := range ids {
		msgs[i] = newIngestMsg(t, table, "", map[string]any{"id": id})
	}
	return msgs
}

// The fix for #702: over a queue with a deferred side, the rows of a batch a
// ClickHouse cannot take are moved to the table's deferred queue, in order, and
// acked off their delivery unit, where a delayed nak would have kept each
// one's place under the unit's max_ack_pending. Nothing is dead-lettered.
func TestFlushBatch_AnOutageDefersTheBatch(t *testing.T) {
	t.Parallel()
	w, h, rt, down, wait := deferringWorker(t)
	down.Store(true)
	msgs := ingestMsgs(t, "events", 1, 2, 3)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), false, true)
	wait()

	assert.True(t, out.deferred)
	assert.Positive(t, out.again, "read back once the backoff has passed")
	assert.Equal(t, int32(1), rt.Hits())
	assert.Equal(t, []int{1, 2, 3}, h.deferred(t, "events"))
	for i, m := range msgs {
		assert.True(t, m.DoubleAcked.Load(), "row %d is acked off its unit", i)
		assert.False(t, m.Naked.Load(), "row %d is not handed back", i)
	}
	assert.Empty(t, w.queue.(*testutil.MockPublisher).Published(), "nothing is dead-lettered")
}

// A deferred queue that takes only some of the rows: those are acked, and the
// rest go back to their unit for the backoff, as every row did before.
func TestFlushBatch_AFullDeferredQueueHandsTheRestBack(t *testing.T) { //nolint:paralleltest // captures the default logger
	logs := logtest.Capture(t, slog.LevelWarn)
	w, h, _, down, wait := deferringWorker(t)
	down.Store(true)
	h.room = 2
	msgs := ingestMsgs(t, "events", 1, 2, 3)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), false, true)
	wait()

	assert.True(t, out.deferred)
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
	assert.True(t, msgs[0].DoubleAcked.Load())
	assert.True(t, msgs[1].DoubleAcked.Load())
	assert.False(t, msgs[2].DoubleAcked.Load())
	assert.True(t, msgs[2].Naked.Load())
	assert.Positive(t, msgs[2].NakDelay.Load())
	assert.Contains(t, logs.String(), "rows could not be moved to the deferred queue")

	// One that takes none: the whole batch goes back, and the table is not
	// marked as having deferred rows.
	h.deferErr = mq.ErrUnavailable
	more := ingestMsgs(t, "clicks", 4)
	out = flushDeferred(w, "clicks", parseAll(t, w, more...), false, true)
	wait()
	assert.False(t, out.deferred)
	assert.True(t, more[0].Naked.Load())
	assert.False(t, more[0].DoubleAcked.Load())
}

// A row the deferred queue stored behind one it refused, as one scope's
// subject at its cap leaves room on another's, is acked like any stored row:
// handed back with the refused one it would be on its unit and on the
// deferred queue both, and written from each.
func TestFlushBatch_ARowStoredBehindARefusedOneIsAcked(t *testing.T) {
	t.Parallel()
	w, h, _, down, wait := deferringWorker(t)
	down.Store(true)
	h.full = map[mq.Topic]bool{{Tenant: tenant.Default, Table: "events", Scope: "full"}: true}
	msgs := []*testutil.MockMessage{
		newIngestMsg(t, "events", "", map[string]any{"id": 1}),
		newIngestMsg(t, "events", "full", map[string]any{"id": 2}),
		newIngestMsg(t, "events", "", map[string]any{"id": 3}),
	}

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), false, true)
	wait()

	assert.True(t, out.deferred)
	assert.Equal(t, []int{1, 3}, h.deferred(t, "events"))
	assert.True(t, msgs[0].DoubleAcked.Load())
	assert.True(t, msgs[2].DoubleAcked.Load(), "stored, so off its unit")
	assert.False(t, msgs[2].Naked.Load())
	assert.True(t, msgs[1].Naked.Load(), "the refused row alone goes back")
	assert.False(t, msgs[1].DoubleAcked.Load())
}

// A table with deferred rows has them written first, in batches of the byte target, and its
// own batch after them, in the order the rows were accepted. Once none is
// left the table is no longer deferred.
func TestFlushBatch_ReadsDeferredRowsBackAheadOfTheBatch(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	w.consumer.Prefetch = 2
	h.seed(t, "events", 1, 2, 3)
	msgs := ingestMsgs(t, "events", 4, 5)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), true, true)
	wait()

	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1, 2, 3}, {4, 5}}, insertedIDs(rt), "whatever the fetches were, one batch of the deferred rows, then the flush's own")
	assert.Empty(t, h.deferred(t, "events"))
	for _, m := range msgs {
		assert.True(t, m.DoubleAcked.Load())
	}
}

// A flush of no batch, the drain timer's, only reads the deferred rows back.
func TestFlushBatch_ADrainReadsWithNoBatch(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1, 2)

	out := flushDeferred(w, "events", nil, true, true)
	wait()

	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1, 2}}, insertedIDs(rt))
	assert.Equal(t, flushOutcome{}, flushDeferred(w, "events", nil, false, true), "a table with none deferred and no batch has nothing to flush")
}

// While the table's ClickHouse backs off, nothing is fetched: the batch is
// moved behind the deferred rows, and the flush comes back when the window
// ends. The first flush after it is the probe, of deferred rows, and a
// ClickHouse that took it has the batch written directly behind them.
func TestFlushBatch_NothingIsFetchedWhileThePoolBacksOff(t *testing.T) {
	t.Parallel()
	w, h, rt, down, wait := deferringWorker(t)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	down.Store(true)
	first := ingestMsgs(t, "events", 1, 2)
	require.True(t, flushDeferred(w, "events", parseAll(t, w, first...), false, true).deferred)
	require.Equal(t, int32(1), rt.Hits())

	second := ingestMsgs(t, "events", 3)
	out := flushDeferred(w, "events", parseAll(t, w, second...), true, true)
	wait()
	assert.True(t, out.deferred)
	assert.Positive(t, out.again)
	assert.Zero(t, h.fetched(), "a table that is backing off is not read")
	assert.Equal(t, int32(1), rt.Hits(), "nor is its ClickHouse asked")
	assert.Equal(t, []int{1, 2, 3}, h.deferred(t, "events"), "the batch waits behind the rows deferred before it")
	assert.True(t, second[0].DoubleAcked.Load())

	clock = clock.Add(testCap)
	down.Store(false)
	third := ingestMsgs(t, "events", 4)
	out = flushDeferred(w, "events", parseAll(t, w, third...), true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1, 2}, {1, 2, 3}, {4}}, insertedIDs(rt), "the refused batch, then the deferred rows, then the batch behind them")
	assert.Empty(t, h.deferred(t, "events"))
}

// Deferred rows whose INSERT fails stay deferred, handed back for the backoff,
// and the flush's own batch is moved behind them.
func TestFlushBatch_ADeferredBatchThatFailsStaysDeferred(t *testing.T) {
	t.Parallel()
	w, h, rt, down, wait := deferringWorker(t)
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	h.seed(t, "events", 1, 2)
	down.Store(true)
	msgs := ingestMsgs(t, "events", 3)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), true, true)
	wait()

	assert.True(t, out.deferred)
	assert.Positive(t, out.again)
	assert.Equal(t, int32(1), rt.Hits(), "the deferred rows are tried, the batch behind them is not")
	assert.Equal(t, []int{1, 2, 3}, h.deferred(t, "events"))

	// Back after the backoff: everything is written, in order.
	h.due()
	clock = clock.Add(testCap)
	down.Store(false)
	out = flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, []int{1, 2, 3}, insertedIDs(rt)[len(insertedIDs(rt))-1])
}

// Deferred rows whose INSERT failed are handed back with no delay, so the
// next read fetches them first, however soon the backoff lets it through:
// with a delay of their own they would still be away when a read that came
// before it ended fetched the rows behind them, and wrote those first.
func TestFlushBatch_AFailedReadIsReadAgainFromItsOldestRow(t *testing.T) {
	t.Parallel()
	w, h, rt, down, wait := deferringWorker(t)
	w.limits = limitsOf(Limits{MaxBatchBytes: 2 * rowBytes(t, map[string]any{"id": 1}), RetryBackoffMax: testCap})
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	h.seed(t, "events", 1, 2, 3, 4, 5)
	down.Store(true)

	require.True(t, flushDeferred(w, "events", nil, true, true).deferred)
	wait()
	require.Equal(t, [][]int{{1, 2}}, insertedIDs(rt), "the first batch, refused")

	// The window ends and ClickHouse is back. Nothing made the handed-back
	// rows due: they were never away.
	clock = clock.Add(testCap)
	down.Store(false)
	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1, 2}, {1, 2}, {3, 4}, {5}}, insertedIDs(rt))
}

// A table's first flush looks for rows deferred before this process had the
// table (by a process that is gone, or before a restart), and writes them
// ahead of its own batch: the worker's listing may not have run yet. It
// looks once, not at every flush.
func TestTableBatcher_TheFirstFlushLooksForDeferredRows(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	w.deferrer = h
	h.seed(t, "events", 1, 2)

	flushOne := func(id int) {
		b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": id}))[0])
		b.requestFlush(context.Background(), triggerTimer, false)
		<-b.flushing
		b.onFlushDone(context.Background())
		wait()
	}
	flushOne(3)
	assert.Equal(t, [][]int{{1, 2}, {3}}, insertedIDs(rt), "the rows deferred before, then the batch")
	assert.False(t, b.deferred)
	flushOne(4)
	assert.Equal(t, 1, h.looked(), "one look a table, not one a flush")

	// A queue that cannot say is taken to have some, and the read finds out.
	other, w2, wait2 := newTestBatcher(t, okRoundTripper())
	h2 := newDeferredQueue()
	h2.lookErr = errors.New("no answer")
	w2.deferrer = h2
	other.add(context.Background(), parseAll(t, w2, newIngestMsg(t, "events", "", map[string]any{"id": 1}))[0])
	other.requestFlush(context.Background(), triggerTimer, false)
	<-other.flushing
	other.onFlushDone(context.Background())
	wait2()
	assert.Equal(t, 1, h2.fetched(), "the flush read the table's deferred rows to find out")
	assert.False(t, other.deferred)
}

// Deferred rows are written in batches of the tenant's byte target, as the
// table's own batches are, whatever the consumer's prefetch: the first fetch
// is one row, and each one after asks for what the target has room for at
// the width of the rows read so far.
func TestFlushBatch_DeferredRowsAreBatchedToTheByteTarget(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	w.consumer.Prefetch = 100
	w.limits = limitsOf(Limits{MaxBatchBytes: 2 * rowBytes(t, map[string]any{"id": 1}), MaxBatchWait: time.Hour, RetryBackoffMax: testCap})
	h.seed(t, "events", 1, 2, 3, 4, 5)

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1, 2}, {3, 4}, {5}}, insertedIDs(rt))

	// A target above everything deferred: one INSERT of all of it.
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, RetryBackoffMax: testCap})
	h.seed(t, "clicks", 1, 2, 3, 4, 5)
	out = flushDeferred(w, "clicks", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, []int{1, 2, 3, 4, 5}, insertedIDs(rt)[3])
}

// A deferred batch whose flush ran out of time is handed back with no
// backoff, so the table is left alone for a moment before its next read: a
// fetch that overtook the hand-back would be given the rows behind it.
func TestFlushBatch_ADeferredBatchOutOfTimeIsNotRereadAtOnce(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	// A worker clock far ahead of the rows' receipt: their ack wait is out.
	w.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	h.seed(t, "events", 1, 2)

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.Equal(t, flushOutcome{deferred: true, again: deferredHandBack}, out)
	assert.Zero(t, rt.Hits(), "no INSERT is sent past the deadline")
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"), "the rows stay deferred")

	// Handed back with no delay: the oldest is the next row fetched.
	next, _, err := h.FetchDeferred(context.Background(), mq.Topic{Tenant: tenant.Default, Table: "events"}, 1)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.NoError(t, next[0].Ack())
	assert.Equal(t, []int{2}, h.deferred(t, "events"), "the oldest row was the one ready")
}

// A fetch sized by the rows read so far can bring rows wider than that: the
// batch still closes at the byte target, and the rows past it open the next,
// in order, so no INSERT passes the target by more than a row.
func TestFlushBatch_WiderRowsThanExpectedStillCloseAtTheTarget(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	w.consumer.Prefetch = 100
	narrow := rowBytes(t, map[string]any{"id": 1})
	w.limits = limitsOf(Limits{MaxBatchBytes: 8 * narrow, RetryBackoffMax: testCap})
	// One narrow row, then rows eight times as wide: the second fetch asks
	// for seven more, sized by the first.
	h.seed(t, "events", 1, 10000001, 10000002, 10000003, 10000004)

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	var written []int
	for _, ids := range insertedIDs(rt) {
		assert.LessOrEqual(t, len(ids), 5, "%v", ids)
		written = append(written, ids...)
	}
	assert.Equal(t, []int{1, 10000001, 10000002, 10000003, 10000004}, written, "in order across the batches")
	assert.Greater(t, len(insertedIDs(rt)), 1, "the wide rows did not all ride the first batch: %v", insertedIDs(rt))
}

// Deferred rows are written in the order they were accepted even when their
// column list changes and changes back: one INSERT per run of rows that
// share a list, where a batch off a shard is grouped by list.
func TestFlushBatch_DeferredRowsKeepTheirOrderAcrossColumnLists(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	for i, cols := range [][]string{{"id"}, {"id", "extra"}, {"id"}} {
		m := &testutil.MockMessage{
			MsgTopic: mq.Topic{Tenant: tenant.Default, Table: "events"},
			MsgData:  makeEnvelopeCols(t, "events", "", cols, map[string]any{"id": i + 1, "extra": 0}),
		}
		_, err := h.Defer(context.Background(), []*mq.Message{m.Message()})
		require.NoError(t, err)
	}

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	require.Len(t, rt.Captured(), 3, "a run per change of column list")
	for i, req := range rt.Captured() {
		assert.True(t, strings.HasPrefix(string(req.Body), "["+string(rune('1'+i))), "INSERT %d carries row %d: %s", i, i+1, req.Body)
	}
}

// A batch off a shard keeps its rows' order too where they can be deferred:
// it is written a run of one column list at a time, so the rows a refusal
// leaves are deferred in the order they were accepted, and none behind the
// refused one was written ahead of it.
func TestFlushBatch_ABatchRefusedPartWayIsDeferredInOrder(t *testing.T) {
	t.Parallel()
	topic := mq.Topic{Tenant: tenant.Default, Table: "events"}
	mixed := func(t *testing.T, w *IngestWorker) (parsed []parsedMsg, rows []string) {
		var msgs []*testutil.MockMessage
		for i, cols := range [][]string{{"id"}, {"id", "extra"}, {"id"}} {
			m := &testutil.MockMessage{MsgTopic: topic, MsgData: makeEnvelopeCols(t, "events", "", cols, map[string]any{"id": i + 1, "extra": 0})}
			msgs, rows = append(msgs, m), append(rows, string(m.MsgData))
		}
		return parseAll(t, w, msgs...), rows
	}
	// stored is the deferred rows, oldest first.
	stored := func(h *deferredQueue) (rows []string) {
		msgs, _, err := h.FetchDeferred(context.Background(), topic, 10)
		require.NoError(t, err)
		for _, m := range msgs {
			rows = append(rows, string(m.Data))
		}
		return rows
	}

	// Refused whole: rows 1 and 3 share a column list, and stay apart.
	w, h, _, down, wait := deferringWorker(t)
	down.Store(true)
	batch, rows := mixed(t, w)
	out := flushDeferred(w, "events", batch, false, true)
	wait()
	assert.True(t, out.deferred)
	assert.Equal(t, rows, stored(h))

	// Refused from its second INSERT: row 3 is not written ahead of row 2.
	w, h, rt, down, wait := deferringWorker(t)
	var hits atomic.Int32
	inner := rt.Fn
	rt.Fn = func(r *http.Request) (*http.Response, error) {
		down.Store(hits.Add(1) > 1)
		return inner(r)
	}
	batch, rows = mixed(t, w)
	out = flushDeferred(w, "events", batch, false, true)
	wait()
	assert.True(t, out.deferred)
	assert.Equal(t, int32(2), rt.Hits(), "row 1, then the refused row 2")
	assert.Equal(t, rows[1:], stored(h))
}

// A deferred read and its unit's giving up exclude each other: a read that
// began first is counted in the unit's inflight, which the handover waits
// for, and none begins once the unit is leaving.
func TestClaim_ADeferredReadIsCountedOrFindsTheUnitLeaving(t *testing.T) {
	t.Parallel()
	var none *claim
	assert.False(t, none.reserve())

	cl := &claim{}
	assert.False(t, cl.reserve(), "not yet the unit's only holder")
	cl.free.Store(true)
	require.True(t, cl.reserve())
	assert.Equal(t, int64(1), cl.inflight.Load())

	// Reads racing the unit's leaving: each is either counted before it left
	// or refused, never begun uncounted after.
	var wg sync.WaitGroup
	var counted atomic.Int64
	for range 64 {
		wg.Go(func() {
			if cl.reserve() {
				counted.Add(1)
			}
		})
	}
	cl.leave()
	after := cl.inflight.Load()
	wg.Wait()
	assert.Equal(t, after, cl.inflight.Load(), "no read is counted once the unit is leaving")
	assert.Equal(t, 1+counted.Load(), cl.inflight.Load())
	assert.False(t, cl.reserve())
}

// A flush that only moves its batch behind deferred rows not yet due keeps
// the time they are due at, however long the move took: a table with a batch
// ready at every completion does not push its read back each time.
func TestTableBatcher_MovingABatchBehindKeepsTheReadsTime(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	due := w.clock().Add(time.Minute)
	lim, ok := w.limits(tenant.Default)
	out := w.flushBatch(context.Background(), tenant.Default, "events", parseAll(t, w, ingestMsgs(t, "events", 2)...), lim, ok, w.clock(), triggerSize, false,
		deferredState{has: true, read: true, after: due})
	wait()
	assert.Equal(t, flushOutcome{deferred: true, at: due}, out)
	assert.Zero(t, rt.Hits())

	b, bw, _ := newTestBatcher(t, okRoundTripper())
	now := time.Now()
	bw.now = func() time.Time { return now }
	b.outcome = &flushOutcome{deferred: true, at: now.Add(-time.Second)}
	b.settle()
	assert.Equal(t, now, b.readAfter, "a time already past is now, not sooner")
	b.outcome = &flushOutcome{deferred: true, at: due}
	b.settle()
	assert.Equal(t, due, b.readAfter)
}

// A read of deferred rows ahead of a batch stops fetching early enough that
// the longest a fetch can run still leaves the batch's INSERT its time.
func TestFlushBatch_AFetchLeavesTheBatchItsInsertTime(t *testing.T) {
	t.Parallel()
	w, h, _, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	lim, ok := w.limits(tenant.Default)
	lim.InsertTimeout = 10 * time.Second
	// A batch old enough that its INSERT's time, not the read's second, is
	// what ends the read: 300 ms from now.
	now := w.clock()
	started := now.Add(-w.flushDeadline(now).Sub(now) + lim.InsertTimeout + deferredFetchGrace + 300*time.Millisecond)
	w.flushBatch(context.Background(), tenant.Default, "events", parseAll(t, w, ingestMsgs(t, "events", 2)...), lim, ok, started, triggerSize, false,
		deferredState{has: true, read: true})
	wait()
	require.Positive(t, h.fetched())
	h.mu.Lock()
	by := h.fetchBy
	h.mu.Unlock()
	latest := w.flushDeadline(started).Add(-lim.InsertTimeout - deferredFetchGrace)
	assert.False(t, by.IsZero(), "a fetch is bounded")
	assert.False(t, by.After(latest.Add(50*time.Millisecond)), "fetch bound %s, latest %s", by, latest)
}

// After a hand-back that failed, the rows behind it are not handed back
// either: queued at once, they would be delivered ahead of it when its ack
// wait ran out. Left unsettled, they are all due together, oldest first.
func TestFlushBatch_AFailedHandBackLeavesTheRowsBehindItUnsettled(t *testing.T) {
	t.Parallel()
	w, h, _, _, wait := deferringWorker(t)
	w.now = func() time.Time { return time.Now().Add(2 * time.Hour) } // out of time: every row read goes back
	h.seed(t, "events", 1, 2, 3)
	h.nakErr = errors.New("no connection")
	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.True(t, out.deferred)
	assert.GreaterOrEqual(t, out.again, w.consumer.AckWait)
	assert.Equal(t, int32(1), h.naks.Load(), "the oldest row's hand-back failed, and no younger row was handed back past it")
}

// A batch whose tenant's insert timeout leaves it no time to read deferred
// rows ahead of itself gives the slot to one read of them first, so a table
// with a batch ready at every completion still has them written; the batch
// is flushed right after.
func TestTableBatcher_ABatchWithNoTimeToReadLetsOneReadGoFirst(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	h.seed(t, "events", 1)
	w.deferrer = h
	// An insert timeout as long as the batch's whole time before its deadline.
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, InsertTimeout: w.consumer.AckWait})
	b.deferred = true

	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 2}))[0])
	b.requestFlush(context.Background(), triggerTimer, false)
	require.NotNil(t, b.flushing)
	assert.Len(t, b.batch, 1, "the batch waits for the read")
	<-b.flushing
	wait()
	assert.Equal(t, [][]int{{1}}, insertedIDs(rt), "the deferred row is read and written")

	b.onFlushDone(context.Background())
	require.NotNil(t, b.flushing, "the batch is flushed next, not another read")
	assert.Empty(t, b.batch)
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.Equal(t, [][]int{{1}, {2}}, insertedIDs(rt))
	assert.False(t, b.deferred)
}

// A batch that has waited until its deadline is all but out asks for no
// read first: the read would fetch rows it had no time to write. It is moved
// behind the deferred rows as it is.
func TestTableBatcher_ABatchNearItsDeadlineAsksForNoReadFirst(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	h.seed(t, "events", 1)
	w.deferrer = h
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, InsertTimeout: w.consumer.AckWait})
	b.deferred = true

	b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": 2}))[0])
	// Half a second before the batch's deadline.
	now := w.clock()
	b.started = now.Add(-w.flushDeadline(now).Sub(now) + 500*time.Millisecond)
	b.requestFlush(context.Background(), triggerTimer, false)
	require.NotNil(t, b.flushing)
	assert.Empty(t, b.batch, "the batch itself is flushed")
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.Zero(t, h.fetched(), "nothing is fetched that could not be written")
	assert.Zero(t, rt.Hits())
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
	assert.True(t, b.deferred)
}

func TestRunsByColumns(t *testing.T) {
	t.Parallel()
	row := func(sig string) parsedMsg { return parsedMsg{colSig: sig} }
	sigs := func(groups [][]parsedMsg) (out []string) {
		for _, g := range groups {
			s := ""
			for _, pm := range g {
				s += pm.colSig
			}
			out = append(out, s)
		}
		return out
	}
	assert.Empty(t, runsByColumns(nil))
	assert.Equal(t, []string{"aaa"}, sigs(runsByColumns([]parsedMsg{row("a"), row("a"), row("a")})))
	assert.Equal(t, []string{"aa", "b", "a"}, sigs(runsByColumns([]parsedMsg{row("a"), row("a"), row("b"), row("a")})))
}

// A deferred row whose hand-back failed comes back only once its ack wait is
// out, so its table is not read before then: a read sooner would be given
// the rows behind it.
func TestFlushBatch_AFailedHandBackKeepsTheTableUnreadForTheAckWait(t *testing.T) {
	t.Parallel()
	w, h, _, down, wait := deferringWorker(t)
	h.seed(t, "events", 1, 2)
	h.nakErr = errors.New("no connection")
	down.Store(true)

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.True(t, out.deferred)
	assert.GreaterOrEqual(t, out.again, w.consumer.AckWait)

	// The same for rows a flush ran out of time for, which open no backoff.
	late, lh, _, _, lwait := deferringWorker(t)
	late.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	lh.seed(t, "events", 1)
	lh.nakErr = errors.New("no connection")
	out = flushDeferred(late, "events", nil, true, true)
	lwait()
	assert.True(t, out.deferred)
	assert.GreaterOrEqual(t, out.again, late.consumer.AckWait)
}

// A flush a batch's own trigger starts keeps the wait the last flush asked
// for before the table's deferred rows are read again, as the drain timer
// does: it moves its batch behind them unread.
func TestFlushBatch_NoReadBeforeTheLastFlushAllowsIt(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	msgs := ingestMsgs(t, "events", 2)
	lim, ok := w.limits(tenant.Default)

	out := w.flushBatch(context.Background(), tenant.Default, "events", parseAll(t, w, msgs...), lim, ok, w.clock(), triggerSize, false,
		deferredState{has: true, read: true, after: w.clock().Add(time.Minute)})
	wait()
	assert.True(t, out.deferred)
	assert.WithinDuration(t, time.Now().Add(time.Minute), out.at, time.Second)
	assert.Zero(t, h.fetched())
	assert.Zero(t, rt.Hits())
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
}

// Over shard claims, the rows of a table whose unit this process does not
// hold are never written ahead of what the unit's owner may have deferred:
// they are moved to the deferred queue, for that owner.
func TestTableBatcher_RowsOfAUnitHeldElsewhereAreDeferred(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	h.fetchErr = errDeferredElsewhere
	w.deferrer = epochDeferrer{deferredQueue: h}

	row := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, row)[0])
	b.requestFlush(context.Background(), triggerTimer, false)
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.Zero(t, rt.Hits(), "not inserted here")
	assert.Equal(t, []int{1}, h.deferred(t, "events"))
	assert.True(t, row.DoubleAcked.Load())
	assert.False(t, b.deferred, "and not this process's to read back")
}

// A table whose unit this process holds, but whose deferred rows it may not
// read yet (the previous owner has not let go, or the unit is being handed
// on), stays deferred: every batch goes behind them, not only the first,
// until the rows can be read or the unit is no longer held.
func TestTableBatcher_AHeldUnitNotYetReadableKeepsItsTableDeferred(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	h.seed(t, "events", 1)
	h.fetchErr = errDeferredElsewhere
	held := &epochDeferrer{deferredQueue: h, epoch: 7}
	w.deferrer = held
	flushOne := func(id int) {
		b.add(context.Background(), parseAll(t, w, newIngestMsg(t, "events", "", map[string]any{"id": id}))[0])
		b.requestFlush(context.Background(), triggerTimer, false)
		<-b.flushing
		b.onFlushDone(context.Background())
		wait()
	}
	flushOne(2)
	assert.True(t, b.deferred, "the table's deferred rows are still ahead of its batches")
	flushOne(3)
	assert.Zero(t, rt.Hits(), "no batch is written ahead of them")
	assert.Equal(t, []int{1, 2, 3}, h.deferred(t, "events"))

	// The unit is this process's alone: the rows are read, then the batch.
	h.mu.Lock()
	h.fetchErr = nil
	h.mu.Unlock()
	b.readAfter = time.Time{}
	flushOne(4)
	assert.False(t, b.deferred)
	assert.Equal(t, [][]int{{1, 2, 3}, {4}}, insertedIDs(rt))
}

// epochDeferrer is a deferredQueue under shard claims, at the take it says:
// 0 is a unit this process does not hold.
type epochDeferrer struct {
	*deferredQueue
	epoch uint64
}

func (e epochDeferrer) DeferredEpoch(mq.Topic) uint64 { return e.epoch }

// A stop looks for deferred rows too, when the table never flushed under
// this process's take of its unit: its remainder goes behind them.
func TestTableBatcher_AStopLooksForDeferredRowsBeforeItsRemainder(t *testing.T) {
	t.Parallel()
	rt := okRoundTripper()
	b, w, wait := newTestBatcher(t, rt)
	h := newDeferredQueue()
	w.deferrer = h
	h.seed(t, "events", 1)

	row := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	b.add(context.Background(), parseAll(t, w, row)[0])
	b.drainAndExit(context.Background())
	wait()
	assert.Zero(t, rt.Hits(), "a stop writes nothing ahead of deferred rows, and reads none back")
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))

	// With none deferred, the remainder is written as before.
	other, w2, wait2 := newTestBatcher(t, rt)
	w2.deferrer = newDeferredQueue()
	other.add(context.Background(), parseAll(t, w2, newIngestMsg(t, "events", "", map[string]any{"id": 3}))[0])
	other.drainAndExit(context.Background())
	wait2()
	assert.Equal(t, int32(1), rt.Hits())
}

// A stop reads no deferred row back: the table's remainder is moved behind
// them, so the next owner writes the table in order.
func TestFlushBatch_AStopReadsNothingBack(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	msgs := ingestMsgs(t, "events", 2)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), true, false)
	wait()

	assert.True(t, out.deferred)
	assert.Zero(t, rt.Hits())
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
	assert.True(t, msgs[0].DoubleAcked.Load())
}

// A table whose unit another process holds now: its deferred rows are that
// process's to read, so this one stops reading them, and moves what it still
// has of the table behind them.
func TestFlushBatch_DeferredRowsOfAnotherProcessAreLeftAlone(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	h.fetchErr = errDeferredElsewhere
	w.deferrer = epochDeferrer{deferredQueue: h} // the claims hold the table's unit no more
	msgs := ingestMsgs(t, "events", 2)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), true, true)
	wait()

	assert.False(t, out.deferred, "not this process's table to read back")
	assert.Zero(t, rt.Hits())
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
}

// A deferred queue that cannot be read leaves the table deferred, to be read
// again, and says so once.
func TestFlushBatch_AFetchThatFailsIsTriedAgain(t *testing.T) { //nolint:paralleltest // captures the default logger
	logs := logtest.Capture(t, slog.LevelWarn)
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	h.fetchErr = errors.New("no answer")

	out := flushDeferred(w, "events", nil, true, true)
	wait()
	assert.Equal(t, flushOutcome{deferred: true, again: deferredRetry}, out)
	assert.Zero(t, rt.Hits())
	assert.Equal(t, 1, strings.Count(logs.String(), "deferred rows could not be read"))

	out = flushDeferred(w, "events", nil, true, true)
	assert.True(t, out.deferred)
	assert.Equal(t, 1, strings.Count(logs.String(), "deferred rows could not be read"), "one line an outage, not one a flush")
}

// A served tenant with no ingest limits adopted cannot have a batch sized or
// timed, deferred or not: its rows are deferred, and read back once a reload
// adopts limits.
func TestFlushBatch_ATenantWithNoLimitsIsDeferred(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	lim, _ := w.limits(tenant.Default)
	w.limits = func(tenant.ID) (Limits, bool) { return Limits{}, false }
	msgs := ingestMsgs(t, "events", 1)

	out := flushDeferred(w, "events", parseAll(t, w, msgs...), false, true)
	wait()
	assert.Equal(t, flushOutcome{deferred: true, again: w.consumer.AckWait}, out)
	assert.Equal(t, []int{1}, h.deferred(t, "events"))
	assert.True(t, msgs[0].DoubleAcked.Load())

	out = flushDeferred(w, "events", nil, true, true)
	assert.Equal(t, flushOutcome{deferred: true, again: deferredRetry}, out, "still none: nothing is read")
	assert.Zero(t, h.fetched())
	assert.Zero(t, rt.Hits())

	w.limits = limitsOf(lim)
	out = flushDeferred(w, "events", nil, true, true)
	wait()
	assert.False(t, out.deferred)
	assert.Equal(t, [][]int{{1}}, insertedIDs(rt))
}

// The deferred rows of a tenant no longer served meet its dead-letter switch,
// as the rows waiting on its unit do.
func TestFlushBatch_DeferredRowsOfATenantWithNoPoolAreParked(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	h.seed(t, "events", 1)
	w.target = func(tenant.ID) chconn.Target { return chconn.Target{} }
	w.limits = func(tenant.ID) (Limits, bool) { return Limits{}, false }

	out := flushDeferred(w, "events", nil, true, true)
	wait()

	assert.False(t, out.deferred)
	assert.Zero(t, rt.Hits())
	assert.Len(t, w.queue.(*testutil.MockPublisher).Published(), 1, "parked on the DLQ")
	assert.Empty(t, h.deferred(t, "events"))
}

// Over a queue with a deferred side a row that arrives while its pool backs off
// is batched, not handed back one by one, and so is the row of a served
// tenant with no limits: the batch's flush defers them in one round trip.
func TestTableBatcher_Add_BatchesWhatItsFlushWillDefer(t *testing.T) {
	t.Parallel()
	b, w, wait := newTestBatcher(t, okRoundTripper())
	h := newDeferredQueue()
	w.deferrer = h
	clock := time.Unix(1_000, 0)
	w.now = func() time.Time { return clock }
	w.backoffs.forTarget(w.target(tenant.Default)).fail(clock, testCap)

	row := newIngestMsg(t, "events", "", map[string]any{"id": 1})
	b.add(context.Background(), parseAll(t, w, row)[0])
	assert.Len(t, b.batch, 1)
	assert.False(t, row.Naked.Load())

	b.requestFlush(context.Background(), triggerTimer, false)
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.True(t, b.deferred, "the flush deferred the batch, and the table is read back from there")
	assert.Equal(t, []int{1}, h.deferred(t, "events"))
	assert.True(t, row.DoubleAcked.Load())

	w.limits = func(tenant.ID) (Limits, bool) { return Limits{}, false }
	bare := newIngestMsg(t, "events", "", map[string]any{"id": 2})
	b.add(context.Background(), parseAll(t, w, bare)[0])
	require.NotNil(t, b.flushing, "with no limits to size or time it, the row is flushed at once")
	<-b.flushing
	b.onFlushDone(context.Background())
	wait()
	assert.False(t, bare.Naked.Load())
	assert.Equal(t, []int{1, 2}, h.deferred(t, "events"))
}

// A table's loop reads its deferred rows back with no row of its own arriving:
// told the table has some (adopt), and again whenever a flush leaves some.
func TestTableLoop_ReadsAnAdoptedTablesDeferredRows(t *testing.T) {
	t.Parallel()
	w, h, rt, _, wait := deferringWorker(t)
	w.limits = limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, RetryBackoffMax: testCap})
	h.seed(t, "events", 1, 2)
	in := make(chan parsedMsg)
	done := make(chan struct{})
	go func() {
		w.tableLoop(context.Background(), tenant.Default, "events", in)
		close(done)
	}()

	in <- parsedMsg{tenant: tenant.Default, tableName: "events"}
	in <- parsedMsg{tenant: tenant.Default, tableName: "events"} // told twice: one read
	require.Eventually(t, func() bool { return len(h.deferred(t, "events")) == 0 }, 5*time.Second, 5*time.Millisecond)
	close(in)
	<-done
	wait()
	assert.Equal(t, [][]int{{1, 2}}, insertedIDs(rt))
}

// An adopt that lands while a flush is in flight is not undone by that
// flush's outcome, which was decided before the rows were found.
func TestTableBatcher_AnAdoptDuringAFlushIsKept(t *testing.T) {
	t.Parallel()
	b, _, _ := newTestBatcher(t, okRoundTripper())
	b.flushing, b.outcome = closedChan(), &flushOutcome{}
	b.adopt()
	b.onFlushDone(context.Background())
	assert.True(t, b.deferred)

	// And a flush that found the table drained clears it.
	b.flushing, b.outcome = closedChan(), &flushOutcome{}
	b.onFlushDone(context.Background())
	assert.False(t, b.deferred)
}

// A worker lists the tables with deferred rows when it starts, so a table
// deferred by a process that is gone is written with no new row of its own to
// say it is there.
func TestIngestWorker_WritesTheDeferredRowsItFinds(t *testing.T) {
	t.Parallel()
	var inserts atomic.Int32
	ch := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { inserts.Add(1) }))
	t.Cleanup(ch.Close)
	h := newDeferredQueue()
	h.seed(t, "events", 1, 2)
	h.seed(t, "clicks", 3)
	stop, _, err := StartIngestWorker(context.Background(), deferringQueue{Queue: quietQueue{&testutil.MockPublisher{}}, deferredQueue: h},
		&testutil.MockCache{},
		func(tenant.ID) chconn.Target { return chconn.Target{URL: ch.URL, Database: "db"} },
		nil, limitsOf(Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: time.Hour, RetryBackoffMax: testCap}), ConsumerSettings{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return len(h.deferred(t, "events"))+len(h.deferred(t, "clicks")) == 0 }, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, stop(context.Background()))
	assert.Equal(t, int32(2), inserts.Load(), "one INSERT a table")
}

// deferringQueue is a Queue with a deferred side.
type deferringQueue struct {
	Queue
	*deferredQueue
}

// quietQueue is a MockPublisher as a Queue whose consumer delivers nothing.
type quietQueue struct{ *testutil.MockPublisher }

func (quietQueue) CreateConsumer(context.Context, mq.ConsumerConfig) (mq.Consumer, error) {
	return quietConsumer{}, nil
}

type quietConsumer struct{}

func (quietConsumer) Consume(func(*mq.Message), int) (func(), <-chan error, error) {
	return func() {}, nil, nil
}

// deferringProc is a fakeProc whose queue has a deferred side, shared by every
// process as the broker's is, with each table living in the unit of its name.
type deferringProc struct {
	*fakeProc
	unitDeferred
}

type unitDeferred struct{ *deferredQueue }

func (unitDeferred) DeferredUnit(table mq.Topic) string { return table.Table }

// Over shard claims a table's deferred rows are read back by the process that
// holds the table's unit, and by no other: each process lists and fetches
// only its own units' tables, while any of them may defer a row. A queue
// with no deferred side stays one under claims.
func TestClaims_DeferredRowsAreTheirUnitsOwners(t *testing.T) {
	t.Parallel()
	f, c := newFakeShards(4), coord.NewLocal()
	h := newDeferredQueue()
	for _, u := range f.units {
		h.seed(t, u, 1)
	}
	claim := func(name string, c coord.Coordinator) mq.Deferrer {
		q, err := ClaimShards(&deferringProc{fakeProc: &fakeProc{f: f, name: name}, unitDeferred: unitDeferred{h}}, c, fastClaims(ClaimConfig{}))
		require.NoError(t, err)
		deferrer, ok := q.(mq.Deferrer)
		require.True(t, ok, "a queue with a deferred side keeps it under claims")
		tables, err := deferrer.DeferredTables(t.Context())
		require.NoError(t, err)
		assert.Empty(t, tables, "%s holds no unit before it consumes", name)
		cons, err := q.CreateConsumer(t.Context(), mq.ConsumerConfig{Durable: BufferConsumerName})
		require.NoError(t, err)
		stop, _, err := cons.Consume(func(m *mq.Message) { _ = m.Ack() }, 100)
		require.NoError(t, err)
		t.Cleanup(stop)
		return deferrer
	}
	listed := func(deferrer mq.Deferrer) []string {
		tables, err := deferrer.DeferredTables(t.Context())
		require.NoError(t, err)
		units := []string{}
		for _, table := range tables {
			units = append(units, table.Table)
		}
		slices.Sort(units)
		return units
	}

	a := claim("a", c)
	require.Eventually(t, func() bool { return slices.Equal(listed(a), f.units) }, 5*time.Second, 10*time.Millisecond, "alone, a reads every table back")
	b := claim("b", c.Peer())
	var as, bs []string
	require.Eventually(t, func() bool {
		as, bs = listed(a), listed(b)
		return len(as) == 2 && len(bs) == 2 && slices.Equal(slices.Sorted(slices.Values(slices.Concat(as, bs))), f.units)
	}, 5*time.Second, 10*time.Millisecond, "the tables split with their units: %v %v", as, bs)

	mine, theirs := mq.Topic{Tenant: tenant.Default, Table: as[0]}, mq.Topic{Tenant: tenant.Default, Table: bs[0]}
	got, _, err := a.FetchDeferred(t.Context(), mine, 10)
	require.NoError(t, err)
	assert.Len(t, got, 1)
	_, _, err = a.FetchDeferred(t.Context(), theirs, 10)
	require.ErrorIs(t, err, errDeferredElsewhere)
	assert.Equal(t, bs[0], a.DeferredUnit(theirs))
	epoch := a.(interface{ DeferredEpoch(mq.Topic) uint64 }).DeferredEpoch
	assert.NotZero(t, epoch(mine), "a table of a unit this process took has a take to look for deferred rows under")
	// A unit handed on keeps its take until it is released, a moment after
	// the other process lists it.
	require.Eventually(t, func() bool { return epoch(theirs) == 0 }, 5*time.Second, 10*time.Millisecond, "one of another process's unit has none")
	has, err := a.HasDeferred(t.Context(), theirs)
	require.NoError(t, err)
	assert.True(t, has)
	stored, err := a.Defer(t.Context(), []*mq.Message{newIngestMsg(t, bs[0], "", map[string]any{"id": 2}).Message()})
	require.NoError(t, err)
	assert.Equal(t, []bool{true}, stored, "a row of a unit handed on is still deferred, for its owner")

	plain, err := ClaimShards(&fakeProc{f: f, name: "plain"}, coord.NewLocal(), ClaimConfig{})
	require.NoError(t, err)
	_, ok := plain.(mq.Deferrer)
	assert.False(t, ok, "a queue with no deferred side has none under claims")
}

// A unit is bound as soon as it is assigned, while its previous owner may
// still be writing what it holds: its tables' deferred rows are read only
// once no other consumer holds the unit. The rows fetched then count as the
// unit's own until they settle, so a handover of the unit waits for them.
func TestClaims_DeferredRowsWaitForTheUnitAndCountInItsHandover(t *testing.T) {
	t.Parallel()
	f, c := newFakeShards(1), coord.NewLocal()
	h := newDeferredQueue()
	unit := f.units[0]
	h.seed(t, unit, 1, 2)
	var contested atomic.Bool
	contested.Store(true)
	q, err := ClaimShards(&deferringProc{fakeProc: &fakeProc{f: f, name: "a", contested: &contested}, unitDeferred: unitDeferred{h}}, c, fastClaims(ClaimConfig{}))
	require.NoError(t, err)
	holder := q.(mq.Deferrer)
	cons, err := q.CreateConsumer(t.Context(), mq.ConsumerConfig{Durable: BufferConsumerName})
	require.NoError(t, err)
	stop, _, err := cons.Consume(func(m *mq.Message) { _ = m.Ack() }, 100)
	require.NoError(t, err)
	t.Cleanup(stop)
	table := mq.Topic{Tenant: tenant.Default, Table: unit}
	epoch := holder.(interface{ DeferredEpoch(mq.Topic) uint64 }).DeferredEpoch
	require.Eventually(t, func() bool { return epoch(table) != 0 }, 5*time.Second, 10*time.Millisecond, "the unit is taken")

	_, _, err = holder.FetchDeferred(t.Context(), table, 10)
	require.ErrorIs(t, err, errDeferredElsewhere, "another consumer still holds the unit")
	tables, err := holder.DeferredTables(t.Context())
	require.NoError(t, err)
	assert.Empty(t, tables)

	contested.Store(false)
	var msgs []*mq.Message
	require.Eventually(t, func() bool {
		msgs, _, err = holder.FetchDeferred(t.Context(), table, 10)
		return err == nil && len(msgs) == 2
	}, 5*time.Second, 10*time.Millisecond, "read once the unit is this process's alone")
	cl := q.(*deferringClaims).claimOf(unit)
	assert.Equal(t, int64(2), cl.inflight.Load(), "fetched and unsettled, they hold the unit's handover")
	require.NoError(t, msgs[0].Ack())
	require.NoError(t, msgs[1].Nak())
	assert.Zero(t, cl.inflight.Load())

	// Given up, the unit's tables are read no more, while its take still
	// numbers the rows it holds.
	cl.leaving.Store(true)
	_, _, err = holder.FetchDeferred(t.Context(), table, 10)
	require.ErrorIs(t, err, errDeferredElsewhere)
	assert.NotZero(t, epoch(table))
}
