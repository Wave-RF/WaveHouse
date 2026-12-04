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
	mu   sync.Mutex
	rows map[mq.Topic][]*deferredRow
	// room is how many more rows Defer stores; negative is no limit. full is
	// the topics it stores none on.
	room int
	full map[mq.Topic]bool
	// deferErr fails every Defer, fetchErr every FetchDeferred.
	deferErr, fetchErr error
	fetches            int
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

func (h *deferredQueue) FetchDeferred(_ context.Context, table mq.Topic, limit int) ([]*mq.Message, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.fetches++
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
			func() error { h.put(r, false); return nil },
			mq.WithNakDelay(func(time.Duration) error { h.put(r, true); return nil })))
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
	return w.flushBatch(context.Background(), tenant.Default, table, msgs, lim, ok, w.clock(), triggerSize, false, deferred, read)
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
	assert.Zero(t, epoch(theirs), "one of another process's unit has none")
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
