// Deferring a row a shard cannot hold (#702), apart from external_consumer.go
// so it can be read whole.
//
// A shard durable's max_ack_pending caps the rows it has delivered and not had
// acked, for every table in the shard together, and a row handed back with a
// delay (NakWithDelay) keeps its place under that cap until it is delivered
// again. One tenant's ClickHouse refusing inserts would fill the cap with rows
// waiting out their retry, and the server would then deliver nothing more from
// the shard: every other tenant's table in it stopped.
//
// So a row is handed back with a delay only while its unit's unacked rows,
// whatever they wait for, are under half the cap. Past that a row handed back
// with a delay is deferred: stored again in its own partition under the
// shard's deferred subject (natsDeferredSubject), and acked where it was. It
// stops counting toward the shard durable's cap, and it is out of that
// durable's way, whose filter does not cover the subject. Each shard has a
// second durable for its deferred subjects, with no max_ack_pending, which the
// shard's consumer pulls beside the first (a deferred part). A deferred row
// is delivered from there like any other, and one handed back again waits out
// its delay under that durable, where it holds up nothing: the delay grows
// with each delivery, up to deferredMaxDelay, so a long outage's backlog is
// not delivered again every few seconds.
//
// Where the deferred rows wait is this file's business and nobody else's:
// the worker hands a row back with a delay as it does on any broker, and is
// delivered it again. Another stream, or none, is a change here and to the
// topology the operator applies.
//
// Order within a table is not kept, which a delayed redelivery never kept
// either. The stream republishes the copy to the live subject as it does
// every row it stores; the live feed drops it there, and a replay leaves out
// one accepted before the time it was asked for (live.go, replay.go), by the
// accepted time only a copy carries on an ingest stream. A replay also reads
// what a partition stored while it read the waiting rows, for the rows
// deferred ahead of it (replaySource.movedOn).
//
// A row can be written twice, as after any lost ack: when the ack of a row
// that was deferred is lost, or its store got no answer in time and was
// stored all the same, and the row's next delivery is written rather than
// deferred again.
//
// A row is stored again before it is acked, so it needs room: a table at its
// max_msgs_per_subject of deferred rows, or a full partition, takes none, and
// the row is handed back with its delay as before. So is every row of a unit
// left over from a larger topology whose deferred durable is gone, which can
// therefore still stall on one tenant while it drains; a configured unit's
// must exist (deferredPart).
//
// The server pins each durable to a puller on its own, so two processes whose
// views of the members differ (for up to a lease, internal/ingest/claims.go)
// may be given one of a unit's two durables each. A table's rows are then
// batched by two processes until the views agree: more, smaller inserts, and
// no row lost or written twice by it.

package mq

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

const (
	// deferredIDPrefix leads the Nats-Msg-Id a row is deferred under, then
	// the stream and sequence it was stored at: a redelivery of a row already
	// deferred, whose ack was lost, is a duplicate the partition drops.
	deferredIDPrefix = "deferred."
	// waitingShare is the part of a unit's max_ack_pending its unacked rows
	// may reach before a row handed back with a delay is deferred instead:
	// one in waitingShare.
	waitingShare = 2
	// waitingReadEvery is how often a unit handing rows back reads how many
	// the server counts against its cap, and waitingReadTimeout bounds one
	// read.
	waitingReadEvery   = time.Second
	waitingReadTimeout = 5 * time.Second
	// deferredMaxDelay is the longest a deferred row handed back again waits
	// for its next delivery: the delay asked for, doubled for each delivery
	// the row has had from the deferred durable, up to this; a longer delay
	// asked for is kept as it is. So it is also the longest such a row can
	// wait after its ClickHouse is back, unless the worker asks for longer.
	deferredMaxDelay = 5 * time.Minute
	// natsHeaderPrefix leads the headers the server and its client set on a
	// message: none is carried onto the row stored again.
	natsHeaderPrefix = "Nats-"
)

// deferredRows counts the rows deferred, by shard. Swapped only by
// UseDeferredMeter.
var deferredRows atomic.Pointer[metric.Int64Counter]

func init() {
	c, _ := newDeferredCounter(otel.Meter("wavehouse-mq"))
	deferredRows.Store(&c)
}

func newDeferredCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_mq_rows_deferred_total",
		metric.WithDescription("Rows a shard handed back for a retry whose copy the partition stored under the shard's deferred subject, because the shard's unacked rows had reached half its max_ack_pending (external NATS only)"),
	)
}

// UseDeferredMeter counts deferred rows on m until restore is called, so a
// test can read them from a meter of its own.
func UseDeferredMeter(m metric.Meter) (restore func(), err error) {
	c, err := newDeferredCounter(m)
	if err != nil {
		return nil, err
	}
	prev := deferredRows.Swap(&c)
	return func() { deferredRows.Store(prev) }, nil
}

// waitingRows is what a unit knows of the rows counted against its cap: the
// server's count at the last read, and the rows this process has handed back
// with a delay since that read was started. The sum is never under the truth
// for long: a row settled since the read is still in it, until the next
// read, and so may be a row handed back while the read was out.
type waitingRows struct {
	// limit is how many unacked rows the unit may have before a row handed
	// back with a delay is deferred instead, while on is set: a unit that
	// defers nothing has no limit, whereas a limit of 0, half of a
	// max_ack_pending of 1, defers every row.
	on    bool
	limit int

	mu sync.Mutex
	// pending is the server's count at readAt; since the rows handed back
	// with a delay that it does not cover, and sinceAtRead how many of them
	// there were when the read in flight was started, which its answer
	// covers.
	pending, since, sinceAtRead int
	readAt                      time.Time
	reading                     bool
	// known is whether the server's count has been read at all.
	known bool
	// over is whether the last answer was that the unit is at its limit, and
	// failing whether the last row could not be deferred: each logs once.
	over, failing bool
}

// mayWait reports whether one more row may wait out a retry under the unit's
// cap, its unacked rows being under the limit, and counts it if so. read is
// started, on a goroutine of its own, when the server's count is older than
// waitingReadEvery. The count is refreshed only while rows are handed back,
// and the last one stands until the read answers, however old it is: rows
// handed back before, waiting out a long delay, are still in the unit's
// unacked rows though nothing was handed back since. So the first rows
// handed back after a quiet spell can be deferred on a count the unit is no
// longer at, which costs them the move and nothing else.
func (w *waitingRows) mayWait(now time.Time, unit string, read func()) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.on {
		return true
	}
	if now.Sub(w.readAt) >= waitingReadEvery {
		w.startRead(unit, read)
	}
	// Before the first answer the unit's unacked rows are not known: a
	// previous owner may have left it nearly full of rows waiting out their
	// delay. Until then no row waits, which costs a row the move; the count
	// is first read when the unit starts being consumed, so few are.
	if !w.known {
		return false
	}
	if w.pending+w.since < w.limit {
		w.since++
		return true
	}
	if !w.over {
		w.over = true
		slog.Warn("mq: a shard's unacked rows reached half its max_ack_pending; until they drop, a row handed back for a retry is deferred instead, so the shard's other tables are still delivered",
			"component", "nats", "unit", unit, "limit", w.limit)
	}
	return false
}

// startRead runs read on a goroutine of its own, unless one is out already.
// Under mu.
func (w *waitingRows) startRead(unit string, read func()) {
	if w.reading {
		return
	}
	w.reading, w.sinceAtRead = true, w.since
	go func() {
		defer observability.Crash("mq_consumer", slog.String("unit", unit))
		read()
	}()
}

// read takes in the server's count, or leaves the last one standing when
// err is set: the rows handed back since then keep counting on top of it.
// The answer covers the rows handed back before the read was started; the
// ones handed back while it was out may not be in it, and stay counted on top
// until the next read, which can count a row twice for that long and never
// misses one.
func (w *waitingRows) read(now time.Time, unit string, pending int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reading, w.readAt = false, now
	if err != nil {
		return
	}
	w.known = true
	w.pending, w.since = pending, w.since-w.sinceAtRead
	if w.over && w.pending+w.since < w.limit {
		w.over = false
		slog.Info("mq: a shard's unacked rows are under half its max_ack_pending again", "component", "nats", "unit", unit, "ack_pending", pending)
	}
}

// deferResult logs the first row of a run that could not be deferred, and the
// first that could after it.
func (w *waitingRows) deferResult(unit string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case err != nil && !w.failing:
		w.failing = true
		slog.Warn("mq: a row could not be deferred and was handed back with its delay instead; while that lasts the shard can reach its max_ack_pending and stop delivering",
			"component", "nats", "unit", unit, "error", err)
	case err == nil && w.failing:
		w.failing = false
		slog.Info("mq: rows are deferred again", "component", "nats", "unit", unit)
	}
}

// readWaiting reads how many rows the server counts against part's cap.
func (c *externalConsumer) readWaiting(part *consumerPart) {
	ctx, cancel := context.WithTimeout(c.ctx, waitingReadTimeout)
	defer cancel()
	info, err := part.h.Info(ctx)
	pending := 0
	if err == nil {
		pending = info.NumAckPending
	}
	part.waiting.read(time.Now(), part.unit.id(), pending, err)
}

// handBack is msg's delayed nak for a row of part: the delay itself while
// part's unacked rows are under their limit, and past it the row deferred
// and acked. nakDelay and ack are msg's own, which settle it: the row counts
// as held until then.
func (c *externalConsumer) handBack(part *consumerPart, m jetstream.Msg, nakDelay func(time.Duration) error, ack func() error) func(time.Duration) error {
	unit := part.unit.id()
	return func(d time.Duration) error {
		if d <= 0 || part.waiting.mayWait(time.Now(), unit, func() { c.readWaiting(part) }) {
			return nakDelay(d)
		}
		c.e.deferRow(m, func(stored bool, err error) {
			part.waiting.deferResult(unit, err)
			if err != nil {
				_ = nakDelay(d)
				return
			}
			// Counted once the stream says it stored the copy: not a row
			// deferred already, whose ack was lost and whose copy the stream
			// still knows.
			if stored {
				(*deferredRows.Load()).Add(c.ctx, 1, metric.WithAttributes(attribute.String("shard", unit)))
			}
			_ = ack()
		})
		return nil
	}
}

// handBackDeferred is msg's delayed nak for a row a deferred durable
// delivered: the delay asked for, doubled for each delivery the row has had
// from there, up to deferredMaxDelay. nakDelay is the server's own.
func handBackDeferred(m jetstream.Msg, nakDelay func(time.Duration) error) func(time.Duration) error {
	return func(d time.Duration) error {
		if meta, err := m.Metadata(); err == nil && d > 0 {
			d = deferredDelay(d, meta.NumDelivered)
		}
		return nakDelay(d)
	}
}

// deferredDelay is how long a deferred row delivered deliveries times waits
// for its next delivery when asked to wait d.
func deferredDelay(d time.Duration, deliveries uint64) time.Duration {
	if d >= deferredMaxDelay {
		return d
	}
	for i := uint64(1); i < deliveries && d < deferredMaxDelay; i++ {
		d *= 2
	}
	return min(d, deferredMaxDelay)
}

// deferRow stores m again in its stream, under its shard's deferred subject,
// and calls done with what came of it, on another goroutine unless it failed
// at once: stored is false when the stream already held this row's copy and
// dropped this one as a duplicate. The copy carries m's own headers (its trace, among them) and when
// its partition first accepted it, and none of the server's.
func (e *ExternalNATS) deferRow(m jetstream.Msg, done func(stored bool, err error)) {
	meta, err := m.Metadata()
	if err != nil {
		done(false, err)
		return
	}
	subj, ok := natsDeferredSubject(e.topo.Prefix, m.Subject())
	if !ok {
		done(false, errNotAShardSubject)
		return
	}
	out := nats.NewMsg(subj)
	out.Data = m.Data()
	for k, v := range m.Headers() {
		if !strings.HasPrefix(k, natsHeaderPrefix) {
			out.Header[k] = v
		}
	}
	if out.Header.Get(acceptedHeader) == "" {
		out.Header.Set(acceptedHeader, meta.Timestamp.UTC().Format(time.RFC3339Nano))
	}
	ack, err := e.deferJS.PublishMsgAsync(out,
		jetstream.WithMsgID(deferredIDPrefix+meta.Stream+"."+strconv.FormatUint(meta.Sequence.Stream, 10)),
		jetstream.WithExpectStream(meta.Stream),
		// Past the client's cap on stores awaiting an answer, wait for room
		// rather than fail: the caller's hold on its rows is what slows the
		// shard's fetches down to what the partition takes.
		jetstream.WithStallWait(e.topo.PublishTimeout),
	)
	if err != nil {
		done(false, err)
		return
	}
	go func() {
		defer observability.Crash("mq_consumer", slog.String("stream", meta.Stream))
		select {
		case stored := <-ack.Ok():
			done(stored == nil || !stored.Duplicate, nil)
		case err := <-ack.Err():
			// No answer within the publish timeout among them (deferJS).
			// Stored or not, the row is handed back, since no answer is no
			// proof it was stored. If it was, the row is in the partition
			// twice and may be written twice: only a next delivery that is
			// deferred too, within the stream's duplicate window, is dropped
			// under the same id.
			done(false, err)
		}
	}()
}
