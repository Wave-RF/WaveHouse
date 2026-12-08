// Putting a row back on its partition (#702), apart from external_consumer.go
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
// with a delay is stored again at the end of its own partition, under its own
// subject, and acked: it stops counting toward the cap, and the rows behind
// it are delivered. It comes round again in its turn, with no delay of the
// broker's, so each is put back no sooner than putBackEvery after it was
// last stored: a few rows past the half are stored again once in that time
// each, where they would otherwise go round as fast as the shard delivers. A
// backlog the shard takes longer than that to pass over is stored again each
// time the shard reaches it, for as long as the outage lasts. Order within a
// table is not kept, which a delayed redelivery never kept either. The
// stream republishes the copy to the live subject as it does every row it
// stores; the live feed drops it there, and a replay leaves out one accepted
// before the time it was asked for (live.go, replay.go), by the accepted
// time only a copy carries on an ingest stream. A replay also reads what a
// partition stored while it read the waiting rows, for the rows put back
// ahead of it (replaySource.movedOn).
//
// A row can be written twice, as after any lost ack: when the ack of a row
// put back is lost, or its store got no answer in time and was stored all
// the same, and the row's next delivery is written rather than put back
// again.
//
// A row is stored again before it is acked, so it needs room: a table at its
// max_msgs_per_subject, or a full partition, takes no row back, and the row is
// handed back with its delay as before.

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
	// putBackIDPrefix leads the Nats-Msg-Id a row is put back under, then the
	// stream and sequence it was stored at: a redelivery of a row already put
	// back, whose ack was lost, is a duplicate the partition drops.
	putBackIDPrefix = "putback."
	// waitingShare is the part of a unit's max_ack_pending its unacked rows
	// may reach before a row handed back with a delay is put back instead:
	// one in waitingShare.
	waitingShare = 2
	// putBackEvery is the least time between two stores of one row.
	putBackEvery = time.Second
	// waitingReadEvery is how often a unit handing rows back reads how many
	// the server counts against its cap, and waitingReadTimeout bounds one
	// read.
	waitingReadEvery   = time.Second
	waitingReadTimeout = 5 * time.Second
	// natsHeaderPrefix leads the headers the server and its client set on a
	// message: none is carried onto the row stored again.
	natsHeaderPrefix = "Nats-"
)

// putBackRows counts the rows put back on their partition, by shard. Swapped
// only by UsePutBackMeter.
var putBackRows atomic.Pointer[metric.Int64Counter]

func init() {
	c, _ := newPutBackCounter(otel.Meter("wavehouse-mq"))
	putBackRows.Store(&c)
}

func newPutBackCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_mq_rows_put_back_total",
		metric.WithDescription("Rows a shard handed back for a retry that were stored again at the end of their partition and acked, because the shard's unacked rows had reached half its max_ack_pending (external NATS only)"),
	)
}

// UsePutBackMeter counts rows put back on m until restore is called, so a
// test can read them from a meter of its own.
func UsePutBackMeter(m metric.Meter) (restore func(), err error) {
	c, err := newPutBackCounter(m)
	if err != nil {
		return nil, err
	}
	prev := putBackRows.Swap(&c)
	return func() { putBackRows.Store(prev) }, nil
}

// waitingRows is what a unit knows of the rows counted against its cap: the
// server's count at the last read, and the rows this process has handed back
// with a delay since. The sum is never under the truth for long: a row
// settled since the read is still in it, until the next read.
type waitingRows struct {
	// limit is how many unacked rows the unit may have before a row handed
	// back with a delay is put back instead, 0 for no limit.
	limit int

	mu sync.Mutex
	// pending is the server's count at readAt; since the rows handed back
	// with a delay after it.
	pending, since int
	readAt         time.Time
	reading        bool
	// over is whether the last answer was that the unit is at its limit, and
	// failing whether the last row could not be put back: each logs once.
	over, failing bool
}

// mayWait reports whether one more row may wait out a retry under the unit's
// cap, its unacked rows being under the limit, and counts it if so. read is started, on a goroutine of its own, when
// the server's count is older than waitingReadEvery.
func (w *waitingRows) mayWait(now time.Time, unit string, read func()) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.limit <= 0 {
		return true
	}
	if !w.reading && now.Sub(w.readAt) >= waitingReadEvery {
		w.reading = true
		go func() {
			defer observability.Crash("mq_consumer", slog.String("unit", unit))
			read()
		}()
	}
	if w.pending+w.since < w.limit {
		w.since++
		return true
	}
	if !w.over {
		w.over = true
		slog.Warn("mq: a shard's unacked rows reached half its max_ack_pending; until they drop, a row handed back for a retry is put at the end of its partition instead, so the shard's other tables are still delivered",
			"component", "nats", "unit", unit, "limit", w.limit)
	}
	return false
}

// read takes in the server's count, or leaves the last one standing when
// err is set: the rows handed back since then keep counting on top of it.
func (w *waitingRows) read(now time.Time, unit string, pending int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.reading, w.readAt = false, now
	if err != nil {
		return
	}
	w.pending, w.since = pending, 0
	if w.over && pending < w.limit {
		w.over = false
		slog.Info("mq: a shard's unacked rows are under half its max_ack_pending again", "component", "nats", "unit", unit, "ack_pending", pending)
	}
}

// putBackResult logs the first row of a run that could not be put back, and
// the first that could after it.
func (w *waitingRows) putBackResult(unit string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case err != nil && !w.failing:
		w.failing = true
		slog.Warn("mq: a row could not be put back on its partition and was handed back with its delay instead; while that lasts the shard can reach its max_ack_pending and stop delivering",
			"component", "nats", "unit", unit, "error", err)
	case err == nil && w.failing:
		w.failing = false
		slog.Info("mq: rows are put back on their partition again", "component", "nats", "unit", unit)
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
// part's unacked rows are under their limit, and past it the row put back on
// its partition and acked, once putBackEvery has passed since it was stored.
// nakDelay and ack are msg's own, which settle it: the row counts as held
// until then.
func (c *externalConsumer) handBack(part *consumerPart, m jetstream.Msg, nakDelay func(time.Duration) error, ack func() error) func(time.Duration) error {
	unit := part.unit.id()
	return func(d time.Duration) error {
		if d <= 0 || part.waiting.mayWait(time.Now(), unit, func() { c.readWaiting(part) }) {
			return nakDelay(d)
		}
		put := func() {
			defer observability.Crash("mq_consumer", slog.String("unit", unit))
			c.e.putBack(m, func(err error) {
				part.waiting.putBackResult(unit, err)
				if err != nil {
					_ = nakDelay(d)
					return
				}
				(*putBackRows.Load()).Add(c.ctx, 1, metric.WithAttributes(attribute.String("shard", unit)))
				_ = ack()
			})
		}
		if wait := sinceStored(m, time.Now()); wait > 0 {
			time.AfterFunc(wait, put)
			return nil
		}
		put()
		return nil
	}
}

// sinceStored is how long m has still to wait before it may be stored again:
// what is left of putBackEvery since its stream stored it, by the server's
// clock against this process's, so never more than putBackEvery.
func sinceStored(m jetstream.Msg, now time.Time) time.Duration {
	meta, err := m.Metadata()
	if err != nil {
		return 0
	}
	return min(putBackEvery, meta.Timestamp.Add(putBackEvery).Sub(now))
}

// putBack stores m again at the end of its stream, under its subject, and
// calls done with what came of it, on another goroutine unless it failed at
// once. The copy carries m's own headers (its trace, among them) and when
// its partition first accepted it, and none of the server's.
func (e *ExternalNATS) putBack(m jetstream.Msg, done func(error)) {
	meta, err := m.Metadata()
	if err != nil {
		done(err)
		return
	}
	out := nats.NewMsg(m.Subject())
	out.Data = m.Data()
	for k, v := range m.Headers() {
		if !strings.HasPrefix(k, natsHeaderPrefix) {
			out.Header[k] = v
		}
	}
	if out.Header.Get(acceptedHeader) == "" {
		out.Header.Set(acceptedHeader, meta.Timestamp.UTC().Format(time.RFC3339Nano))
	}
	ack, err := e.putBackJS.PublishMsgAsync(out,
		jetstream.WithMsgID(putBackIDPrefix+meta.Stream+"."+strconv.FormatUint(meta.Sequence.Stream, 10)),
		jetstream.WithExpectStream(meta.Stream),
		// Past the client's cap on stores awaiting an answer, wait for room
		// rather than fail: the caller's hold on its rows is what slows the
		// shard's fetches down to what the partition takes.
		jetstream.WithStallWait(e.topo.PublishTimeout),
	)
	if err != nil {
		done(err)
		return
	}
	go func() {
		defer observability.Crash("mq_consumer", slog.String("stream", meta.Stream))
		select {
		case <-ack.Ok():
			done(nil)
		case err := <-ack.Err():
			// No answer within the publish timeout among them (putBackJS).
			// Stored or not, the row is handed back, since no answer is no
			// proof it was stored. If it was, the row is in the partition
			// twice and may be written twice: only a next delivery that is
			// put back too, within the stream's duplicate window, is
			// dropped under the same id.
			done(err)
		}
	}()
}
