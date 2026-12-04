// The worker's side of the queue's deferred rows (mq.Deferrer, #702), apart
// from worker.go so the e2e coverage gate, whose stack runs the embedded
// broker, which defers nothing, can leave it to the suites that do
// (.testcoverage.yml).

package ingest

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// deferredCounter counts the rows the worker moved off their delivery unit to
// their table's deferred queue (deferRows). Each is counted again, as
// inserted, when it is written from there.
var deferredCounter, _ = newDeferredCounter(otel.Meter("wavehouse-ingest"))

// newDeferredCounter builds the counter on m (a test builds it on its own
// meter).
func newDeferredCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_ingest_deferred_rows_total",
		metric.WithDescription("Rows the ingest worker moved off their shard to their table's deferred queue, to wait there for a ClickHouse that could not take them or for ingest limits to be adopted"),
	)
}

// deferredState is what a flush is told of its table's deferred rows.
type deferredState struct {
	// has is a table with rows on the deferred queue, or one that may have.
	has bool
	// read is whether the flush may read them back; a stop's may not.
	read bool
	// after is when they may next be read (flushOutcome.again): until then
	// the flush moves its batch behind them unread.
	after time.Time
	// limit, on a flush of no batch, is the time its INSERTs end by: the
	// deadline of a batch that waits behind it (tableBatcher.readsFirst).
	limit time.Time
}

// flushOutcome is what a flush left of its table on the deferred queue.
type flushOutcome struct {
	// deferred is whether the table has rows there: the flush moved some, or
	// did not read back all it found.
	deferred bool
	// again is how long until they are worth reading: the backoff that
	// turned the flush away, or nothing when the flush only ran out of time.
	again time.Duration
	// at, when set, is the time itself, and again is ignored: a flush that
	// only moved its batch behind rows not yet due keeps their time, however
	// long the move took.
	at time.Time
}

const (
	// deferredReadFor bounds how long one flush reads a table's deferred rows
	// back before it settles its own batch, so the batch is not kept in
	// memory, its ack wait running, behind a long backlog.
	deferredReadFor = time.Second
	// deferredRetry is how long a table's deferred rows are left alone after a
	// read that could not go on for a reason no backoff times: the broker did
	// not answer, or the tenant has no ingest limits adopted.
	deferredRetry = 5 * time.Second
	// deferredSettle is how long a flush that has read every deferred row it
	// could fetch waits for the acks of the ones it wrote to land, and
	// deferredPoll how often it looks: the table is drained only once they
	// have.
	deferredSettle = 500 * time.Millisecond
	deferredPoll   = 25 * time.Millisecond
	// deferredHandBack is how long a table's deferred rows are left alone
	// after some were handed back with no backoff behind them (the flush ran
	// out of time, or the read did with rows in hand): a hand-back is not
	// awaited, and a fetch that reached the queue ahead of it would be given
	// the rows behind them. A backoff's least wait.
	deferredHandBack = retryBase / 2
	// deferredElsewhereWait is how long a table whose unit this process
	// holds, but whose deferred rows are not its own to read yet, is left
	// before it asks again: the claims find a unit theirs alone within a
	// tick.
	deferredElsewhereWait = time.Second
	// deferredFetchGrace is how far past its bound a fetch of deferred rows
	// can run when the broker is slow to end the pull: the client reads what
	// the server sent for a second after the wait it asked for, so that no
	// row is dropped on its way. A flush keeps that much clear of the time
	// its batch's INSERT needs.
	deferredFetchGrace = time.Second + 100*time.Millisecond
	// deferredScanEvery is how often the worker lists the tables with deferred
	// rows.
	deferredScanEvery = 5 * time.Second
	// retryDeferred is the retry reason of rows handed back because their table
	// has rows on the deferred queue ahead of them and they could not be moved
	// behind those.
	retryDeferred = "deferred"
)

// What a read of a table's deferred rows found (readDeferred).
const (
	// deferredDrained: none is left, fetched or not.
	deferredDrained = iota
	// deferredWaiting: some are, and could not be written yet.
	deferredWaiting
	// deferredElsewhere: the table's unit is another process's now, and so are
	// its deferred rows.
	deferredElsewhere
)

// readDeferred writes the rows on tenant id's table's deferred queue, oldest
// first, until none is left, until ends the read, or a batch cannot be
// written: then the rows not written stay deferred (keepDeferred), and again
// and reason are the wait the failure asks for and its retry reason. Nothing
// is fetched while the table's ClickHouse is backing off, so a table that
// stays refused costs the broker nothing until its backoff lets a probe
// through, and that probe is a fetch of deferred rows. limit, when set, is
// when the read's INSERTs end at the latest (writeBatch).
//
// The rows are written in batches of the tenant's byte target, as the
// table's own are (Limits.MaxBatchBytes, tableBatcher.add): a batch takes
// rows until their JSON reaches it, so it passes it by less than one row.
// Each fetch asks for the rows the target still has room for at the width of
// the rows read so far, the first for one row, and never for more than the
// consumer's prefetch; rows fetched past the target, wider than that guess,
// open the next batch.
func (w *IngestWorker) readDeferred(ctx context.Context, id tenant.ID, tableName string, t chconn.Target, until, limit time.Time) (state int, again time.Duration, reason string) {
	table := mq.Topic{Tenant: id, Table: tableName}
	var (
		settleBy time.Time
		// fetched is the rows read and in no batch yet, batch the one being
		// filled, of bytes of row JSON, whose oldest row was received at
		// started; rows and width count every row read, for the width the
		// next fetch is sized by.
		fetched, batch     []parsedMsg
		started            time.Time
		bytes, rows, width int
	)
	// keep hands everything read and not written back, in order.
	keep := func(unwritten []parsedMsg, wait time.Duration, reason string) (int, time.Duration, string) {
		if w.keepDeferred(ctx, tableName, slices.Concat(unwritten, fetched), reason) {
			// A row whose hand-back failed comes back only once its ack wait
			// is out, and the rows behind it must not be read before it.
			wait = max(wait, w.consumer.AckWait)
		}
		return deferredWaiting, wait, reason
	}
	for {
		lim, ok := w.limits(id)
		if len(batch) == 0 && len(fetched) == 0 {
			if t.URL != "" {
				if !ok {
					return deferredWaiting, deferredRetry, "unconfigured"
				}
				if wait, waiting := w.backoffs.waiting(func() chconn.Target { return t }, tableName, w.clock(), func() time.Duration { return lim.RetryBackoffMax }); waiting {
					return deferredWaiting, wait, "backoff"
				}
			}
			if !w.clock().Before(until) {
				return deferredWaiting, 0, retryDeferred
			}
		}
		drained, fetchedNow := false, 0
		if len(fetched) == 0 {
			n := 1
			if rows > 0 {
				each := max(1, width/rows)
				n = min(max(1, (lim.MaxBatchBytes-bytes+each-1)/each), max(1, w.consumer.Prefetch))
			}
			// The read's own bound is the fetch's too: a broker slow to
			// answer does not take the time kept for the batch's INSERT.
			fetchCtx, cancel := context.WithTimeout(ctx, max(until.Sub(w.clock()), time.Millisecond))
			msgs, none, err := w.deferrer.FetchDeferred(fetchCtx, table, n)
			cancel()
			if err != nil {
				// What the batch holds goes back first, to stay ahead.
				state, wait, _ := keep(batch, deferredRetry, retryDeferred)
				if errors.Is(err, errDeferredElsewhere) {
					return deferredElsewhere, 0, retryDeferred
				}
				w.warnDeferred(ctx, "deferred rows could not be read; they stay deferred and are read again", id, tableName, err)
				return state, wait, retryDeferred
			}
			drained, fetchedNow = none, len(msgs)
			for _, m := range msgs {
				if pm, ok := w.parseMsg(ctx, m); ok {
					fetched = append(fetched, pm)
					rows, width = rows+1, width+len(pm.row)
				}
			}
		}
		// Into the batch, up to the target: one row at least.
		for len(fetched) > 0 && (len(batch) == 0 || bytes < lim.MaxBatchBytes) {
			pm := fetched[0]
			fetched = fetched[1:]
			if at := pm.msg.Timestamp; len(batch) == 0 || at.Before(started) {
				started = at
			}
			batch = append(batch, pm)
			bytes += len(pm.row)
		}
		if fetchedNow > 0 && len(fetched) == 0 && bytes < lim.MaxBatchBytes && w.clock().Before(until) {
			continue // room in the batch, and maybe rows to fill it
		}
		if len(batch) > 0 {
			unwritten, wait, reason := w.writeBatch(ctx, t, tableName, batch, lim, ok, started, false, limit, true)
			batch, bytes, settleBy = nil, 0, time.Time{}
			if len(unwritten) > 0 {
				return keep(unwritten, wait, reason)
			}
			if len(fetched) > 0 && !w.clock().Before(until) {
				return keep(nil, deferredHandBack, retryDeferred)
			}
			continue
		}
		if drained {
			return deferredDrained, 0, ""
		}
		if fetchedNow > 0 {
			continue // none of them readable: parked or dropped (parseMsg)
		}
		// Fetched and not settled: the acks of the rows just written are
		// landing, or another reader has them.
		if settleBy.IsZero() {
			settleBy = time.Now().Add(deferredSettle)
		}
		if !time.Now().Before(settleBy) {
			return deferredWaiting, deferredRetry, retryDeferred
		}
		time.Sleep(deferredPoll)
	}
}

// keepDeferred hands rows read from the deferred queue, and not written, back
// to it, with no delay: the queue then returns them ahead of the table's rows
// it has not handed out yet, so whenever the table is next read, its oldest
// rows come first. The backoff decides when that is (readDeferred), where a
// delay on the rows themselves would let a read that came sooner fetch the
// newer rows first and write the table out of order. The nak is not awaited:
// the wait before the table's next read, half a second at least
// (deferredHandBack, or a backoff's), is what lets it land first. It reports
// whether a nak failed: that row, and the rows after it, which are then not
// handed back either, are fetched again only once their ack wait is out.
// reason labels the retry counter, as in retryLater.
func (w *IngestWorker) keepDeferred(ctx context.Context, tableName string, msgs []parsedMsg, reason string) (failed bool) {
	if len(msgs) == 0 {
		return false
	}
	for i, pm := range msgs {
		if err := pm.msg.Nak(); err != nil {
			// The rows behind it are left as they are, unsettled like it:
			// handed back, they would be queued at once, ahead of this one
			// when its ack wait runs out. All of them are due together
			// then, and the queue delivers them oldest first.
			failed = true
			slog.ErrorContext(ctx, "nak of a deferred row failed; it and the rows read after it are fetched again after the ack wait, and their table is not read until then",
				"tenant", pm.tenant, "table", tableName, "rows", len(msgs)-i, "error", err)
			break
		}
	}
	retryCounter.Add(ctx, int64(len(msgs)), observability.MetricAttrs(ctx,
		attribute.String("table", tableName),
		attribute.String("reason", reason),
	))
	return failed
}

// deferredEpoch numbers this process's hold on tenant id's table's delivery
// unit: over shard claims (claimed), the take of the unit, and 0 for a unit
// this process does not hold; 1 over any other queue that defers, whose
// rows this process receives for as long as it runs; 0 over one that does
// not. A table's batcher looks for deferred rows once per epoch
// (hasDeferred), before its first flush under it: rows a process that held
// the unit before deferred, which the scan has not listed yet, would
// otherwise be written after the batch's.
func (w *IngestWorker) deferredEpoch(id tenant.ID, tableName string) (epoch uint64, claimed bool) {
	if w.deferrer == nil {
		return 0, false
	}
	if e, ok := w.deferrer.(interface{ DeferredEpoch(mq.Topic) uint64 }); ok {
		return e.DeferredEpoch(mq.Topic{Tenant: id, Table: tableName}), true
	}
	return 1, false
}

// hasDeferred reports whether tenant id's table has rows on the deferred
// queue. A queue that cannot say is taken to have some: the flush then reads
// the table's deferred rows, and learns it from that.
func (w *IngestWorker) hasDeferred(ctx context.Context, id tenant.ID, tableName string) bool {
	has, err := w.deferrer.HasDeferred(ctx, mq.Topic{Tenant: id, Table: tableName})
	if err != nil {
		w.warnDeferred(ctx, "a table's deferred rows could not be looked for; its flush reads them instead", id, tableName, err)
		return true
	}
	return has
}

// errDeferredElsewhere is FetchDeferred's answer for a table whose unit this
// process does not hold (shard claims): its deferred rows are the unit's
// owner's to read.
var errDeferredElsewhere = errors.New("the table's deferred rows are another process's")

// deferRows moves rows the worker could not write to their table's deferred
// queue, in order, and acks the ones it stored off their delivery unit, so
// they stop counting against the unit's cap on unsettled rows, which every
// table of the unit shares (mq.Deferrer). The ones it could not store, and all
// of them over a queue that cannot defer, are handed back for a redelivery no
// sooner than wait, under reason (retryLater). It reports whether any row was
// stored.
func (w *IngestWorker) deferRows(ctx context.Context, tableName string, msgs []parsedMsg, wait time.Duration, reason string) bool {
	if len(msgs) == 0 {
		return false
	}
	if w.deferrer == nil {
		w.retryLater(ctx, tableName, msgs, wait, reason)
		return false
	}
	raw := make([]*mq.Message, len(msgs))
	for i, pm := range msgs {
		raw[i] = pm.msg
	}
	stored, err := w.deferrer.Defer(context.WithoutCancel(ctx), raw)
	// Every row stored is acked, one behind a row that was not included: left
	// on its unit too, it would be written from both places.
	var kept, back []parsedMsg
	for i, pm := range msgs {
		if i < len(stored) && stored[i] {
			kept = append(kept, pm)
		} else {
			back = append(back, pm)
		}
	}
	if len(back) > 0 {
		w.warnDeferred(ctx, "rows could not be moved to the deferred queue; they go back to their shard, where they count against its max_ack_pending until they are written", msgs[0].tenant, tableName, err)
		w.retryLater(ctx, tableName, back, wait, reason)
	}
	if len(kept) == 0 {
		return false
	}
	deferredCounter.Add(ctx, int64(len(kept)), observability.MetricAttrs(ctx, attribute.String("table", tableName)))
	// Acked in the background like a written batch's (handleSuccess). A row
	// whose ack fails comes back from its unit and is deferred again, which the
	// deferred queue stores once inside its duplicate window.
	w.ackWg.Go(func() {
		defer observability.Crash("ingest_worker", slog.String("tenant", kept[0].tenant.String()), slog.String("table", tableName))
		var acks sync.WaitGroup
		for _, pm := range kept {
			acks.Go(func() {
				defer observability.Crash("ingest_worker", slog.String("tenant", pm.tenant.String()), slog.String("table", tableName))
				if err := pm.msg.DoubleAck(context.WithoutCancel(ctx)); err != nil {
					slog.ErrorContext(context.WithoutCancel(ctx), "double ack failed for a deferred row; it comes back from its shard and is deferred again", "error", err, "tenant", pm.tenant, "table", tableName)
				}
			})
		}
		acks.Wait()
	})
	return true
}

// warnDeferred logs a failure of the deferred queue, at most once per
// outageLogEvery across the tables: one outage of it fails every flush of
// every table that has rows to move or to read.
func (w *IngestWorker) warnDeferred(ctx context.Context, msg string, id tenant.ID, tableName string, err error) {
	now := time.Now().UnixNano()
	if last := w.deferredWarned.Load(); now-last < int64(outageLogEvery) || !w.deferredWarned.CompareAndSwap(last, now) {
		return
	}
	slog.WarnContext(ctx, msg, "tenant", id, "table", tableName, "error", err)
}

// scanDeferred lists the tables with rows on the deferred queue that are this
// process's to write, at once and then every deferredScanEvery until ctx is
// done, and hands each non-empty list to found.
func (w *IngestWorker) scanDeferred(ctx context.Context, found chan<- []mq.Topic) {
	tick := time.NewTicker(deferredScanEvery)
	defer tick.Stop()
	for {
		lctx, cancel := context.WithTimeout(ctx, deferredScanEvery)
		tables, err := w.deferrer.DeferredTables(lctx)
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			w.warnDeferred(ctx, "the tables with deferred rows could not be listed; one deferred by a process that is gone waits for the next listing", "", "", err)
		case len(tables) > 0:
			select {
			case found <- tables:
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
	}
}
