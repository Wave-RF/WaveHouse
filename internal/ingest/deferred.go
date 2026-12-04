// The worker's side of the queue's deferred rows (mq.Deferrer, #702), apart
// from worker.go so the e2e coverage gate, whose stack runs the embedded
// broker, which defers nothing, can leave it to the suites that do
// (.testcoverage.yml).

package ingest

import (
	"context"
	"errors"
	"log/slog"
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

// flushOutcome is what a flush left of its table on the deferred queue.
type flushOutcome struct {
	// deferred is whether the table has rows there: the flush moved some, or
	// did not read back all it found.
	deferred bool
	// again is how long until they are worth reading: the backoff that
	// turned the flush away, or nothing when the flush only ran out of time.
	again time.Duration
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
	// after some were handed back with no backoff behind them: a hand-back is
	// not awaited, and a fetch that reached the queue ahead of it would be
	// given the rows behind them. A backoff's least wait.
	deferredHandBack = retryBase / 2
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
// through, and that probe is a fetch of deferred rows.
//
// The rows are written in batches of the tenant's byte target, as the
// table's own are (Limits.MaxBatchBytes, tableBatcher.add): a batch is
// fetched in as many fetches as it takes to reach it, each asking for the
// rows the target still has room for at the width of the rows read so far,
// the first for one row, and never for more than the consumer's prefetch. So
// a batch passes the target by less than a row of that width, however wide
// the rows are.
func (w *IngestWorker) readDeferred(ctx context.Context, id tenant.ID, tableName string, t chconn.Target, until time.Time) (state int, again time.Duration, reason string) {
	table := mq.Topic{Tenant: id, Table: tableName}
	var (
		settleBy time.Time
		batch    []parsedMsg
		started  time.Time
		// bytes is the batch's rows' JSON; rows and width count every row
		// read, for the width the next fetch is sized by.
		bytes, rows, width int
	)
	for {
		lim, ok := w.limits(id)
		if len(batch) == 0 {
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
		limit := 1
		if rows > 0 {
			each := max(1, width/rows)
			limit = min(max(1, (lim.MaxBatchBytes-bytes+each-1)/each), max(1, w.consumer.Prefetch))
		}
		msgs, drained, err := w.deferrer.FetchDeferred(ctx, table, limit)
		if err != nil {
			// What the batch holds goes back first, to stay ahead.
			w.keepDeferred(ctx, tableName, batch, retryDeferred)
			if errors.Is(err, errDeferredElsewhere) {
				return deferredElsewhere, 0, retryDeferred
			}
			w.warnDeferred(ctx, "deferred rows could not be read; they stay deferred and are read again", id, tableName, err)
			return deferredWaiting, deferredRetry, retryDeferred
		}
		for _, m := range msgs {
			if len(batch) == 0 || m.Timestamp.Before(started) {
				started = m.Timestamp
			}
			if pm, ok := w.parseMsg(ctx, m); ok {
				batch = append(batch, pm)
				bytes += len(pm.row)
				rows, width = rows+1, width+len(pm.row)
			}
		}
		if len(msgs) > 0 && bytes < lim.MaxBatchBytes && w.clock().Before(until) {
			continue // room in the batch, and maybe rows to fill it
		}
		if len(batch) > 0 {
			unwritten, wait, reason := w.writeBatch(ctx, t, tableName, batch, lim, ok, started, false)
			if len(unwritten) > 0 {
				w.keepDeferred(ctx, tableName, unwritten, reason)
				return deferredWaiting, wait, reason
			}
			if reason == retryDeadline {
				// The flush handed the rows it ran out of time for back
				// itself, with no backoff to keep the next fetch away
				// until that has landed.
				return deferredWaiting, deferredHandBack, reason
			}
			batch, bytes, settleBy = nil, 0, time.Time{}
			continue
		}
		if drained {
			return deferredDrained, 0, ""
		}
		if len(msgs) > 0 {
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
// to it, with no delay: the queue then returns them ahead of the table's
// rows it has not handed out yet, so whenever the table is next read, its
// oldest rows come first. The backoff decides when that is (readDeferred),
// where a delay on the rows themselves would let a read that came sooner
// fetch the newer rows first and write the table out of order. The nak is
// not awaited: the backoff's wait, half a second at least, is what lets it
// land before the next fetch, and deferredHandBack where no backoff opened. reason labels the retry counter, as in
// retryLater.
func (w *IngestWorker) keepDeferred(ctx context.Context, tableName string, msgs []parsedMsg, reason string) {
	if len(msgs) == 0 {
		return
	}
	for _, pm := range msgs {
		if err := pm.msg.Nak(); err != nil {
			slog.ErrorContext(ctx, "nak of a deferred row failed; it is fetched again after the ack wait instead", "tenant", pm.tenant, "table", tableName, "error", err)
		}
	}
	retryCounter.Add(ctx, int64(len(msgs)), observability.MetricAttrs(ctx,
		attribute.String("table", tableName),
		attribute.String("reason", reason),
	))
}

// deferredEpoch numbers this process's hold on tenant id's table's delivery
// unit: over shard claims, the take of the unit (0 while this process does
// not hold it), and 1 over any other queue that defers, whose rows this
// process receives for as long as it runs. A table's batcher looks for
// deferred rows once per epoch (hasDeferred), before its first flush under
// it: rows a process that held the unit before deferred, which the scan has
// not listed yet, would otherwise be written after the batch's.
func (w *IngestWorker) deferredEpoch(id tenant.ID, tableName string) uint64 {
	if w.deferrer == nil {
		return 0
	}
	if e, ok := w.deferrer.(interface{ DeferredEpoch(mq.Topic) uint64 }); ok {
		return e.DeferredEpoch(mq.Topic{Tenant: id, Table: tableName})
	}
	return 1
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
