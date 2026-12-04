package ingest

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/cache"
	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Queue is what the worker needs from the MQ: a durable consumer on the
// ingest queue, somewhere to park what it cannot write, and somewhere to
// record what it wrote, for replay. mq.Broker satisfies it.
type Queue interface {
	mq.ConsumerManager
	mq.DeadLetterer
	mq.Recorder
}

// A parsedMsg with no msg is not a row: it tells a table's loop that the
// table has rows on the deferred queue (tableBatcher.adopt).
type parsedMsg struct {
	msg       *mq.Message
	tenant    tenant.ID // whose table it is: the topic the message arrived on names it (#583)
	tableName string    // with tenant, the routing key for per-tenant-table batching; raw (unencoded) name
	scope     string
	columns   []string        // envelope column names, in declaration order
	colSig    string          // columns joined; the within-table batch key
	row       json.RawMessage // one JSONCompactEachRow line, no trailing newline
}

// columnSignature renders a column list as a map key. The separator is a byte
// that cannot appear in a ClickHouse identifier's UTF-8 encoding, so no pair of
// distinct column lists can collide on it.
func columnSignature(cols []string) string {
	return strings.Join(cols, "\x00")
}

type IngestWorker struct {
	// queue is where a row the worker cannot write is parked, and where a
	// written one is recorded before its ack, so a replay still finds it once
	// the queue has let it go (handleSuccess).
	queue interface {
		mq.DeadLetterer
		mq.Recorder
	}
	// deferrer is the queue as one that can defer rows, nil for a queue that
	// cannot: where the rows of a table whose ClickHouse cannot take them
	// wait, off the delivery unit they shared with other tables
	// (mq.Deferrer).
	deferrer mq.Deferrer
	// failed carries the one error that ends the worker on its own — the
	// consumer could not start, or delivery ended underneath it. Buffered so
	// the dispatch loop never blocks on a caller that has already gone.
	failed chan error
	// clients follows the target's TLS config: one client per config,
	// replaced when a reload changes it (chconn.HTTPClients).
	clients *chconn.HTTPClients
	cache   cache.Cache
	// target resolves a tenant's ClickHouse HTTP wiring per insert
	// (chconn.Pools.Target in production) so a settings reload that
	// re-points the tenant applies to the next flush; the zero Target is a
	// tenant on no pool, whose batch goes to the dead-letter decision whole
	// (parkBatch).
	target func(tenant.ID) chconn.Target
	// limits resolves a tenant's batch limits (internal/app, from the
	// tenant's config.json), read when a table's batch starts, so a settings
	// reload applies to the next batch. false is a tenant with none: one no
	// longer served, whose rows are parked like a tenant's on no pool
	// (parkBatch), or one served whose values were refused at adoption,
	// whose rows go back to the queue until a reload adopts valid ones
	// (tableBatcher.add).
	limits func(tenant.ID) (Limits, bool)
	// consumer is what the durable consumer was created with; its Prefetch
	// also sizes the channels between delivery and the batches.
	consumer ConsumerSettings
	// dlqEnabled reports, per tenant table, whether a row ClickHouse still
	// rejects after row-by-row isolation — or every row of a batch with no
	// ClickHouse connection — is parked on the DLQ (settings.Store.DLQFor in production;
	// nil means always). Resolved at the moment of the failure
	// under the row's own tenant — the one its topic names — so a settings
	// reload applies to the next poison row without a restart.
	dlqEnabled func(id tenant.ID, table string) bool

	// backoffs holds one retry backoff per ClickHouse pool: a batch that
	// meets an unavailable ClickHouse is handed back to the MQ for a delayed
	// redelivery, and every table on that pool waits out the same backoff.
	backoffs backoffs
	// now reads the clock for the backoffs and the flush deadlines; nil is
	// time.Now (tests set it).
	now func() time.Time
	// deferredWarned is when a failure of the deferred queue was last logged,
	// in Unix nanoseconds (warnDeferred).
	deferredWarned atomic.Int64

	// wg tracks the dispatch loop; ackWg tracks backgrounded DoubleAck goroutines.
	// Separate so shutdown can drain inserts (wg → tableWg) before waiting on the
	// fsync-bound acks, without an ackWg.Add racing its Wait — see dispatchLoop.
	wg    sync.WaitGroup
	ackWg sync.WaitGroup
}

// poisonCounter counts envelopes the worker could not read, by what became of
// each: disposition="parked" was republished to the DLQ and is recoverable,
// disposition="dropped" was acked and discarded because the DLQ is switched off
// for the table and is a row that no longer exists anywhere.
//
// Both dispositions are counted because a non-zero rate right after an upgrade
// means the ingest queue was not drained first, and that is true whichever way
// the switch was set — an operator watching for a missed drain should not have
// to know the table's DLQ setting to see it.
//
// Counted once the envelope is actually parked or actually acked, never once it
// is merely rejected: a DLQ outage and a failed ack both leave the message in
// the stream, unacked and due for redelivery. Counting at rejection would score
// the same envelope again on every retry, and would report it as parked or as
// gone for good while it was still sitting in the queue.
var poisonCounter, _ = newPoisonCounter(otel.Meter("wavehouse-ingest"))

// newPoisonCounter builds the counter on m (a test builds it on its own meter).
func newPoisonCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_ingest_poison_total",
		metric.WithDescription("Ingest envelopes the worker could not read, by disposition: parked on the DLQ, or acked and dropped where the DLQ is disabled for the table"),
	)
}

// retryCounter counts rows handed back to the MQ for a retry, by reason: the
// chconn.Class of the failure when ClickHouse could not take them
// (unavailable, denied, unknown), backoff for rows turned away without a try
// while their pool was backing off, unconfigured for the rows of a served
// tenant with no ingest limits adopted, deadline for the rows a flush had not
// written when its batch's ack wait was nearly out (flushDeadline), or
// deferred for rows whose table has rows on the deferred queue ahead of them.
// A sustained rate is an outage, a refused config.json, or flushes that take
// longer than the ack wait allows, holding rows in the queue; none of them
// reach the DLQ. Over a queue that can defer rows, a row ClickHouse could not
// take is moved there instead and counted by deferredCounter, so it is counted
// here only when it could not be moved, or when it was read back from there
// and still could not be written.
var retryCounter, _ = newRetryCounter(otel.Meter("wavehouse-ingest"))

// newRetryCounter builds the counter on m (a test builds it on its own meter).
func newRetryCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_ingest_retries_total",
		metric.WithDescription("Rows handed back to the ingest queue for a retry — ClickHouse could not take them, their tenant has no ingest limits adopted, their flush ran out of the ack wait, or their table has deferred rows ahead of them — by reason"),
	)
}

// Limits is one tenant's batching, from its settings (ingest.* in its
// config.json): the two flush triggers of each of its tables' batches, read
// at each batch's first row.
type Limits struct {
	// MaxBatchBytes flushes a batch once its rows' JSON — each envelope's
	// row, one JSONCompactEachRow line, so an estimate of the uncompressed
	// INSERT body — reaches it. A "try to flush" threshold, not a hard cap:
	// rows that arrive while a flush is in flight coalesce into the next
	// batch, which can pass it. The tenant's tables share what the consumer
	// delivers unacked (ConsumerSettings.MaxAckPending; under nats the
	// shard's share of it), so a target its busy tables' batches cannot reach
	// together within that budget is reached by the timer alone, and the
	// tenant is written at most the budget per MaxBatchWait meanwhile.
	MaxBatchBytes int
	// MaxBatchWait flushes a batch this long after its first row.
	MaxBatchWait time.Duration
	// InsertTimeout is the deadline of each INSERT the batch's flush sends
	// (clickhouse.insert_timeout), row-by-row isolation included; 0 is
	// none. A timed-out insert is retried with backoff like any other
	// failure to take it. An INSERT that starts with less than this left of
	// its batch's ack wait runs under what is left (flushDeadline), and one
	// that times out on it goes back to the queue at once, with no backoff.
	InsertTimeout time.Duration
	// RetryBackoffMax caps the backoff a ClickHouse that cannot take the
	// tenant's inserts is retried under (ingest.retry_backoff_max): the
	// delay doubles from a second up to it. The backoff is per pool, which
	// the tenants on one ClickHouse tuple share: a window opens under the
	// cap of the tenant whose flush met the failure, and any tenant whose
	// rows meet it cuts it to its own, so none waits longer than its own
	// cap (backoff.adopt).
	RetryBackoffMax time.Duration
}

// ConsumerSettings is what the worker asks of the queue's durable consumer,
// the same on either backend: boot config's mq.ack_wait, mq.max_ack_pending
// and mq.prefetch, one value per process (internal/app). A zero field takes
// mq's default, which is what boot config defaults to. Invariants: Prefetch
// ≤ MaxAckPending (config.Validate), and AckWait less FlushMargin(AckWait)
// > a tenant's Limits.MaxBatchWait + Limits.InsertTimeout, checked when the
// tenant's settings are adopted (internal/app). That rule bounds a batch's own wait
// plus one INSERT, the common case. The paths that add INSERT deadlines — a
// batch queued behind its table's in-flight flush, a flush of several column
// lists, the row-by-row isolation of a rejected batch — are bounded by the
// flush itself, which stops writing before its batch's ack wait runs out
// (flushDeadline).
type ConsumerSettings struct {
	// AckWait is the redelivery timeout.
	AckWait time.Duration
	// MaxAckPending is the server-side cap on a delivery unit's unacked
	// messages — a tenant's embedded queue, or a shard of the operator's
	// partitions; it suspends that unit's delivery when hit (backpressure),
	// and no other unit's. The worker holds every delivered row until its
	// batch is acked, so while ClickHouse stalls it can hold up to this many
	// rows per unit: the in-memory bound grows with the units served.
	MaxAckPending int
	// Prefetch is the client fetch-ahead in front of msgChan, shared by the
	// units the consumer serves (mq.Consumer.Consume).
	Prefetch int
}

// withDefaults fills c's zero fields with mq's defaults.
func (c ConsumerSettings) withDefaults() ConsumerSettings {
	if c.AckWait <= 0 {
		c.AckWait = mq.DefaultAckWait
	}
	if c.MaxAckPending <= 0 {
		c.MaxAckPending = mq.DefaultMaxAckPending
	}
	if c.Prefetch <= 0 {
		c.Prefetch = mq.DefaultPrefetch
	}
	return c
}

// StartIngestWorker starts the batch consumer. stop drains it under the given
// deadline. failed receives at most one error, if the worker ends on its own:
// ingestion has stopped and nothing inside the worker can bring it back, so
// the caller must treat it as fatal (internal/app returns it from Run, which
// stops the process — the next boot recreates the consumer). The worker has
// already flushed and acked what it held by the time failed fires; stop is
// still the caller's to call.
func StartIngestWorker(
	ctx context.Context, queue Queue, cache cache.Cache,
	target func(tenant.ID) chconn.Target,
	dlqEnabled func(id tenant.ID, table string) bool,
	limits func(id tenant.ID) (Limits, bool),
	consumer ConsumerSettings,
) (stop func(context.Context) error, failed <-chan error, err error) {
	if queue == nil {
		return nil, nil, fmt.Errorf("message queue is nil")
	}
	if cache == nil {
		return nil, nil, fmt.Errorf("cache is nil")
	}
	if target == nil {
		return nil, nil, fmt.Errorf("clickhouse target is nil")
	}
	if limits == nil {
		return nil, nil, fmt.Errorf("batch limits are nil")
	}

	consumer = consumer.withDefaults()
	cons, err := queue.CreateConsumer(ctx, mq.ConsumerConfig{
		Durable:       BufferConsumerName,
		AckWait:       consumer.AckWait,
		MaxAckPending: consumer.MaxAckPending,
	})
	if err != nil {
		return nil, nil, err
	}

	deferrer, _ := queue.(mq.Deferrer)
	worker := &IngestWorker{
		queue:      queue,
		deferrer:   deferrer,
		failed:     make(chan error, 1),
		clients:    chconn.NewHTTPClients(ingestHTTPClient),
		cache:      cache,
		target:     target,
		limits:     limits,
		consumer:   consumer,
		dlqEnabled: dlqEnabled,
	}

	zeroWorkerCounters()

	workerCtx, workerCancel := context.WithCancel(ctx)
	worker.wg.Add(1)

	// Dispatch loop: one consumer, fanned out to a goroutine per tenant table.
	go func() {
		defer observability.Crash("ingest_worker")
		worker.dispatchLoop(workerCtx, cons)
		worker.wg.Done()
	}()

	stopFunc := func(shutdownCtx context.Context) error {
		workerCancel()
		return waitOrDeadline(shutdownCtx, &worker.wg)
	}
	return stopFunc, worker.failed, nil
}

// ingestHTTPClient is the worker's client for the ClickHouse HTTP
// interface: a transport tuned for high-throughput inserts, with the
// target's TLS config for an https target. It sets no Timeout: every
// request carries its tenant's insert deadline (Limits.InsertTimeout, in
// insertToClickHouse), and a client-wide one would cap every tenant sharing
// the client at one value.
func ingestHTTPClient(tlsCfg *tls.Config) *http.Client {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		TLSClientConfig:       tlsCfg,
		ExpectContinueTimeout: 1 * time.Second,
		MaxIdleConnsPerHost:   100,
		MaxConnsPerHost:       100,
	}
	return &http.Client{Transport: transport}
}

// waitOrDeadline returns nil once wg drains, or ctx.Err() if ctx fires first
// (sync.WaitGroup has no context-aware Wait). In-flight goroutines aren't cancelled.
func waitOrDeadline(ctx context.Context, wg *sync.WaitGroup) error {
	done := make(chan struct{})
	go func() {
		defer observability.Crash("ingest_worker")
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// dispatchLoop owns the one consumer — held on every tenant's queue — and fans
// every message out to a tableLoop per tenant table (lazily spawned on first
// sight of one). It does no batching itself — it parses just enough to route —
// so a low-volume table can never strand another table's rows behind a shared
// timer. It is the ONLY goroutine that watches ctx; tableLoops stop via
// channel-close, which gives a deterministic drain with no abandoned messages.
//
// Stopping keeps each table's rows in order across the processes that share a
// sharded queue: the consumer is halted first (mq.Halter), keeping its hold on
// its units, and what it still delivers is routed like any other row; then
// every table flushes; only then does the consumer's stop give the units up.
// A delivery that arrives once this loop reads no more is NAKed at once,
// before that stop, so it comes back ahead of anything newer rather than
// after ack_wait.
func (w *IngestWorker) dispatchLoop(ctx context.Context, cons mq.Consumer) {
	// Room for two fetch-aheads, so delivery keeps fetching while the
	// routing of the last fetch is under way.
	msgChan := make(chan *mq.Message, w.consumer.Prefetch*2)
	abandon := make(chan struct{})

	// Pull consumer with a push-like callback (the client prefetches
	// consumer.Prefetch, shared by the tenants' queues). It runs on one
	// delivery goroutine per tenant, so the handoff is a channel send, safe
	// from all of them at once. Hand off to msgChan only, so a consume
	// goroutine never blocks on flush work.
	stop, deliveryEnded, err := cons.Consume(func(msg *mq.Message) {
		select {
		case msgChan <- msg:
		case <-abandon:
			nakAbandoned(msg)
		}
	}, w.consumer.Prefetch)
	if err != nil {
		slog.ErrorContext(ctx, "failed to start consumer", "error", err)
		w.failed <- fmt.Errorf("ingest worker: start consumer: %w", err)
		return
	}
	nakLeft := func() {
		for {
			select {
			case m := <-msgChan:
				nakAbandoned(m)
			default:
				return
			}
		}
	}
	defer func() {
		close(abandon)
		nakLeft()
		stop()
		// A consumer that cannot halt may still have been handing one
		// over; it has no units to give up, so after its stop is as good.
		nakLeft()
	}()

	// flushCtx carries values (trace) but is never cancelled: a started flush must
	// finish so data already in ClickHouse gets acked rather than redelivered. Each
	// of its INSERTs is bounded by the tenant's insert deadline; shutdown waits up
	// to stopFunc's deadline.
	flushCtx := context.WithoutCancel(ctx)

	// One loop per tenant table (#583): the dead-letter switch, and in turn
	// the ClickHouse target and the cache namespace (stories 6 and 8), are
	// each resolved for one tenant, so a batch never mixes two — two tenants'
	// tables of one name are two batches.
	type batchKey struct {
		tenant tenant.ID
		table  string
	}
	tableChans := make(map[batchKey]chan parsedMsg)
	var tableWg sync.WaitGroup

	// shutdown drains in order: close every table channel so each tableLoop flushes
	// its remainder and exits (tableWg), then wait for the backgrounded acks (ackWg).
	// This order is what keeps the ack drain race-free: every ackWg.Add happens
	// either inside a tableLoop's lifetime OR on this goroutine (rejectPoison,
	// via parseMsg below), and this goroutine is the one that Waits — so no Add
	// can race the Wait on either path.
	shutdown := func() {
		for _, ch := range tableChans {
			close(ch)
		}
		tableWg.Wait()
		w.ackWg.Wait()
	}

	// send hands pm to its table's loop, starting the loop at the table's
	// first. A tableLoop only blocks in its final drain, which starts after
	// the last send, so the send waits at most for the loop to take the rows
	// ahead of it.
	send := func(pm parsedMsg) {
		key := batchKey{tenant: pm.tenant, table: pm.tableName}
		ch, exists := tableChans[key]
		if !exists {
			// One fetch-ahead of room, so a table's loop taking a batch
			// never holds up the routing of the rows behind it.
			ch = make(chan parsedMsg, w.consumer.Prefetch)
			tableChans[key] = ch

			// TODO(#263): tableLoops are spawned per distinct tenant table and
			// never reaped — they live for the process lifetime. Safe while
			// tenants and table names are bounded (a settings folder per
			// tenant, schema-validated tables, in-process publishers only,
			// DontListen:true). Add idle-reaping + route/teardown coordination
			// before remote/untrusted publishers can create unbounded cardinality.
			id, table, in := pm.tenant, pm.tableName, ch
			tableWg.Go(func() {
				defer observability.Crash("ingest_worker", slog.String("tenant", id.String()), slog.String("table", table))
				w.tableLoop(flushCtx, id, table, in)
			})
		}
		ch <- pm
	}
	// route hands a message to its table's loop.
	route := func(m *mq.Message) {
		pm, ok := w.parseMsg(flushCtx, m)
		if !ok {
			return // unreadable envelope: parked on the DLQ (or acked-and-dropped) in parseMsg
		}
		send(pm)
	}

	// The tables with rows on the deferred queue that are this process's to
	// write, read on a goroutine of its own and handed to their loops here:
	// one deferred by a process that is gone, or before this one last started,
	// has no row of its own on the way to say so.
	var found chan []mq.Topic
	if w.deferrer != nil {
		found = make(chan []mq.Topic)
		scanCtx, stopScan := context.WithCancel(ctx)
		defer stopScan()
		go func() {
			defer observability.Crash("ingest_worker")
			w.scanDeferred(scanCtx, found)
		}()
	}

	for {
		select {
		case <-ctx.Done():
			haltRouting(cons, msgChan, route)
			shutdown()
			return
		case err := <-deliveryEnded:
			// The MQ gave up on the consumer: no message will arrive again, so
			// waiting on msgChan would stall ingestion silently. Flush and ack
			// what is already in hand — those rows are delivered and the
			// publish path is not what broke — then fail loud.
			slog.ErrorContext(ctx, "ingest consumer delivery ended; ingestion has stopped", "error", err)
			haltRouting(cons, msgChan, route)
			shutdown()
			w.failed <- fmt.Errorf("ingest worker: %w", err)
			return
		case m := <-msgChan:
			route(m)
		case tables := <-found:
			for _, t := range tables {
				send(parsedMsg{tenant: t.Tenant, tableName: t.Table})
			}
		}
	}
}

// haltRouting halts cons, if it can halt ahead of its stop, routing what it
// still delivers until it has, then routes what msgChan still holds.
func haltRouting(cons mq.Consumer, msgChan <-chan *mq.Message, route func(*mq.Message)) {
	if h, ok := cons.(mq.Halter); ok {
		halted := make(chan struct{})
		go func() {
			defer observability.Crash("ingest_worker")
			h.Halt()
			close(halted)
		}()
	halting:
		for {
			select {
			case m := <-msgChan:
				route(m)
			case <-halted:
				break halting
			}
		}
	}
	for {
		select {
		case m := <-msgChan:
			route(m)
		default:
			return
		}
	}
}

// nakAbandoned hands back a delivery the worker will not write: redelivered
// at once, to whichever process owns its unit next.
func nakAbandoned(m *mq.Message) {
	if err := m.Nak(); err != nil {
		slog.Debug("ingest: could not hand back an undelivered row; it comes back after the ack wait", "error", err)
	}
}

// flushMarginMax caps the part of FlushMargin that scales with the ack wait.
const flushMarginMax = 5 * time.Second

// FlushMargin is how long before a batch's ack wait runs out its flush stops
// writing: a tenth of the ack wait, at most flushMarginMax, plus
// mq.RecordTimeout. It is the time the flush cannot see or spend: a row's
// way from the broker to this process, the ack after the last INSERT, which
// the broker confirms once it is on disk, the broker's own granularity in
// redelivering, and, between a batch's INSERT and its acks, the write that
// records it in the replay history (record), which a history that does not
// answer holds for mq.RecordTimeout: the whole success path, not the
// INSERTs alone, stays ahead of the ack wait. The bound
// holds while those fit inside it: the broker's ack wait started when it
// delivered the row, which the worker sees only as the row's receipt. The
// adoption-time rule keeps a batch's wait plus one INSERT
// under the ack wait less this (internal/app), so the first INSERT of a
// batch that did not wait for its flush has the tenant's whole timeout, to
// within what its oldest row's wait in this process for the batcher, its
// timer and the start of its flush take of the rule's slack, and a
// ClickHouse that hangs is timed out as an outage. With no slack left
// (a sum just under the rule's limit) that INSERT is cut short too, and a
// hang ends at the flush's deadline, with no backoff.
func FlushMargin(ackWait time.Duration) time.Duration {
	return min(ackWait/10, flushMarginMax) + mq.RecordTimeout
}

// flushDeadline is when the flush of a batch stops writing: the consumer's
// ack wait after started, when this process received the batch's oldest row
// (tableBatcher.received), less FlushMargin. The queue redelivers a row it
// has not seen acked within the ack wait, and a row redelivered while its
// INSERT runs is written twice, so no INSERT of the flush runs past this:
// each one, row-by-row isolation included, gets the tenant's insert timeout
// or what is left, whichever is less (insertBy), and the rows the flush has
// not written by then go back to the queue (errFlushDeadline), with those of
// an INSERT it cut off, which may have landed all the same, as after any
// timeout. Counted from the oldest row, the bound holds for every row of the
// batch, however long a row waited in this process for the batcher, the
// batch for its rows, or the flush behind the table's previous one.
func (w *IngestWorker) flushDeadline(started time.Time) time.Time {
	return started.Add(w.consumer.AckWait - FlushMargin(w.consumer.AckWait))
}

// errFlushDeadline is the failure of an INSERT a flush did not send, or cut
// short, because its batch's ack wait was nearly out (flushDeadline). It
// says nothing about ClickHouse: no backoff opens on it.
var errFlushDeadline = errors.New("the batch's ack wait is nearly out")

// retryDeadline is the retry reason of the rows a flush handed back on
// errFlushDeadline.
const retryDeadline = "deadline"

// insertBy is insert under the flush's deadline as well as the tenant's
// timeout: whichever ends first ends the INSERT. The deadline's clock starts
// here, ahead of the request's preparation, so the request cannot outlast
// it by the time its body took to build. It fails with errFlushDeadline,
// sending nothing, when the flush has no time left, and when the deadline
// is what ended the INSERT: ClickHouse was given less than the tenant's
// timeout, so the timeout is the flush's, not an outage, and the INSERT is
// recorded so (insert).
func (w *IngestWorker) insertBy(ctx context.Context, tableName string, columns []string, msgs []parsedMsg, mode string, timeout time.Duration, deadline time.Time) error {
	left := deadline.Sub(w.clock())
	if left <= 0 {
		return errFlushDeadline
	}
	ctx, cancel := context.WithTimeout(ctx, left)
	defer cancel()
	return w.insert(ctx, tableName, columns, msgs, mode, timeout, func() bool { return !w.clock().Before(deadline) })
}

// tableBatcher accumulates one table's rows and flushes them to ClickHouse.
//
// Concurrency: every method runs on a single goroutine (tableLoop), so the
// fields need no locking. The only thing that runs concurrently is the flush
// goroutine started in requestFlush — and it operates on a private copy of the
// rows, never on these fields, so there is no shared mutable state.
//
// Coalescing: at most one flush runs per tenant table at a time. A size or
// timer trigger that fires while a flush is in flight is latched (queued) and
// runs the moment the slot frees. A flush *completing* is not itself a
// trigger, so a partial batch left behind keeps waiting for its own
// size/timer.
type tableBatcher struct {
	w      *IngestWorker
	tenant tenant.ID
	table  string

	batch []parsedMsg
	// readFirst is set while the batch waits behind a read of the table's
	// deferred rows it asked for (readsFirst), so it asks only once.
	readFirst bool
	// bytes is the batch's rows' JSON so far, against limits.MaxBatchBytes.
	bytes int
	// limits is the batch's tenant's, read at its first row; ok is false
	// for a tenant that had none then — no longer served, so flushed at
	// once to be parked — which the flush re-checks, since the tenant may be
	// served again by the time a batch latched behind an in-flight flush runs.
	limits Limits
	ok     bool
	// started is when this process received the batch's oldest row from
	// the queue, which its flush's deadline counts from (flushDeadline).
	started time.Time
	timer   *time.Timer

	// flushing is closed by the flush goroutine when it finishes, and is nil while
	// no flush is running. Because a receive on a nil channel blocks forever, the
	// "case <-b.flushing" arm in tableLoop is automatically inert while idle.
	flushing chan struct{}
	// outcome is what the flush in flight found, written by its goroutine
	// before it closes flushing.
	outcome *flushOutcome

	// deferred is whether the table has rows on the deferred queue, as far as
	// this loop knows: its own flush moved some there, or the worker found
	// some (adopt). While it is set, every flush reads those rows back before
	// it writes its own batch, and moves the batch behind them if it could not
	// read them all, so the table's rows are written in the order they were
	// accepted (flushBatch); drain is the timer that runs such a flush when no
	// batch asks for one. adopted is an adopt that arrived while a flush was
	// in flight, which that flush's outcome must not undo.
	deferred, adopted bool
	// epoch is the take of the table's unit (deferredEpoch) the table's
	// deferred rows were last looked for under, 0 for never.
	epoch uint64
	// readAfter is when the table's deferred rows may next be read: what the
	// last flush asked for (flushOutcome.again), which the drain timer keeps
	// and a flush a batch's trigger starts must keep too.
	readAfter time.Time
	drain     *time.Timer

	// queued is the trigger of a flush asked for while another was in
	// flight, latched so onFlushDone starts it as soon as that flush
	// completes, and empty while none is due. The first trigger to fire is
	// the one kept, and the one the flush is counted under, as a flush that
	// waited behind the table's previous one (countFlush's queued label,
	// #960: that wait is one of the ways a row approaches the ack wait).
	queued string
}

// received is when this process received pm from the queue, which a batch's
// flush deadline counts from (flushDeadline); now, for a message that does
// not say.
func (b *tableBatcher) received(pm parsedMsg) time.Time {
	if at := pm.msg.Timestamp; !at.IsZero() {
		return at
	}
	return b.w.clock()
}

func newTableBatcher(w *IngestWorker, id tenant.ID, table string) *tableBatcher {
	t, drain := time.NewTimer(time.Hour), time.NewTimer(time.Hour)
	t.Stop() // created disarmed; armed when the first row of a batch arrives, with its tenant's wait
	drain.Stop()
	return &tableBatcher{w: w, tenant: id, table: table, timer: t, drain: drain}
}

// add appends a row, reading the tenant's limits and arming the deadline timer
// on the first row of a batch, and requesting a flush once the batch's rows'
// JSON reaches the byte target. A row whose ClickHouse pool is inside a
// backoff window is handed straight back to the MQ instead: holding it here
// would only pin it in memory until a flush that is certain to hand it back,
// so the backlog of an outage stays in the queue, not in the worker. Over a
// queue that can defer rows such a row is batched like any other, and its
// flush moves the batch to the deferred queue (deferRows): a row handed back
// keeps its place under its delivery unit's cap, and a batch is one round
// trip.
func (b *tableBatcher) add(ctx context.Context, pm parsedMsg) {
	ceiling := func() time.Duration { // the tenant's cap, for a backoff tenants share (backoff.adopt)
		if len(b.batch) > 0 {
			return b.limits.RetryBackoffMax
		}
		lim, _ := b.w.limits(pm.tenant)
		return lim.RetryBackoffMax
	}
	// waiting resolves the target only while a backoff is open, and the
	// retry reuses it rather than resolving it again on this per-row path.
	var t chconn.Target
	if b.w.deferrer == nil {
		if wait, ok := b.w.backoffs.waiting(func() chconn.Target { t = b.w.target(pm.tenant); return t }, b.table, b.w.clock(), ceiling); ok {
			b.w.retryLater(withMetricTenant(ctx, pm.tenant, t), b.table, []parsedMsg{pm}, wait, "backoff")
			return
		}
	}
	if len(b.batch) == 0 {
		// Every row of this loop is one tenant's (dispatchLoop keys its
		// loops by tenant table), so the first row names whose limits size
		// the batch; read once per batch, so a reload lands between
		// batches, never inside one.
		lim, ok := b.w.limits(pm.tenant)
		if !ok && b.w.deferrer == nil {
			if t = b.w.target(pm.tenant); t.URL != "" {
				// Served and on a pool, but no limits adopted: its values were
				// refused against the ack wait, with none to keep (internal/app).
				// Nothing of its can be sized or timed, and its ingest keeps
				// accepting rows, so each goes back to the queue for one ack
				// wait — settled, so it holds no shard's share — to be written
				// once a reload adopts valid limits. The reload's error and the
				// retry counter say so; nothing is parked.
				b.w.retryLater(withMetricTenant(ctx, pm.tenant, t), b.table, []parsedMsg{pm}, b.w.consumer.AckWait, "unconfigured")
				return
			}
		}
		// A tenant with no limits and no pool — no longer served, or served
		// with both refused — has its rows flushed at once, zero limits, to
		// be parked (writeBatch); so has one with a pool and no limits over
		// a queue that can defer rows, to be deferred.
		b.limits, b.ok, b.started = lim, ok, b.received(pm)
		if ok {
			b.timer.Reset(lim.MaxBatchWait)
		}
	}
	if at := b.received(pm); at.Before(b.started) {
		b.started = at // rows from several delivery units reach a table out of order
	}
	b.batch = append(b.batch, pm)
	b.bytes += len(pm.row)
	if b.bytes >= b.limits.MaxBatchBytes {
		trigger := triggerSize
		if !b.ok {
			trigger = triggerNone // zero limits: flushed at once to be parked, not sized
		}
		b.requestFlush(ctx, trigger, false)
	}
}

// requestFlush is the single entry point for the size (add) and timer
// triggers, each naming itself (write_metrics.go). If the table is idle it
// starts a flush immediately; if a flush is already running it records that
// another is due, under the first trigger to ask (queued), so onFlushDone
// starts it when the slot frees, with waited true: that flush is counted as
// one that waited behind the table's previous flush. The rows/`b.batch =
// nil` split hands the goroutine a private snapshot that never aliases the
// live batch.
func (b *tableBatcher) requestFlush(ctx context.Context, trigger string, waited bool) {
	if len(b.batch) == 0 {
		return
	}
	if b.flushing != nil {
		if b.queued == "" {
			b.queued = trigger
		}
		return
	}
	if b.readsFirst() {
		// The batch waits for one read of the table's deferred rows, as it
		// would behind a flush in flight, and is flushed when that is done.
		b.queued, b.readFirst = trigger, true
		b.start(ctx, nil, Limits{}, false, time.Time{}, "", false)
		return
	}
	b.readFirst = false
	rows, lim, ok, started := b.batch, b.limits, b.ok, b.started
	b.batch, b.bytes = nil, 0
	b.queued = ""
	b.timer.Stop() // this batch is leaving, so drop its deadline
	b.start(ctx, rows, lim, ok, started, trigger, waited)
}

// readsFirst reports whether the table's deferred rows are read before the
// batch is flushed, in a flush of their own. A flush reads them ahead of its
// batch only while one INSERT of the batch's would still fit after the read
// (flushBatch). A batch with no such time, because its tenant's insert
// timeout takes nearly all of the ack wait, is moved behind them unread, and
// with a batch ready at every completion the drain timer never gets the slot:
// the deferred rows would wait for as long as rows keep arriving. So such a
// batch gives the slot to one read first, once, when a read is due.
func (b *tableBatcher) readsFirst() bool {
	if !b.deferred || b.readFirst || b.w.deferrer == nil {
		return false
	}
	now := b.w.clock()
	if now.Before(b.readAfter) {
		return false
	}
	deadline := b.w.flushDeadline(b.started)
	if !deadline.Add(-deferredFetchGrace - deferredReadFor).After(now) {
		// The batch has waited so long that a read would have no time to
		// write what it fetched before the batch's deadline: it is moved
		// behind the deferred rows as it is.
		return false
	}
	return !deadline.Add(-b.limits.InsertTimeout - deferredFetchGrace).After(now)
}

// start runs one flush of rows on a goroutine of its own, the table's only
// one until it reports (flushing).
func (b *tableBatcher) start(ctx context.Context, rows []parsedMsg, lim Limits, ok bool, started time.Time, trigger string, waited bool) {
	done, out := make(chan struct{}), new(flushOutcome)
	b.flushing, b.outcome, b.adopted = done, out, false
	d, look := b.deferredNow()
	d.read = true
	if len(rows) == 0 && len(b.batch) > 0 {
		// A read ahead of a batch that waits for it ends its INSERTs by
		// that batch's deadline.
		d.limit = b.w.flushDeadline(b.started)
	}
	go func() {
		defer observability.Crash("ingest_worker", slog.String("tenant", b.tenant.String()), slog.String("table", b.table))
		if look {
			d.has = b.w.hasDeferred(ctx, b.tenant, b.table)
		}
		*out = b.w.flushBatch(ctx, b.tenant, b.table, rows, lim, ok, started, trigger, waited, d)
		close(done)
	}()
}

// deferredNow is what the table's next flush is told of its deferred rows
// (deferredState), and whether the flush has to look for them first: it is
// the table's first under this process's present take of its unit
// (deferredEpoch), so another process may have deferred rows of it since
// this one last knew. A table whose unit this process does not hold, over
// shard claims, is taken to have some: its flush reads none, and moves its
// batch behind whatever the unit's owner has deferred.
func (b *tableBatcher) deferredNow() (d deferredState, look bool) {
	d = deferredState{has: b.deferred, after: b.readAfter}
	switch epoch, claimed := b.w.deferredEpoch(b.tenant, b.table); {
	case claimed && epoch == 0:
		d.has = true
	case epoch != 0 && epoch != b.epoch:
		b.epoch, look = epoch, !d.has
	}
	return d, look
}

// requestDrain is the drain timer's: a flush of no batch, which only reads
// the table's deferred rows back. The flush in flight, if any, reads them, and
// sets the timer again when it is done.
func (b *tableBatcher) requestDrain(ctx context.Context) {
	if !b.deferred || b.flushing != nil {
		return
	}
	b.start(ctx, nil, Limits{}, false, time.Time{}, "", false)
}

// adopt marks the table as having rows on the deferred queue, which the worker
// found there (scanDeferred), and has them read at once if no flush is running.
func (b *tableBatcher) adopt() {
	if b.deferred {
		return
	}
	b.deferred, b.adopted = true, b.flushing != nil
	if b.flushing == nil {
		b.drain.Reset(0)
	}
}

// settle takes the outcome of the flush that just finished: whether the
// table still has deferred rows, and when to read them next.
func (b *tableBatcher) settle() {
	var out flushOutcome
	if b.outcome != nil {
		out = *b.outcome
	}
	b.flushing, b.outcome = nil, nil
	b.deferred, b.adopted = out.deferred || b.adopted, false
	b.drain.Stop()
	b.readAfter = time.Time{}
	if b.deferred {
		// No flush reads the table's deferred rows before the drain timer
		// would: a batch's own trigger may fire sooner.
		now := b.w.clock()
		b.readAfter = now.Add(out.again)
		if !out.at.IsZero() {
			b.readAfter = out.at
			if now.After(out.at) {
				b.readAfter = now
			}
		}
		b.drain.Reset(b.readAfter.Sub(now))
	}
}

// onFlushDone frees the in-flight slot. It starts the next flush only if a
// trigger fired while the previous one was running (the batch's bytes passed
// the target, or its deadline elapsed). Otherwise a partial batch keeps
// waiting for its own size or timer trigger — a flush completing is not
// itself a trigger.
func (b *tableBatcher) onFlushDone(ctx context.Context) {
	b.settle()
	if b.queued != "" {
		b.requestFlush(ctx, b.queued, true)
	}
}

// drainAndExit waits for the in-flight flush, then flushes any leftover rows
// synchronously. Called when the input channel is closed (shutdown), so it
// flushes the remainder regardless of size/timer. A remainder whose trigger
// fired while that flush ran keeps the trigger, as onFlushDone would have;
// one no trigger asked for yet is a shutdown flush. Either waited behind the
// in-flight flush when there was one, and is counted so.
func (b *tableBatcher) drainAndExit(ctx context.Context) {
	waited := b.flushing != nil
	if waited {
		<-b.flushing
		b.settle()
	}
	b.drain.Stop()
	if len(b.batch) > 0 {
		trigger := triggerShutdown
		if b.queued != "" {
			trigger = b.queued
		}
		// A table with deferred rows has its remainder moved behind them, not
		// written ahead of them, and a stop reads none of them back.
		d, look := b.deferredNow()
		if look {
			d.has = b.w.hasDeferred(ctx, b.tenant, b.table)
		}
		b.w.flushBatch(ctx, b.tenant, b.table, b.batch, b.limits, b.ok, b.started, trigger, waited, d)
	}
}

// tableLoop drives one table's batcher. Its select has four arms: a new row
// arrives (or word that the table has deferred rows), the batch's deadline
// fires, the deferred rows are due a read, or the in-flight flush finishes. It
// stops only when dispatchLoop closes `in` — buffered rows are received first
// (the receive reports closed only once the channel is empty), so the batch is
// fully drained before drainAndExit runs. It deliberately does not watch ctx:
// channel-close is the single stop signal, which avoids a select race that
// could abandon buffered rows.
func (w *IngestWorker) tableLoop(ctx context.Context, id tenant.ID, table string, in <-chan parsedMsg) {
	b := newTableBatcher(w, id, table)
	defer b.timer.Stop()
	defer b.drain.Stop()

	for {
		select {
		case pm, ok := <-in:
			if !ok {
				b.drainAndExit(ctx)
				return
			}
			if pm.msg == nil {
				b.adopt()
				continue
			}
			b.add(ctx, pm)
		case <-b.timer.C:
			b.requestFlush(ctx, triggerTimer, false)
		case <-b.drain.C:
			b.requestDrain(ctx)
		case <-b.flushing:
			b.onFlushDone(ctx)
		}
	}
}

// runsByColumns splits a batch into its runs of adjacent rows that share a
// column list, in order: one group for a batch whose rows all agree, like
// groupByColumns, and for one whose list changes and changes back, a group
// per change, so no row is written ahead of one before it.
func runsByColumns(msgs []parsedMsg) [][]parsedMsg {
	var (
		groups [][]parsedMsg
		run    []parsedMsg
	)
	for _, pm := range msgs {
		if len(run) > 0 && pm.colSig != run[0].colSig {
			groups, run = append(groups, run), nil
		}
		run = append(run, pm)
	}
	if len(run) > 0 {
		groups = append(groups, run)
	}
	return groups
}

// firstDuplicate returns the first column name that appears twice, if any.
// ClickHouse rejects a duplicate in an INSERT column list outright (code 15,
// DUPLICATE_COLUMN), so the batch would fail loudly here — but the same
// envelope also reaches the SSE fan-out, where a repeated name silently
// resolves to one value. Refusing it once, at the parse boundary, keeps both
// consumers honest.
func firstDuplicate(cols []string) (string, bool) {
	seen := make(map[string]struct{}, len(cols))
	for _, c := range cols {
		if _, ok := seen[c]; ok {
			return c, true
		}
		seen[c] = struct{}{}
	}
	return "", false
}

// parseMsg unmarshals one envelope into a parsedMsg. An envelope the worker can
// never insert is poison — malformed JSON, a row format it doesn't know, or
// columns and a row it can't pair. Poison is parked on the DLQ rather than
// dropped, so an operator finds those rows waiting instead of gone; when the
// DLQ is off for the table it is acked-and-dropped with a counted error,
// because a message that can never insert must not redeliver forever. ok is
// false either way so the caller skips it.
func (w *IngestWorker) parseMsg(ctx context.Context, m *mq.Message) (parsedMsg, bool) {
	var envelope EventMessage

	// The tenant is the subject's, never the envelope's: an envelope the
	// worker cannot read still has one to be parked under.
	id := m.Topic().Tenant
	if err := json.Unmarshal(m.Data, &envelope); err != nil {
		slog.ErrorContext(ctx, "failed to parse event envelope", "tenant", id, "error", err)
		w.rejectPoison(ctx, m, id, "", "malformed", err.Error())
		return parsedMsg{}, false
	}
	if envelope.Format != FormatJSONCompactEachRow {
		slog.ErrorContext(ctx, "event envelope declares an unknown row format",
			"format", envelope.Format, "tenant", id, "table", envelope.TableName)
		w.rejectPoison(ctx, m, id, envelope.TableName, "unknown_format",
			fmt.Sprintf("unknown row format %q", envelope.Format))
		return parsedMsg{}, false
	}
	if len(envelope.Columns) == 0 || len(envelope.Row) == 0 {
		slog.ErrorContext(ctx, "event envelope carries no columns or no row",
			"tenant", id, "table", envelope.TableName, "columns", len(envelope.Columns))
		w.rejectPoison(ctx, m, id, envelope.TableName, "unpairable",
			"envelope carries no columns or no row, so its values cannot be mapped to columns")
		return parsedMsg{}, false
	}
	// Columns and row are only meaningful together, so check that they pair
	// rather than trusting the producer. Without this the mismatch reaches
	// ClickHouse and fails the INSERT — the row lands in the DLQ either way, but
	// via a batch failure and a row-by-row retry, and with a ClickHouse error
	// instead of one naming the real problem. The stream's pairRow makes the
	// same check; this is the ingest half of the contract AGENTS.md states.
	var cells []json.RawMessage
	if dup, ok := firstDuplicate(envelope.Columns); ok {
		slog.ErrorContext(ctx, "unreadable envelope: a column name repeats",
			"tenant", id, "table", envelope.TableName, "column", dup)
		w.rejectPoison(ctx, m, id, envelope.TableName, "unpairable",
			fmt.Sprintf("column %q appears more than once, so its values cannot be mapped to columns", dup))
		return parsedMsg{}, false
	}
	if err := json.Unmarshal(envelope.Row, &cells); err != nil || len(cells) != len(envelope.Columns) {
		slog.ErrorContext(ctx, "event envelope row does not pair with its columns",
			"tenant", id, "table", envelope.TableName, "columns", len(envelope.Columns), "error", err)
		w.rejectPoison(ctx, m, id, envelope.TableName, "unpairable",
			fmt.Sprintf("row does not pair with its %d column(s), so its values cannot be mapped to columns", len(envelope.Columns)))
		return parsedMsg{}, false
	}

	return parsedMsg{
		msg:       m,
		tenant:    id,
		tableName: envelope.TableName,
		scope:     envelope.Scope,
		columns:   envelope.Columns,
		colSig:    columnSignature(envelope.Columns),
		row:       envelope.Row,
	}, true
}

// flushTable is flushBatch for a batch of a table with no deferred rows, by the
// batch's own tenant.
func (w *IngestWorker) flushTable(ctx context.Context, tableName string, msgs []parsedMsg, lim Limits, ok bool, started time.Time, trigger string, waited bool) {
	if len(msgs) == 0 {
		return
	}
	w.flushBatch(ctx, msgs[0].tenant, tableName, msgs, lim, ok, started, trigger, waited, deferredState{read: true})
}

// flushBatch writes one batch of tenant id's table (writeBatch). The rows it
// could not write because ClickHouse could not take them are moved to the
// table's deferred queue, over a queue that has one (deferRows), and otherwise
// handed back for a delayed redelivery.
//
// d.has is a table with rows on the deferred queue already. They were
// accepted before the batch's, so they are read back and written first
// (readDeferred), and the batch is written only once none is left: a batch
// that could not wait for that is moved behind them. A flush that may not
// read them (d.read false, a stop; or before d.after) moves its batch behind
// them at once. A flush of no batch only reads them back
// (tableBatcher.requestDrain).
//
// lim is the batch's tenant's limits as the batcher read them at the batch's
// first row, so the insert deadline and the retry cap come from the document
// that timed the batch, never from one a reload adopted meanwhile; ok false
// is a batch begun with none, which is never inserted. started is when this
// process received the batch's oldest row: the flush stops writing before
// that row's ack wait runs out, and hands the rows it has not written back
// to the queue (flushDeadline). tableLoop guarantees at most one concurrent
// flush per tenant table; different tables — two tenants' tables of one name
// included — may flush concurrently. trigger is what asked for the flush and
// waited whether its batch waited behind the table's previous flush, counted
// per table (countFlush).
func (w *IngestWorker) flushBatch(ctx context.Context, id tenant.ID, tableName string, msgs []parsedMsg, lim Limits, ok bool, started time.Time, trigger string, waited bool, d deferredState) flushOutcome {
	if len(msgs) == 0 && !d.has {
		return flushOutcome{}
	}
	// Every measurement of the batch is about its tenant, and is labeled
	// with it when it has a target (#891).
	t := w.target(id)
	ctx = withMetricTenant(ctx, id, t)
	if len(msgs) > 0 {
		countFlush(ctx, tableName, trigger, waited)
	}
	if d.has {
		now := w.clock()
		if wait := d.after.Sub(now); d.read && wait > 0 {
			w.deferRows(ctx, tableName, msgs, wait, retryDeferred)
			return flushOutcome{deferred: true, at: d.after}
		}
		// A read ends in time for the batch to be settled inside its own ack
		// wait: no fetch once one INSERT of the batch's would no longer fit
		// behind the longest a fetch can run (deferredFetchGrace), and no
		// INSERT of deferred rows past the batch's deadline.
		until, limit := now, d.limit
		if d.read {
			until = until.Add(deferredReadFor)
			if last := limit.Add(-deferredFetchGrace); !limit.IsZero() && last.Before(until) {
				// A read ahead of a batch that waits for it fetches nothing
				// it could not start writing by that batch's deadline.
				until = last
			}
			if len(msgs) > 0 {
				limit = w.flushDeadline(started)
				if last := limit.Add(-lim.InsertTimeout - deferredFetchGrace); last.Before(until) {
					until = last
				}
			}
		}
		state, again, reason := w.readDeferred(ctx, id, tableName, t, until, limit)
		if state != deferredDrained {
			w.deferRows(ctx, tableName, msgs, again, reason)
			if state == deferredElsewhere {
				// Not this process's rows to read now. While it holds the
				// table's unit all the same (taken and not yet its alone,
				// or being handed on), the table stays deferred here, so
				// its next batches go behind them too; once it holds the
				// unit no more, deferredNow says so at every flush.
				if epoch, _ := w.deferredEpoch(id, tableName); epoch == 0 {
					return flushOutcome{}
				}
				again = deferredElsewhereWait
			}
			return flushOutcome{deferred: true, again: again}
		}
	}
	rows, wait, reason := w.writeBatch(ctx, t, tableName, msgs, lim, ok, started, waited, time.Time{}, false)
	if len(rows) > 0 && w.deferRows(ctx, tableName, rows, wait, reason) {
		return flushOutcome{deferred: true, again: wait}
	}
	return flushOutcome{}
}

// writeBatch inserts one table's batch into ClickHouse, then (on success) kicks
// off cache invalidation + backgrounded acks via handleSuccess. On bulk failure
// it asks what the failure was (chconn.Classify):
//
//   - ClickHouse REJECTED the batch — it read it and refused something in it:
//     row-by-row isolation. Each row that re-inserts cleanly is acked, each
//     that is rejected again goes to the DLQ — or, with the DLQ switched off for
//     the table, is left unacked so NATS redelivers it.
//   - The batch failed in a way a smaller insert may avoid (chconn.Splittable:
//     too many partitions for one INSERT, the memory limit): the same
//     isolation. If the first row fails the same way, the server was the
//     problem after all, and isolation stops there as below.
//   - Anything else — ClickHouse down, unreachable, overloaded, read-only,
//     refusing the credentials, or a failure with no verdict at all: nothing
//     in the batch was judged, so isolating it would only multiply the
//     requests, and dead-lettering it would park good rows. The rows not
//     yet settled are returned, with how long they should stay away and the
//     retry reason, for the caller to hold or hand back, and the pool backs
//     off (backoff), so every table on a down ClickHouse waits together.
//     The same applies to a failure that lands mid-isolation: none of the
//     rows left goes to the DLQ.
//
// A batch whose tenant has no ClickHouse connection is not tried at all: it
// meets its DLQ switch once, whole, whatever its column lists (parkBatch).
// A batch begun with no limits (ok false) is returned whole. The rows a
// flush had not written when its batch's ack wait was nearly out are handed
// back here, at once, and not returned (flushDeadline): they are not
// waiting for ClickHouse. reason is then retryDeadline, with no row; an
// ordered batch's are returned under it instead, for the caller to hand back.
//
// limit, when set, ends the flush's INSERTs sooner than the batch's own ack
// wait would. ordered is a batch read back from the deferred queue, whose
// unwritten rows are the caller's to hand back. It is written in the order
// given, one INSERT per run of rows with one column list (runsByColumns), as
// is every batch over a queue that defers, so that the rows a refusal leaves
// are the batch's newest; elsewhere a batch is grouped by column list
// whatever the rows' order.
func (w *IngestWorker) writeBatch(ctx context.Context, t chconn.Target, tableName string, msgs []parsedMsg, lim Limits, ok bool, started time.Time, waited bool, limit time.Time, ordered bool) (unwritten []parsedMsg, wait time.Duration, reason string) {
	if len(msgs) == 0 {
		return nil, 0, ""
	}
	id := msgs[0].tenant
	if t.URL == "" {
		w.parkBatch(ctx, tableName, msgs, noTargetError(id))
		return nil, 0, ""
	}
	if !ok {
		// The batch began while its tenant had no limits, and has a pool
		// now: nothing sized or timed it, so it waits like the rows of a
		// served tenant with no limits (tableBatcher.add), never inserted
		// with no deadline.
		return msgs, w.consumer.AckWait, "unconfigured"
	}

	// The table's own backoff first, so a table turned away never claims
	// the pool's probe; a pool that turns it away returns the table's.
	pool, table := w.backoffs.forTarget(t), w.backoffs.forTable(t, tableName)
	// The probes this flush holds, if any: both backoffs are shared with
	// flushes that run beside this one (releaseProbe).
	wait, ok, tableProbe := table.allowProbe(w.clock(), lim.RetryBackoffMax)
	var poolProbe uint64
	if ok {
		if wait, ok, poolProbe = pool.allowProbe(w.clock(), lim.RetryBackoffMax); !ok {
			table.releaseProbe(tableProbe)
		}
	}
	if !ok {
		return msgs, wait, "backoff"
	}

	// One INSERT per distinct column list. The row is positional, so rows
	// written under different column lists — a schema change mid-stream —
	// cannot share a statement. In steady state a table has exactly one
	// signature and this is a single group.
	deadline := w.flushDeadline(started)
	if !limit.IsZero() && limit.Before(deadline) {
		deadline = limit
	}
	// Rows that may be deferred keep their order too: a group written ahead
	// of an earlier row that is then refused would be in ClickHouse before
	// it.
	group := groupByColumns
	if ordered || w.deferrer != nil {
		group = runsByColumns
	}
	groups := group(msgs)
	for i, group := range groups {
		unsettled, err := w.flushGroup(ctx, tableName, group, lim.InsertTimeout, deadline)
		if err == nil {
			continue
		}
		for _, later := range groups[i+1:] {
			unsettled = append(unsettled, later...)
		}
		if errors.Is(err, errFlushDeadline) {
			// Out of time, not out of ClickHouse: the rows go back at once,
			// to a batch with an ack wait of its own, and neither backoff
			// hears of it. A probe this flush held is the next flush's, if
			// it is still this flush's: another flush on the pool, or
			// another tenant's on the table, may have opened the backoff, or
			// ended this one's probe by failing, and taken the next.
			table.releaseProbe(tableProbe)
			pool.releaseProbe(poolProbe)
			slog.WarnContext(ctx, "flush stopped ahead of its batch's ack wait; the rows it had not written, or whose INSERT it cut off, go back to the queue",
				"tenant", id, "table", tableName, "rows", len(unsettled), "batch_age", w.clock().Sub(started), "ack_wait", w.consumer.AckWait, "queued", waited)
			if ordered {
				// Rows read back in order are their reader's to hand back,
				// which has to know of a hand-back that failed (readDeferred).
				return unsettled, deferredHandBack, retryDeadline
			}
			w.retryLater(ctx, tableName, unsettled, 0, retryDeadline)
			return nil, 0, retryDeadline
		}
		class := chconn.Classify(err)
		failed, scope := pool, "ClickHouse"
		if chconn.TableScoped(err) {
			// The server answered for the table alone: the pool is up.
			failed, scope = table, "the table"
			w.closeBackoff(ctx, pool, id, tableName, t.URL, "ClickHouse")
		} else {
			table.releaseProbe(tableProbe)
		}
		wait, first, log := failed.fail(w.clock(), lim.RetryBackoffMax)
		if log {
			msg := scope + " cannot take inserts, retrying with backoff; no row goes to the DLQ"
			if !first {
				msg = scope + " still cannot take inserts, retrying with backoff"
			}
			slog.WarnContext(ctx, msg, "tenant", id, "table", tableName, "clickhouse", t.URL,
				"class", class.String(), "retry_in", wait, "error", err)
		}
		return unsettled, wait, class.String()
	}
	w.closeBackoff(ctx, pool, id, tableName, t.URL, "ClickHouse")
	w.closeBackoff(ctx, table, id, tableName, t.URL, "the table")
	return nil, 0, ""
}

// closeBackoff closes bo after an answer that was not an outage, logging the
// recovery when it was open.
func (w *IngestWorker) closeBackoff(ctx context.Context, bo *backoff, id tenant.ID, tableName, url, scope string) {
	if recovered, lasted := bo.succeed(w.clock()); recovered {
		slog.InfoContext(ctx, scope+" is taking inserts again", "tenant", id, "table", tableName,
			"clickhouse", url, "outage", lasted)
	}
}

// groupByColumns splits a table's batch by column list. Arrival order is
// preserved WITHIN each group; the groups themselves are ordered by where their
// column list first appeared, so a row can be inserted before an earlier row
// that used a different list. Returns the input as a single group in the common
// case where every row agrees, which is the only case where the batch's arrival
// order survives end to end.
func groupByColumns(msgs []parsedMsg) [][]parsedMsg {
	groups := make([][]parsedMsg, 0, 1)
	index := make(map[string]int, 1)
	for _, pm := range msgs {
		i, ok := index[pm.colSig]
		if !ok {
			index[pm.colSig] = len(groups)
			groups = append(groups, []parsedMsg{pm})
			continue
		}
		groups[i] = append(groups[i], pm)
	}
	return groups
}

// flushGroup inserts one (table, column list) batch, falling back to row-by-row
// isolation when ClickHouse rejects it, or refuses it in a way a smaller insert
// may avoid (chconn.Splittable), each INSERT under the tenant's timeout or
// what is left before deadline, whichever is less (insertBy). Every message
// in group shares a column signature, so the first one's columns describe
// them all.
//
// err is non-nil when ClickHouse could not take a request — the bulk insert or
// any isolated row (see writeBatch) — or when the flush ran out of time
// (errFlushDeadline), and unsettled is then every row not yet acked,
// dead-lettered or left for redelivery: the whole group, or what isolation
// had not reached. A rejected row is settled; it never makes err.
func (w *IngestWorker) flushGroup(ctx context.Context, tableName string, group []parsedMsg, timeout time.Duration, deadline time.Time) (unsettled []parsedMsg, err error) {
	ctx, span := otel.Tracer(tracerName).Start(ctx, flushSpanName, flushSpanOptions(tableName, group)...)
	defer span.End()
	defer func() { recordSpanError(span, err) }()
	cols := group[0].columns

	err = w.insertBy(ctx, tableName, cols, group, modeBatch, timeout, deadline)
	if err == nil {
		w.handleSuccess(ctx, tableName, group)
		return nil, nil
	}
	if errors.Is(err, errFlushDeadline) || chconn.Classify(err) != chconn.Rejected && (len(group) == 1 || !chconn.Splittable(err)) {
		return group, err
	}

	slog.WarnContext(ctx, "bulk insert failed, falling back to 1-by-1 isolation", "tenant", group[0].tenant, "table", tableName, "error", err)
	workerMetrics.isolations.Add(ctx, 1, observability.MetricAttrs(ctx, attribute.String("table", tableName)))

	// ISOLATE & DLQ: re-insert one row at a time so a single poison row can't
	// sink the whole batch.
	// TODO: potentially could try a binary search or something eventually maybe? unclear if faster...
	for i, pm := range group {
		singleErr := w.insertBy(ctx, tableName, cols, []parsedMsg{pm}, modeIsolated, timeout, deadline)
		switch {
		case singleErr == nil:
			w.handleSuccess(ctx, tableName, []parsedMsg{pm})
		case errors.Is(singleErr, errFlushDeadline), chconn.Classify(singleErr) != chconn.Rejected:
			// The flush is out of time, or ClickHouse cannot take this row now
			// — it went away mid-isolation, or a split batch's failure was the
			// server's after all: this row and the rest were never judged, so
			// none of them is dead-lettered.
			return group[i:], singleErr
		case w.dlqEnabled != nil && !w.dlqEnabled(pm.tenant, tableName):
			slog.ErrorContext(ctx, "isolated bad row, DLQ disabled for table — left unacked, NATS will redeliver it until it inserts or dlq is enabled", "tenant", pm.tenant, "table", tableName, "error", singleErr)
			countRows(ctx, tableName, rowsLeftUnacked, pm)
		default:
			slog.ErrorContext(ctx, "isolated bad row, sending to DLQ", "tenant", pm.tenant, "table", tableName, "error", singleErr)
			w.sendToDLQ(ctx, tableName, pm, singleErr.Error())
		}
	}
	return nil, nil
}

func (w *IngestWorker) clock() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

// retryLater hands rows that were not written back to the MQ, to be
// redelivered no sooner than wait. They are never dead-lettered: nothing in
// them was judged. A nak that fails leaves the row unacked, so the MQ
// redelivers it after the ack wait anyway. reason labels the retry counter.
func (w *IngestWorker) retryLater(ctx context.Context, tableName string, msgs []parsedMsg, wait time.Duration, reason string) {
	for _, pm := range msgs {
		if err := pm.msg.NakWithDelay(wait); err != nil {
			slog.ErrorContext(ctx, "delayed nak failed; the row is redelivered after the ack wait instead", "tenant", pm.tenant, "table", tableName, "error", err)
		}
	}
	retryCounter.Add(ctx, int64(len(msgs)), observability.MetricAttrs(ctx,
		attribute.String("table", tableName),
		attribute.String("reason", reason),
	))
}

// insertToClickHouse writes one group as a single INSERT naming columns
// explicitly, so the positional rows land in the right slots, under timeout
// (0 is none) from the request to the end of the response. Callers group by
// column list first: a batch spanning two lists cannot share one statement.
func (w *IngestWorker) insertToClickHouse(ctx context.Context, tableName string, columns []string, msgs []parsedMsg, timeout time.Duration) (err error) {
	var buf bytes.Buffer
	for _, m := range msgs {
		buf.Write(m.row)
		buf.WriteString("\n")
	}

	// The row is positional, so the statement must name the columns in the same
	// order the envelope did. The table still binds as a server-side Identifier
	// parameter; a column LIST has no such parameter, so each name is quoted
	// client-side by the one helper that renders an identifier as SQL.
	quoted := make([]string, len(columns))
	for i, c := range columns {
		quoted[i] = chsql.QuoteIdent(c)
	}

	// A group is one (tenant, table) batch's, so its first row names the
	// tenant whose ClickHouse takes the insert.
	id := msgs[0].tenant
	// Every measurement of the batch is about its tenant, and is labeled
	// with it when it has a target (#891).
	t := w.target(id)
	ctx = withMetricTenant(ctx, id, t)
	if t.URL == "" {
		return noTargetError(id)
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, insertSpanName, insertSpanOptions(t, tableName, len(msgs))...)
	defer span.End()
	defer func() { recordSpanError(span, err) }()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	q := url.Values{}
	q.Set("database", t.Database)
	q.Set("param_target_table", tableName)
	q.Set("query", fmt.Sprintf("INSERT INTO {target_table:Identifier} (%s) FORMAT JSONCompactEachRow", strings.Join(quoted, ", ")))
	q.Set("date_time_input_format", "best_effort")
	// A field the record omitted rides as an explicit null in its column's slot,
	// because a positional row has one value per column and no way to say
	// "absent". For a NON-nullable column with a default this setting turns that
	// null back into the default, matching what omitting the key did under
	// JSONEachRow. It is already the server default (verified on 26.6.3), so
	// this is belt-and-braces for a server configured otherwise.
	//
	// TRANSITIONAL DIVERGENCE, and it is NOT what this setting controls: on a
	// NULLABLE column an explicit null is stored as NULL whatever the setting
	// says — only an ABSENT key ever took the default. So a `Nullable(T) DEFAULT
	// …` column now stores NULL where it previously took its default. Verified
	// on 26.6.3: omitted key → default; explicit null → NULL at both settings.
	q.Set("input_format_null_as_default", "1")

	req, err := http.NewRequestWithContext(ctx, "POST", t.URL+"?"+q.Encode(), &buf)
	if err != nil {
		return fmt.Errorf("failed to create http request: %w", err)
	}
	// The configured headers first, so WaveHouse's own win over a
	// same-named one.
	for name, value := range t.Headers {
		req.Header.Set(name, value)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-ClickHouse-User", t.Username)
	req.Header.Set("X-ClickHouse-Key", t.Password)
	chconn.InjectTraceContext(ctx, req.Header)

	// TODO: future optimization: could build list for cache invalidation here while waiting on the network request
	resp, err := w.clients.For(t).Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// _, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 300 {
		return chconn.NewHTTPError(resp)
	}
	return nil
}

// errNoTarget marks noTargetError's failures.
var errNoTarget = errors.New("no ClickHouse connection is open")

// noTargetError is the failure of tenant id's inserts while it is on no pool:
// no longer served, or refused one, such as by the connection ceiling. No
// request is made.
func noTargetError(id tenant.ID) error {
	return fmt.Errorf("%w for tenant %s", errNoTarget, id)
}

// parkBatch disposes of a batch whose tenant has no ClickHouse connection in
// one pass: row-by-row isolation would fail every row the same way, logging
// two lines each. The tenant's DLQ switch is asked once for the batch, which
// is parked under its own topic — a tenant no longer served reads as on
// (dlqFor in internal/app) — or, switched off, left unacked for redelivery
// until the tenant has a pool.
func (w *IngestWorker) parkBatch(ctx context.Context, tableName string, msgs []parsedMsg, cause error) {
	id := msgs[0].tenant
	if w.dlqEnabled != nil && !w.dlqEnabled(id, tableName) {
		slog.ErrorContext(ctx, "batch cannot be inserted, DLQ disabled for table — left unacked, NATS will redeliver it until it can be or dlq is enabled", "tenant", id, "table", tableName, "rows", len(msgs), "cause", cause)
		countRows(ctx, tableName, rowsLeftUnacked, msgs...)
		return
	}
	slog.ErrorContext(ctx, "batch cannot be inserted, parking it on the DLQ", "tenant", id, "table", tableName, "rows", len(msgs), "cause", cause)
	for _, pm := range msgs {
		w.sendToDLQ(ctx, tableName, pm, cause.Error())
	}
}

func (w *IngestWorker) handleSuccess(ctx context.Context, tableName string, msgs []parsedMsg) {
	if len(msgs) == 0 {
		return
	}
	// Counted here, not after each ack: the rows are in ClickHouse whatever
	// the ack does. One whose ack fails can be redelivered, and is then
	// written and counted again, as every INSERT that succeeds is.
	countRows(ctx, tableName, rowsInserted, msgs...)
	// A batch is one tenant's (dispatchLoop keys its loops by tenant table),
	// so the first row names whose namespaces the insert changed.
	w.invalidate(ctx, msgs[0].tenant, tableName, msgs)

	// Record, then ack, in the background, tracked on ackWg: both wait on the
	// broker's disk (the embedded one syncs every write), so they stay off the
	// insert path. dispatchLoop drains ackWg only after every tableLoop has
	// returned, so each Add here happens-before that Wait — no race, no
	// reliance on synchronous flushing.
	w.ackWg.Go(func() {
		defer observability.Crash("ingest_worker", slog.String("tenant", msgs[0].tenant.String()), slog.String("table", tableName))
		w.record(context.WithoutCancel(ctx), tableName, msgs)
		var acks sync.WaitGroup
		for _, pm := range msgs {
			acks.Go(func() {
				defer observability.Crash("ingest_worker", slog.String("tenant", pm.tenant.String()), slog.String("table", tableName))
				if err := pm.msg.DoubleAck(context.WithoutCancel(ctx)); err != nil {
					slog.ErrorContext(context.WithoutCancel(ctx), "double ack failed for processed message", "error", err, "tenant", pm.tenant, "table", tableName)
				}
			})
		}
		acks.Wait()
	})
}

// record files a written batch in the replay history, in its order, before
// the acks let the queue drop it: from then on the history is the only place a
// replay finds the rows. Best effort, as the history always was: the rows are
// in ClickHouse, and one left unacked would be written again, so a failure is
// logged and the acks go ahead. Those rows are missing from replays.
func (w *IngestWorker) record(ctx context.Context, tableName string, msgs []parsedMsg) {
	written := make([]*mq.Message, len(msgs))
	for i, pm := range msgs {
		written[i] = pm.msg
	}
	if err := w.queue.Record(ctx, written); err != nil {
		slog.WarnContext(ctx, "written rows were not all recorded for replay; they are acked all the same, and a replay will not send the ones left out",
			"tenant", msgs[0].tenant, "table", tableName, "rows", len(msgs), "error", err)
	}
}

// invalidate bumps the cache namespaces a batch of inserts into tableName
// changed, for tenant id: the namespaces lead with the tenant (#583 story 8),
// so the same table under another tenant keeps its cached results. id is the
// batch's tenant, read off each message's topic (story 5). The table and
// scope go to the cache raw, as the structured-query read passes them; the
// cache escapes both sides alike.
//
// The set is the minimal one. Every msg here is for tableName, so a single
// scopeless write bumps the whole table — which subsumes every scope — and
// there's nothing more to add. Otherwise invalidate each distinct scope.
// Doing this here (we already loop the batch once, and know it's one table)
// keeps Cache.Invalidate a simple one-pass bump.
func (w *IngestWorker) invalidate(ctx context.Context, id tenant.ID, tableName string, msgs []parsedMsg) {
	seenScopes := make(map[string]struct{}, len(msgs))
	namespaces := make([]cache.Namespace, 0, len(msgs))

	for _, pm := range msgs {
		if pm.scope == "" {
			namespaces = []cache.Namespace{{Tenant: id, Table: tableName}}
			break
		}
		if _, exists := seenScopes[pm.scope]; exists {
			continue
		}
		seenScopes[pm.scope] = struct{}{}
		namespaces = append(namespaces, cache.Namespace{Tenant: id, Table: tableName, Scope: pm.scope})
	}

	if len(namespaces) == 0 {
		return
	}
	invCtx := trace.ContextWithSpanContext(context.WithoutCancel(ctx), trace.SpanContextFromContext(ctx))
	if _, err := w.cache.Invalidate(invCtx, namespaces); err != nil {
		// WARN, not ERROR: a shared backend defers and retries the bump, and
		// an outage would otherwise log an ERROR for every batch.
		slog.WarnContext(invCtx, "cache invalidation after insert did not land; the table's cached results may be stale until it does", "tenant", id, "table", tableName, "error", err)
	}
}

// withMetricTenant labels ctx's measurements with tenant id while id resolves
// to t, a ClickHouse target. A topic can name a tenant that was removed or
// never existed, or one with no pool (refused at boot over a nested
// directory, or at a reload, such as by the connection ceiling), and its
// measurements are recorded unlabeled instead,
// so such ids cannot take any of the process's tenant labels from the
// tenants it writes for (#891).
func withMetricTenant(ctx context.Context, id tenant.ID, t chconn.Target) context.Context {
	if t.URL == "" {
		return ctx
	}
	return observability.WithMetricTenant(ctx, id.String())
}

// rejectPoison disposes of a message the worker can never insert. The DLQ is
// preferred — the row is preserved for inspection and replay — and dropping is
// the fallback when the DLQ is off for the table of tenant id (the topic's),
// since redelivering a message that can never succeed would wedge the
// consumer behind it forever. A DLQ publish that FAILS leaves the message
// unacked, exactly as the isolation path does: that is a transient DLQ
// outage, and retrying beats destroying the row.
func (w *IngestWorker) rejectPoison(ctx context.Context, m *mq.Message, id tenant.ID, tableName, reason, detail string) {
	ctx = withMetricTenant(ctx, id, w.target(id))
	if w.dlqEnabled == nil || w.dlqEnabled(id, tableName) {
		// Backgrounded on ackWg for the same reason handleSuccess backgrounds its
		// acks: parkOnDLQ does a DLQ publish AND an fsync-bound DoubleAck,
		// and parseMsg runs on the dispatchLoop goroutine. When a whole backlog
		// is poison, done inline that is one publish plus one fsync per message
		// in series, with intake stalled behind it. dispatchLoop adds and
		// waits on the same goroutine, so each Add still happens-before the Wait.
		w.ackWg.Go(func() {
			defer observability.Crash("ingest_worker", slog.String("tenant", id.String()), slog.String("table", tableName))
			if w.parkOnDLQ(ctx, m, tableName, detail) {
				countPoison(ctx, tableName, reason, "parked")
			}
		})
		return
	}
	slog.ErrorContext(ctx, "unreadable envelope dropped — the DLQ is disabled for this table, and a message that can never insert must not redeliver forever",
		"tenant", id, "table", tableName, "reason", reason, "detail", detail)
	// Counted only once the ack lands, for the same reason the parked path waits
	// on parkOnDLQ's verdict: a failed ack leaves the message in the stream to be
	// redelivered and refused again, and "dropped" is documented to an operator as
	// a row that no longer exists anywhere. Counting before the ack would report
	// that about a row still sitting in the queue, once per redelivery.
	w.ackWg.Go(func() {
		defer observability.Crash("ingest_worker", slog.String("tenant", id.String()), slog.String("table", tableName))
		if err := m.DoubleAck(ctx); err != nil {
			slog.ErrorContext(ctx, "ack of a dropped unreadable envelope failed, so it stays in the stream and will be refused again",
				"tenant", id, "table", tableName, "reason", reason, "error", err)
			return
		}
		countPoison(ctx, tableName, reason, "dropped")
	})
}

// sendToDLQ parks a row that failed its own isolated INSERT, or whose tenant
// has no ClickHouse connection. Distinct from rejectPoison, which parks an
// envelope the worker could not read at all. A park that failed leaves the
// row in the stream, so it is counted as left unacked, not dead-lettered.
func (w *IngestWorker) sendToDLQ(ctx context.Context, tableName string, pm parsedMsg, errMsg string) {
	outcome := rowsLeftUnacked
	if w.parkOnDLQ(ctx, pm.msg, tableName, errMsg) {
		outcome = rowsDeadLettered
	}
	countRows(ctx, tableName, outcome, pm)
}

// parkOnDLQ parks one message on the dead-letter queue (under the topic it
// arrived on — the envelope may be unreadable) with the failure context in
// headers, then acks the original so the MQ stops redelivering it.
//
// Reports false in two distinct cases, both meaning "do not count this as a
// parking", and false does NOT imply nothing was published. A failed publish
// leaves the original unacked and parks nothing. A failed ack AFTER a
// successful publish leaves a DLQ copy behind but also leaves the original in
// the stream, so the next redelivery parks a second copy — counting the first
// would overstate the total by one per retry.
func (w *IngestWorker) parkOnDLQ(ctx context.Context, msg *mq.Message, tableName, errMsg string) bool {
	pubErr := w.queue.DeadLetter(ctx, msg,
		mq.WithHeader("X-DLQ-Table", tableName),
		mq.WithHeader("X-DLQ-Error", errMsg),
		mq.WithHeader("X-DLQ-Timestamp", time.Now().UTC().Format(time.RFC3339)),
	)
	if pubErr != nil {
		slog.ErrorContext(ctx, "DLQ publish failed, this data will continue retrying insertion indefinitely until the DLQ recovers", "table", tableName, "topic", msg.TopicKey(), "error", pubErr)
		return false
	}

	// DoubleAck original message so the MQ doesn't redeliver the corrupt data. A
	// failed ack leaves it in the stream, so the next redelivery publishes a
	// SECOND copy to the DLQ — report false so the caller does not count this
	// parking again on every retry. The duplicate copy is the residual cost:
	// a publish is not idempotent, so it cannot be taken back here.
	if err := msg.DoubleAck(ctx); err != nil {
		slog.ErrorContext(ctx, "parked on the DLQ but the ack failed, so the envelope stays in the stream and will be parked again on redelivery",
			"table", tableName, "topic", msg.TopicKey(), "error", err)
		return false
	}
	return true
}

// countPoison records one unreadable envelope under its disposition.
func countPoison(ctx context.Context, tableName, reason, disposition string) {
	poisonCounter.Add(ctx, 1, observability.MetricAttrs(ctx,
		attribute.String("table", tableName),
		attribute.String("reason", reason),
		attribute.String("disposition", disposition),
	))
}
