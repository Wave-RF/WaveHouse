package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	mathrand "math/rand/v2"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// The dedupe worker (#968). A tenant with dedupe on has its records accepted
// onto the dedupe stage (mq.Stage) rather than the ingest queue, each
// carrying its dedupe id in a header. This worker takes them off it, a
// dedupe shard at a time and in the order the stage stored them: it claims
// their ids in the dedupe store, publishes the records it had not seen to the
// ingest queue under their idempotency key, commits the claims, and acks. A
// duplicate is acked and dropped. The request that accepted a record has
// answered long before, so nothing tells the client which of its records
// were duplicates: the cost of a store that can be slow or away without an
// ingest request failing for it.
//
// Order is strict within a shard. A store that cannot answer, or an id
// another claim still holds, stops the shard there: the worker keeps the
// window it has and tries it again, under a backoff, until it goes through.
// It does not hand the window back to try the next, as the ingest worker
// does with rows ClickHouse refuses: every record behind it is checked
// against the same store (the same table, under DynamoDB), which would
// refuse it the same way. So a slow table holds back its own shard, and no
// other where the broker delivers each shard on its own (the external one).
// The embedded broker delivers a tenant's stage as one queue, in order: a
// held shard's lane full, the handler waits on it, and that tenant's records
// for other shards wait behind it. Other tenants' do not.
//
// The ingest queue refusing a record as full holds the shard the same way,
// though what is full is one tenant's queue, or a partition or one table's
// cap in it, and the shard's other tables could be published: handing that
// table's records back to try the rest would have them come back out of
// their order, and dedupe keeps a shard's order before anything else.
const (
	// DedupeIDHeader carries a record's dedupe id on the dedupe stage, and
	// DedupeRetentionHeader how long the id stays a duplicate once
	// committed, as a duration ("0s" is forever): the tenant's settings as
	// the request that accepted the record read them. The id is carried in
	// its wire form (dedupe.Key.WireID): a broker may trim a header's value
	// (the NATS client does), and " x " and "x" are two ids; and an id too
	// long to store verbatim rides as the hash the store keeps, so that the
	// header stays small beside a record the queue's message limit bounds.
	DedupeIDHeader        = "Wh-Dedupe-Id"
	DedupeRetentionHeader = "Wh-Dedupe-Retention"

	// DedupeConsumerName is the dedupe worker's durable on a queue per
	// tenant (the embedded broker's).
	DedupeConsumerName = "dedupe-consumer"

	// dedupeWindow is the most records one Reserve covers: what the API's
	// ingest window was.
	dedupeWindow = 256
	// dedupeRetryBase and dedupeRetryMax bound the backoff a window that did
	// not go through is tried again under.
	dedupeRetryBase = 250 * time.Millisecond
	dedupeRetryMax  = 30 * time.Second
	// DedupeHandover is how long a dedupe shard given up waits for what its
	// worker holds to settle before another process may take it: long
	// enough that it does not, short of this process stopping. A shard is
	// held exactly while its store cannot answer or the ingest queue is
	// full, and a second process
	// working it then would pass the newer records on ahead of the ones
	// held here. It is the claims' slot expiry too, so that a record held
	// past the ack wait still counts as held, and the consumer keeps its
	// hold on a halted shard until it is released (HoldUntilReleased).
	DedupeHandover = 24 * time.Hour
	// dedupeInFlightPoll is the longest a window waits between tries while
	// another claim holds one of its ids. Such a claim is one a worker that
	// died left behind, and it lapses at its lease's end: the record is then
	// published again under its idempotency key, and the ingest queue drops
	// that copy only inside its duplicate window, which boot holds to the
	// lease twice over and a second (config's rule, and the topology
	// check's). A second's poll keeps the republish well inside it. A record
	// delivered again only after an mq.ack_wait longer than that window is
	// stored twice if its first publish landed: delivery is at least once.
	dedupeInFlightPoll = time.Second
)

// DedupeOpts is the publish options a record with dedupe key k goes onto the
// dedupe stage with.
func DedupeOpts(k dedupe.Key, retention time.Duration) []mq.PublishOpt {
	return []mq.PublishOpt{
		mq.WithHeader(DedupeIDHeader, k.WireID()),
		mq.WithHeader(DedupeRetentionHeader, retention.String()),
	}
}

// DedupeKey is the dedupe key of table that h carries, false for none. A
// value DedupeOpts could not have written is taken as the id it is.
func DedupeKey(table string, h mq.Headers) (dedupe.Key, bool) {
	v := h.Get(DedupeIDHeader)
	if v == "" {
		return dedupe.Key{}, false
	}
	if k, ok := dedupe.KeyFromWire(table, v); ok {
		return k, true
	}
	return dedupe.Key{Table: table, ID: v}, true
}

var (
	dedupeRecords, _ = otel.Meter("wavehouse-ingest").Int64Counter(
		"wavehouse_dedupe_records_total",
		metric.WithDescription("Records the dedupe worker took off the dedupe stage, by result: unique (published to the ingest queue), duplicate (dropped), undeduped (published without a check: no dedupe id, or dedupe off for the tenant by then)"),
	)
	dedupeRetries, _ = otel.Meter("wavehouse-ingest").Int64Counter(
		"wavehouse_dedupe_retries_total",
		metric.WithDescription("What the dedupe worker tried again, by reason. Each failed try of a window of records held in place: store (the dedupe store could not answer), in_flight (another claim held an id), queue_full (the ingest queue refused a record as full), publish (the ingest queue could not take a record for another reason), commit (the claims could not be committed)"),
	)
)

var (
	dedupeResults      = []string{"unique", "duplicate", "undeduped"}
	dedupeRetryReasons = []string{"store", "in_flight", "publish", "commit", "queue_full"}
)

// DedupeWorkerConfig is what StartDedupeWorker needs besides its queues.
type DedupeWorkerConfig struct {
	// Shards is dedupe.shards: the worker keeps the records of each in a
	// lane of its own, in order.
	Shards int
	// Lease is how long a claim stays pending (dedupe.lease).
	Lease time.Duration
	// Consumer is the consumer settings, the ingest worker's.
	Consumer ConsumerSettings
	// Served reports whether the process serves a tenant: only then do the
	// worker's measurements for its records carry the tenant label (#891).
	// nil labels none.
	Served func(tenant.ID) bool
}

// StartDedupeWorker consumes the dedupe stage: stage is its consumers
// (mq.Stage, or ClaimUnits over it), out the ingest queue, and stores a
// tenant's dedupe store. stop ends it and returns once its lanes have, or at
// ctx's deadline; what a lane still held is redelivered. failed reports
// delivery ending on its own, as Consumer.Consume's does.
func StartDedupeWorker(ctx context.Context, stage mq.ConsumerManager, out mq.Publisher, stores func(tenant.ID) dedupe.Deduplicator, cfg DedupeWorkerConfig) (stop func(context.Context) error, failed <-chan error, err error) {
	if stage == nil || out == nil || stores == nil {
		return nil, nil, errors.New("dedupe worker: the stage, the ingest queue and the stores are required")
	}
	cfg.Consumer = cfg.Consumer.withDefaults()
	if cfg.Shards <= 0 {
		cfg.Shards = 1
	}
	cons, err := stage.CreateConsumer(ctx, mq.ConsumerConfig{
		Durable:       DedupeConsumerName,
		AckWait:       cfg.Consumer.AckWait,
		MaxAckPending: cfg.Consumer.MaxAckPending,
		// A window is held for as long as its store cannot answer or the
		// ingest queue is full.
		HoldUntilReleased: true,
	})
	if err != nil {
		return nil, nil, err
	}
	observability.ZeroCounter(dedupeRecords, 0, observability.LabelSets(observability.Values("result", dedupeResults...))...)
	observability.ZeroCounter(dedupeRetries, 0, observability.LabelSets(observability.Values("reason", dedupeRetryReasons...))...)

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w := &dedupeWorker{ctx: runCtx, out: out, stores: stores, cfg: cfg, lanes: make([]chan *mq.Message, cfg.Shards)}
	for s := range w.lanes {
		w.lanes[s] = make(chan *mq.Message, dedupeWindow)
		w.wg.Add(1)
		go func() {
			defer observability.Crash("dedupe_worker")
			w.run(w.lanes[s])
			w.wg.Done()
		}()
	}
	stopConsume, deliveryEnded, err := cons.Consume(w.route, cfg.Consumer.Prefetch)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	// Stopping hands back what the lanes hold: the cancel has every lane
	// nak its window and what is queued behind it, and the handler nak what
	// still arrives, so the halt, which waits for the handler, is not held
	// up by a lane that is full. Handed back before the units are let go,
	// the records come back to the next owner ahead of anything newer. The
	// deadline bounds all of it, the halt and the units' release as well: a
	// broker that has stopped answering keeps the steps, in their order, on
	// a goroutine the caller no longer waits for.
	stop = func(shutdownCtx context.Context) error {
		cancel()
		done := make(chan struct{})
		go func() {
			defer observability.Crash("dedupe_worker")
			if h, ok := cons.(mq.Halter); ok {
				h.Halt()
			}
			w.wg.Wait()
			stopConsume()
			close(done)
		}()
		select {
		case <-done:
			return nil
		case <-shutdownCtx.Done():
			return shutdownCtx.Err()
		}
	}
	return stop, deliveryEnded, nil
}

type dedupeWorker struct {
	ctx    context.Context
	out    mq.Publisher
	stores func(tenant.ID) dedupe.Deduplicator
	cfg    DedupeWorkerConfig
	// lanes is one queue of delivered records per dedupe shard, each drained
	// by one goroutine, so a shard's records are handled in the order they
	// were delivered and a shard held up holds up no other.
	lanes []chan *mq.Message
	wg    sync.WaitGroup
}

// dedupeSleep waits d, and reports false if ctx is done first (tests cut it
// short).
var dedupeSleep = func(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// route hands a delivered record to its shard's lane, blocking while the
// lane is full: that holds back the record's delivery unit, which is the
// backpressure a shard held up needs.
func (w *dedupeWorker) route(msg *mq.Message) {
	topic := msg.Topic()
	lane := w.lanes[dedupe.ShardOf(topic.Tenant, topic.Table, len(w.lanes))]
	if w.ctx.Err() != nil {
		w.nak(msg)
		return
	}
	select {
	case lane <- msg:
		// Queued as the worker stopped, perhaps after its lane had drained
		// and gone: hand back what the lane still holds, this record too.
		if w.ctx.Err() != nil {
			w.drain(lane)
		}
	case <-w.ctx.Done():
		w.nak(msg)
	}
}

// nak hands a record back at once, for the worker is stopping.
func (w *dedupeWorker) nak(msg *mq.Message) {
	if err := msg.Nak(); err != nil {
		slog.DebugContext(msg.Ctx, "dedupe: could not hand a record back while stopping; it is delivered again after the ack wait", "error", err)
	}
}

// run drains one lane a window at a time: the first record waiting and
// whatever is queued behind it, up to dedupeWindow.
func (w *dedupeWorker) run(lane <-chan *mq.Message) {
	for {
		var window []*mq.Message
		select {
		case <-w.ctx.Done():
			w.drain(lane)
			return
		case msg := <-lane:
			window = append(window, msg)
		}
	fill:
		for len(window) < dedupeWindow {
			select {
			case msg := <-lane:
				window = append(window, msg)
			default:
				break fill
			}
		}
		if !w.handle(window) {
			w.drain(lane)
			return
		}
	}
}

// drain hands back what a stopping lane still has queued.
func (w *dedupeWorker) drain(lane <-chan *mq.Message) {
	for {
		select {
		case msg := <-lane:
			w.nak(msg)
		default:
			return
		}
	}
}

// abandon hands back a window the worker stops in the middle of: every
// record, and the claims of the ones not published,
// so that the next owner need not wait their lease out. A record published
// and not yet committed keeps its claim, which lapses: published again, the
// ingest queue drops it by its idempotency key.
//
// The records go back first, which costs the broker nothing it would not
// answer at once, and the claims after, a call to a tenant: a store that
// cannot answer, which is what a held window is held for, must not keep the
// records here past the stop's deadline.
func (w *dedupeWorker) abandon(recs []dedupeRecord) {
	var unpublished []*dedupeRecord
	for i := range recs {
		rec := &recs[i]
		w.nak(rec.msg)
		if rec.claim.Status == dedupe.Claimed && !rec.published {
			unpublished = append(unpublished, rec)
		}
	}
	w.release(unpublished)
}

// release gives up recs' claims, one call to each tenant's store, and
// forgets them. A release that fails leaves its ids in flight until their
// lease ends.
func (w *dedupeWorker) release(recs []*dedupeRecord) {
	byTenant := map[tenant.ID][]dedupe.Claim{}
	var order []tenant.ID
	for _, rec := range recs {
		if rec.claim.Status != dedupe.Claimed {
			continue
		}
		id := rec.topic.Tenant
		if _, ok := byTenant[id]; !ok {
			order = append(order, id)
		}
		byTenant[id] = append(byTenant[id], rec.claim)
		rec.claim = dedupe.Claim{}
	}
	for _, id := range order {
		if err := w.stores(id).Release(context.WithoutCancel(w.ctx), byTenant[id]); err != nil {
			slog.WarnContext(w.ctx, "dedupe: release failed; the ids stay in flight until their lease ends", "tenant", id, "claims", len(byTenant[id]), "error", err)
		}
	}
}

// dedupeRecord is one record of a window.
type dedupeRecord struct {
	msg       *mq.Message
	topic     mq.Topic
	key       *dedupe.Key
	retention time.Duration
	claim     dedupe.Claim
	// publish is whether the record goes to the ingest queue: not a
	// duplicate. published is whether it has, and committed whether its
	// claim has been.
	publish, published, committed bool
}

// handle takes one window through: claim, publish, commit, ack. It tries
// each step again in place until it goes through, and reports false only
// when the worker is stopping, with the window not acked.
func (w *dedupeWorker) handle(window []*mq.Message) bool {
	recs := make([]dedupeRecord, len(window))
	for i, msg := range window {
		recs[i] = dedupeRecord{msg: msg, topic: msg.Topic(), publish: true}
		if key, ok := DedupeKey(recs[i].topic.Table, msg.Headers); ok {
			recs[i].key = &key
			// A retention that does not parse is none: forever, the seed's.
			recs[i].retention, _ = time.ParseDuration(msg.Headers.Get(DedupeRetentionHeader))
		}
	}
	// The tenants an earlier try of this window already asked the store for.
	asked := map[tenant.ID]bool{}
	if !w.retry("store", func() (string, error) { return w.reserve(recs, asked) }) {
		w.abandon(recs)
		return false
	}
	if !w.retry("publish", func() (string, error) { return w.publish(recs) }) {
		w.abandon(recs)
		return false
	}
	if !w.retry("commit", func() (string, error) { return "commit", w.commit(recs) }) {
		w.abandon(recs)
		return false
	}
	counts := map[string]int64{}
	for i := range recs {
		rec := &recs[i]
		if err := rec.msg.Ack(); err != nil {
			// Redelivered, and then a duplicate of its own committed id.
			slog.WarnContext(rec.msg.Ctx, "dedupe: ack failed; the record is delivered again and dropped as a duplicate", "tenant", rec.topic.Tenant, "table", rec.topic.Table, "error", err)
		}
		switch {
		case !rec.publish:
			counts["duplicate"]++
		case rec.key == nil || rec.claim.Status != dedupe.Claimed:
			counts["undeduped"]++
		default:
			counts["unique"]++
		}
	}
	for result, n := range counts {
		dedupeRecords.Add(w.ctx, n, metric.WithAttributes(attribute.String("result", result)))
	}
	return true
}

// retry runs step until it succeeds, waiting out a growing, jittered backoff
// between tries, and reports false when the worker stops first. step names
// the reason a failed try is counted under.
func (w *dedupeWorker) retry(what string, step func() (reason string, err error)) bool {
	for attempt := 0; ; attempt++ {
		reason, err := step()
		if err == nil {
			return true
		}
		if w.ctx.Err() != nil {
			return false
		}
		wait := min(dedupeRetryBase<<min(attempt, 10), dedupeRetryMax)
		wait = wait/2 + mathrand.N(wait/2+1) //nolint:gosec // G404: backoff jitter, not a secret
		if reason == "in_flight" {
			wait = min(wait, dedupeInFlightPoll)
		}
		dedupeRetries.Add(w.ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
		if attempt == 0 || attempt%20 == 0 {
			slog.WarnContext(w.ctx, "dedupe: a window of records did not go through; holding its shard and trying again", "step", what, "reason", reason, "attempt", attempt+1, "retry_in", wait, "error", err)
		}
		if !dedupeSleep(w.ctx, wait) {
			return false
		}
	}
}

var errDedupeInFlight = errors.New("another claim holds a dedupe id of the window")

// reserve claims the window's ids, a tenant at a time, and marks the
// duplicates. On any failure it releases what it claimed, so the next try
// starts clean; a release that fails leaves its id in flight until the lease
// ends, which the tries after it wait out. asked is the tenants an earlier
// try got as far as asking for: a try stops at the first tenant that fails,
// so the ones behind it have not been asked yet, and what the store counts
// once per record it counts on their first.
func (w *dedupeWorker) reserve(recs []dedupeRecord, asked map[tenant.ID]bool) (string, error) {
	byTenant := map[tenant.ID][]int{}
	var order []tenant.ID
	for i := range recs {
		recs[i].claim, recs[i].publish = dedupe.Claim{}, true
		if recs[i].key == nil {
			continue
		}
		id := recs[i].topic.Tenant
		if _, ok := byTenant[id]; !ok {
			order = append(order, id)
		}
		byTenant[id] = append(byTenant[id], i)
	}
	release := func() {
		claimed := make([]*dedupeRecord, 0, len(recs))
		for i := range recs {
			claimed = append(claimed, &recs[i])
		}
		w.release(claimed)
	}
	for _, id := range order {
		idx := byTenant[id]
		keys := make([]dedupe.Key, len(idx))
		for j, i := range idx {
			keys[j] = *recs[i].key
		}
		ctx := w.tenantCtx(w.ctx, id)
		if asked[id] {
			ctx = dedupe.Retried(ctx)
		}
		asked[id] = true
		claims, err := w.stores(id).Reserve(ctx, keys, w.cfg.Lease)
		if errors.Is(err, dedupe.ErrDisabled) {
			// Dedupe went off for the tenant after the record was accepted:
			// published as its records are from now on, without a check.
			continue
		}
		if err != nil {
			release()
			return "store", fmt.Errorf("tenant %s: %w", id, err)
		}
		inFlight := false
		for j, i := range idx {
			recs[i].claim = claims[j]
			switch claims[j].Status {
			case dedupe.Duplicate:
				recs[i].publish = false
			case dedupe.InFlight:
				inFlight = true
			case dedupe.Claimed:
			}
		}
		if inFlight {
			release()
			return "in_flight", fmt.Errorf("tenant %s: %w", id, errDedupeInFlight)
		}
	}
	return "", nil
}

// publish sends the window's records that are not duplicates to the ingest
// queue, in order, each claimed one under its idempotency key, so a record
// sent again after a try whose outcome was not known is stored once. It
// picks up where the last try stopped, and stops at the first record the
// queue does not take, whose reason it reports: queue_full for a queue that
// refused the record as full, publish for any other failure.
func (w *dedupeWorker) publish(recs []dedupeRecord) (string, error) {
	for i := range recs {
		rec := &recs[i]
		if !rec.publish || rec.published {
			continue
		}
		var opts []mq.PublishOpt
		if rec.claim.Status == dedupe.Claimed {
			opts = append(opts, mq.WithIdempotencyKey(dedupe.IdempotencyKey(rec.topic.Tenant, rec.claim.Key)))
		}
		if err := w.out.Publish(w.tenantCtx(rec.msg.Ctx, rec.topic.Tenant), rec.topic, rec.msg.Data, opts...); err != nil {
			reason := "publish"
			if errors.Is(err, mq.ErrQueueFull) {
				reason = "queue_full"
			}
			return reason, fmt.Errorf("tenant %s table %s: %w", rec.topic.Tenant, rec.topic.Table, err)
		}
		rec.published = true
	}
	return "", nil
}

// tenantCtx labels ctx's measurements with tenant id, if the process serves
// it.
func (w *dedupeWorker) tenantCtx(ctx context.Context, id tenant.ID) context.Context {
	if w.cfg.Served == nil || !w.cfg.Served(id) {
		return ctx
	}
	return observability.WithMetricTenant(ctx, id.String())
}

// commit makes the published records' claims duplicates for their retention.
// A claim whose lease ran out while the window was held is committed all the
// same: its record is published (Deduplicator.Commit).
func (w *dedupeWorker) commit(recs []dedupeRecord) error {
	type group struct {
		id        tenant.ID
		retention time.Duration
	}
	groups := map[group][]dedupe.Claim{}
	var order []group
	for i := range recs {
		rec := &recs[i]
		if rec.claim.Status != dedupe.Claimed || !rec.published || rec.committed {
			continue
		}
		g := group{rec.topic.Tenant, rec.retention}
		if _, ok := groups[g]; !ok {
			order = append(order, g)
		}
		groups[g] = append(groups[g], rec.claim)
	}
	for _, g := range order {
		err := w.stores(g.id).Commit(w.tenantCtx(context.WithoutCancel(w.ctx), g.id), groups[g], g.retention)
		if errors.Is(err, dedupe.ErrDisabled) {
			err = nil // dedupe went off since the claim: nothing to remember
		}
		if err != nil {
			return fmt.Errorf("tenant %s: %w", g.id, err)
		}
		// A later try of the window leaves these be.
		for i := range recs {
			if recs[i].topic.Tenant == g.id && recs[i].retention == g.retention && recs[i].claim.Status == dedupe.Claimed && recs[i].published {
				recs[i].committed = true
			}
		}
	}
	return nil
}
