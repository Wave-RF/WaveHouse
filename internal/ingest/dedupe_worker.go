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
// refuse it the same way. So a slow table holds back its own shard and no
// other.
const (
	// DedupeIDHeader carries a record's dedupe id on the dedupe stage, and
	// DedupeRetentionHeader how long the id stays a duplicate once
	// committed, as a duration ("0s" is forever): the tenant's settings as
	// the request that accepted the record read them.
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
	return []mq.PublishOpt{mq.WithHeader(DedupeIDHeader, k.ID), mq.WithHeader(DedupeRetentionHeader, retention.String())}
}

var (
	dedupeRecords, _ = otel.Meter("wavehouse-ingest").Int64Counter(
		"wavehouse_dedupe_records_total",
		metric.WithDescription("Records the dedupe worker took off the dedupe stage, by result: unique (published to the ingest queue), duplicate (dropped), undeduped (published without a check: no dedupe id, or dedupe off for the tenant by then)"),
	)
	dedupeRetries, _ = otel.Meter("wavehouse-ingest").Int64Counter(
		"wavehouse_dedupe_retries_total",
		metric.WithDescription("Windows of records the dedupe worker tried again in place, by reason: store (the dedupe store could not answer), in_flight (another claim held an id), publish (the ingest queue did not take a record), commit (the claims could not be committed)"),
	)
)

var (
	dedupeResults      = []string{"unique", "duplicate", "undeduped"}
	dedupeRetryReasons = []string{"store", "in_flight", "publish", "commit"}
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
	stop = func(shutdownCtx context.Context) error {
		if h, ok := cons.(mq.Halter); ok {
			h.Halt()
		}
		cancel()
		err := waitOrDeadline(shutdownCtx, &w.wg)
		stopConsume()
		return err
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
	select {
	case lane <- msg:
	case <-w.ctx.Done():
	}
}

// run drains one lane a window at a time: the first record waiting and
// whatever is queued behind it, up to dedupeWindow.
func (w *dedupeWorker) run(lane <-chan *mq.Message) {
	for {
		var window []*mq.Message
		select {
		case <-w.ctx.Done():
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
			return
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
		if id := msg.Headers.Get(DedupeIDHeader); id != "" {
			recs[i].key = &dedupe.Key{Table: recs[i].topic.Table, ID: id}
			// A retention that does not parse is none: forever, the seed's.
			recs[i].retention, _ = time.ParseDuration(msg.Headers.Get(DedupeRetentionHeader))
		}
	}
	if !w.retry("store", func() (string, error) { return w.reserve(recs) }) {
		return false
	}
	if !w.retry("publish", func() (string, error) { return "publish", w.publish(recs) }) {
		return false
	}
	if !w.retry("commit", func() (string, error) { return "commit", w.commit(recs) }) {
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
// ends, which the tries after it wait out.
func (w *dedupeWorker) reserve(recs []dedupeRecord) (string, error) {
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
		for _, id := range order {
			var claims []dedupe.Claim
			for _, i := range byTenant[id] {
				if recs[i].claim.Status == dedupe.Claimed {
					claims = append(claims, recs[i].claim)
				}
			}
			if len(claims) == 0 {
				continue
			}
			if err := w.stores(id).Release(context.WithoutCancel(w.ctx), claims); err != nil {
				slog.WarnContext(w.ctx, "dedupe: release failed; the ids stay in flight until their lease ends", "tenant", id, "claims", len(claims), "error", err)
			}
		}
	}
	for _, id := range order {
		idx := byTenant[id]
		keys := make([]dedupe.Key, len(idx))
		for j, i := range idx {
			keys[j] = *recs[i].key
		}
		claims, err := w.stores(id).Reserve(w.ctx, keys, w.cfg.Lease)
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
// picks up where the last try stopped.
func (w *dedupeWorker) publish(recs []dedupeRecord) error {
	for i := range recs {
		rec := &recs[i]
		if !rec.publish || rec.published {
			continue
		}
		var opts []mq.PublishOpt
		if rec.claim.Status == dedupe.Claimed {
			opts = append(opts, mq.WithIdempotencyKey(dedupe.IdempotencyKey(rec.topic.Tenant, rec.claim.Key)))
		}
		if err := w.out.Publish(rec.msg.Ctx, rec.topic, rec.msg.Data, opts...); err != nil {
			return fmt.Errorf("tenant %s table %s: %w", rec.topic.Tenant, rec.topic.Table, err)
		}
		rec.published = true
	}
	return nil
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
		err := w.stores(g.id).Commit(context.WithoutCancel(w.ctx), groups[g], g.retention)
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
