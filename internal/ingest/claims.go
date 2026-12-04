package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Wave-RF/WaveHouse/internal/coord"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// Shard claims: over a sharded queue (mq.Sharded), each unit — one shard of
// one partition — is consumed by one ingest process, so every table, which
// lives in one unit, has one process batching its inserts. The broker makes
// that exclusive (one pinned puller receives at a time); the claims make it
// balanced.
//
// Membership. Each process holds one lease, "ingest.m<j>" for the lowest free
// j below the number of configured units (at most maxMembers), and every tick
// reads which slots are live (coord.Observer). A process without a slot
// idles.
//
// Assignment. Every process computes the same owner for every unit from the
// live slots (assignUnits: rendezvous hashing capped at an even share), and
// consumes the units assigned to its own slot. Two processes whose views of
// the members differ may both pull a unit, and the broker delivers it to one
// of them. Views can differ for up to a lease: each process starts a
// silent member's expiry clock when it first sees it.
//
// Handover. A unit no longer assigned here stops fetching while keeping the
// broker's pin, waits until the rows it delivered are settled (bounded by
// Handover), then releases the pin, so the next owner receives at once and
// only rows newer than the ones written here. A clean stop halts every unit
// first (Halt), so the worker can flush what it holds, and releases them
// after.
//
// Takeover. A unit whose owner in the previous tick's view is no longer a
// member is reset to its ack floor before it is consumed (ResetOrphaned), so
// the dead owner's unacked rows come back at once instead of after ack_wait.
// The broker refuses the reset while the unit is pinned or was recently
// active, so the membership view alone never resets a live owner's rows;
// the unit then waits, unbound, and is tried again next tick, up to
// orphanWait. On a process's first tick,
// which has no previous view, only when it is the one live member: then
// whatever holds rows unpinned is gone. That covers the only process
// restarting after a clean stop, which resigned its lease. After a crash
// the dead run's lease still counts as live for a lease duration, so the
// restarted process takes the units assigned to its own slot without a
// reset (their rows come back after ack_wait), and the dead slot's units by
// the takeover above once its lease has lapsed. Never after pulling: a
// reset also redelivers the caller's own unacked rows.
//
// Memory. Each unit may hold delivered and unsettled rows up to its share of
// MaxHeld: an even share over the units this process is assigned, and never
// less than twice the worker's prefetch (or MaxHeld, if smaller), so a unit
// at its share still has a fetch-ahead in hand while as many rows are being
// written. At its share a unit fetches only what keeps its pin (the
// broker's: a row every few seconds, at most one ack_wait's worth past the
// share), and the broker keeps the rest; a stuck unit never takes another
// unit's share. The process holds about max(MaxHeld, units × two
// prefetches) at most.
const (
	memberLeasePrefix = "ingest.m"

	defaultUnownedEvery = 15 * time.Second
	// settlePoll is how often a handover checks its rows have settled.
	settlePoll = 50 * time.Millisecond
	// bindEscalate is how long a configured unit may fail to bind, for a
	// reason that may pass, before each failure logs an error.
	bindEscalate = time.Minute
	// tickTimeout bounds one tick's requests.
	tickTimeout = 10 * time.Second
	// releaseWait bounds a lease resign or a unit's release.
	releaseWait = 5 * time.Second
	// maxMembers caps the membership slots, and so the ingest processes that
	// get work, whatever the unit count: every tick reads every slot.
	maxMembers = 64
	// membershipReaders is how many slots a tick reads at once.
	membershipReaders = 16
	// orphanWait bounds how long a unit taken over waits for its dead
	// owner's pin to lapse before it is bound anyway: past it, whoever holds
	// the pin is alive, and the broker's pin decides.
	orphanWait = 30 * time.Second
)

func memberLease(j int) string { return memberLeasePrefix + strconv.Itoa(j) }

// ClaimConfig tunes ClaimShards.
type ClaimConfig struct {
	// Every is how often membership is read and units claimed or given up;
	// default coord.RetryPeriod.
	Every time.Duration
	// Handover bounds how long a unit given up waits for its delivered rows
	// to settle before it is released: the worker's ack wait (boot config's
	// mq.ack_wait, which internal/app passes), after which the broker
	// redelivers them anyway; default mq.DefaultAckWait.
	Handover time.Duration
	// MaxHeld is the process's budget of rows delivered and not yet settled,
	// shared out per unit (see Memory above): the worker's max ack pending
	// (mq.max_ack_pending); default mq.DefaultMaxAckPending.
	MaxHeld int
	// UnownedEvery is how often the lowest live member reads every unit's
	// backlog, and which have rows and no owner; default 15s.
	UnownedEvery time.Duration
	// SlotExpiry frees a delivered row's MaxHeld slot if the worker never
	// settles it: by then the broker redelivers the row anyway. The worker's
	// ack wait, like Handover; default mq.DefaultAckWait.
	SlotExpiry time.Duration
}

// shardedQueue is a queue ClaimShards can share out.
type shardedQueue interface {
	Queue
	mq.Sharded
}

// ClaimShards wraps q so that its consumer takes only the units this process
// is assigned through c, which every ingest process must share and which
// must implement coord.Observer. q must implement mq.Sharded.
func ClaimShards(q Queue, c coord.Coordinator, cfg ClaimConfig) (Queue, error) {
	sq, ok := q.(shardedQueue)
	if !ok {
		return nil, fmt.Errorf("shard claims need a sharded queue, got %T", q)
	}
	obs, ok := c.(coord.Observer)
	if !ok {
		return nil, fmt.Errorf("shard claims need a coordinator that observes leases, got %T", c)
	}
	if cfg.Every <= 0 {
		cfg.Every = coord.RetryPeriod
	}
	if cfg.Handover <= 0 {
		cfg.Handover = mq.DefaultAckWait
	}
	if cfg.MaxHeld <= 0 {
		cfg.MaxHeld = mq.DefaultMaxAckPending
	}
	if cfg.UnownedEvery <= 0 {
		cfg.UnownedEvery = defaultUnownedEvery
	}
	if cfg.SlotExpiry <= 0 {
		cfg.SlotExpiry = mq.DefaultAckWait
	}
	cq := &claimingQueue{Queue: q, sq: sq, c: c, obs: obs, cfg: cfg}
	if h, ok := q.(mq.Deferrer); ok {
		return &deferringClaims{claimingQueue: cq, h: h}, nil
	}
	return cq, nil
}

type claimingQueue struct {
	Queue
	sq  shardedQueue
	c   coord.Coordinator
	obs coord.Observer
	cfg ClaimConfig
	// loop is the claims of the consumer last started, for claimOf.
	loop atomic.Pointer[claimLoop]
}

// claimOf is this process's claim on unit, nil for a unit it does not hold:
// one it never took, or has released. A unit it is handing on still has
// one. It is there before the unit delivers its first row here.
func (q *claimingQueue) claimOf(unit string) *claim {
	l := q.loop.Load()
	if l == nil {
		return nil
	}
	cl, _ := l.taken.Load(unit)
	held, _ := cl.(*claim)
	return held
}

// deferringClaims is a claimingQueue over a queue that can defer rows
// (mq.Deferrer), which it narrows to the tables of the units this process
// holds: each table's deferred rows are read back by one process, the one
// that receives the table's new rows. Any process may defer a row, as it may
// receive one while its unit is handed on.
type deferringClaims struct {
	*claimingQueue
	h mq.Deferrer
}

func (q *deferringClaims) Defer(ctx context.Context, msgs []*mq.Message) ([]bool, error) {
	return q.h.Defer(ctx, msgs)
}

// FetchDeferred is errDeferredElsewhere for a table whose unit this process
// does not hold to read from (claim.reads). The rows it returns count as
// the unit's own until they settle, so a handover of the unit waits for them
// as it waits for the rows the unit delivered: the next owner reads the
// table's deferred rows only after this process has let go of them.
func (q *deferringClaims) FetchDeferred(ctx context.Context, table mq.Topic, limit int) ([]*mq.Message, bool, error) {
	cl := q.claimOf(q.h.DeferredUnit(table))
	// Counted across the fetch itself, and from before the unit can start
	// leaving, so a handover waits for what the fetch returns.
	if !cl.reserve() {
		return nil, false, errDeferredElsewhere
	}
	defer cl.inflight.Add(-1)
	msgs, drained, err := q.h.FetchDeferred(ctx, table, limit)
	if err != nil {
		return nil, false, err
	}
	if !cl.reads() {
		for _, m := range msgs {
			_ = m.Nak()
		}
		return nil, false, errDeferredElsewhere
	}
	for _, m := range msgs {
		cl.inflight.Add(1)
		letGo := sync.OnceFunc(func() { cl.inflight.Add(-1) })
		expire := time.AfterFunc(q.cfg.SlotExpiry, letGo)
		m.OnSettled(func() { expire.Stop(); letGo() })
	}
	return msgs, drained, nil
}

// DeferredTables lists the tables with deferred rows whose units this
// process holds to read from.
func (q *deferringClaims) DeferredTables(ctx context.Context) ([]mq.Topic, error) {
	tables, err := q.h.DeferredTables(ctx)
	return slices.DeleteFunc(tables, func(t mq.Topic) bool { return !q.claimOf(q.h.DeferredUnit(t)).reads() }), err
}

func (q *deferringClaims) DeferredUnit(table mq.Topic) string { return q.h.DeferredUnit(table) }

func (q *deferringClaims) HasDeferred(ctx context.Context, table mq.Topic) (bool, error) {
	return q.h.HasDeferred(ctx, table)
}

// DeferredEpoch is the take this process holds table's unit by, numbered
// from 1 and new each time it takes the unit, and 0 for a unit it does not
// hold. A table whose unit was taken again since its batcher last looked
// may have rows another process deferred meanwhile. A unit being handed on
// keeps its take until it is released, so the rows it still holds are
// checked against the deferred queue like any other.
func (q *deferringClaims) DeferredEpoch(table mq.Topic) uint64 {
	if cl := q.claimOf(q.h.DeferredUnit(table)); cl != nil {
		return cl.take
	}
	return 0
}

// CreateConsumer checks every configured unit's durable now, as a consumer
// of all of them would, so a missing one still refuses boot; units are bound
// one by one as they are claimed.
func (q *claimingQueue) CreateConsumer(ctx context.Context, cfg mq.ConsumerConfig) (mq.Consumer, error) {
	if cfg.Units != nil {
		return nil, errors.New("a claiming consumer chooses its own units")
	}
	configured, _ := q.sq.IngestUnits()
	if len(configured) == 0 {
		return nil, errors.New("shard claims need at least one unit")
	}
	check := cfg
	check.Units = configured
	if _, err := q.sq.CreateConsumer(ctx, check); err != nil {
		return nil, err
	}
	return &claimingConsumer{q: q, ctx: ctx, cfg: cfg}, nil
}

type claimingConsumer struct {
	q   *claimingQueue
	ctx context.Context
	cfg mq.ConsumerConfig
	// loop is the running claims, once Consume has started them.
	loop atomic.Pointer[claimLoop]
}

// Consume starts claiming. stop ends it, releasing every unit held and
// resigning the membership lease; failed reports, exactly once, a configured
// unit's delivery ending on its own or a unit that could not be bound
// because its durable or stream is gone or no longer fits.
func (c *claimingConsumer) Consume(handler func(*mq.Message), prefetch int) (func(), <-chan error, error) {
	configured, _ := c.q.sq.IngestUnits()
	loopCtx, cancel := context.WithCancel(context.WithoutCancel(c.ctx))
	l := &claimLoop{
		q: c.q, ctx: loopCtx, cancel: cancel, cfg: c.cfg, handler: handler, prefetch: prefetch,
		slots: min(len(configured), maxMembers), configured: map[string]bool{},
		owned: map[string]*claim{}, releasing: map[string]*claim{}, orphaned: map[string]time.Time{},
		unbound: map[string]time.Time{},
		failed:  make(chan error, 1), halting: make(chan struct{}), quit: make(chan struct{}), done: make(chan struct{}),
	}
	l.share.Store(int64(c.q.cfg.MaxHeld))
	for _, u := range configured {
		l.configured[u] = true
	}
	var err error
	if l.gauges, err = registerClaimGauges(l); err != nil {
		slog.Warn("ingest: shard claim gauges not registered", "error", err)
	}
	observability.ZeroCounter(claimEvents, 0, observability.LabelSets(observability.Values("event", claimEventNames...))...)
	c.loop.Store(l)
	c.q.loop.Store(l)
	go func() {
		defer observability.Crash("shard_claims")
		l.run()
		close(l.done)
	}()
	return l.stop, l.failed, nil
}

// Halt implements mq.Halter: no unit is taken or given up any more, and every
// unit stops fetching while keeping its pin; it returns once what they
// fetched has reached the handler. stop, after the worker has flushed,
// releases them.
func (c *claimingConsumer) Halt() {
	if l := c.loop.Load(); l != nil {
		l.halt()
	}
}

// claimLoop is one process's claims. member, owned, prev, unbound and
// lastUnowned belong to the run goroutine (and to halt and stop once it has
// exited); releasing is shared with the handovers.
type claimLoop struct {
	q          *claimingQueue
	ctx        context.Context
	cancel     context.CancelFunc
	cfg        mq.ConsumerConfig
	handler    func(*mq.Message)
	prefetch   int
	slots      int
	configured map[string]bool

	member     coord.Term
	memberSnap atomic.Pointer[coord.Term] // member, for readers off the run goroutine
	slot       int
	owned      map[string]*claim
	prev       map[string]int // the previous tick's owners, nil before the first
	// orphaned holds the units taken over from a dead owner that still wait
	// for a reset, and since when.
	orphaned map[string]time.Time
	// unbound holds the configured units whose bind keeps failing, and since
	// when.
	unbound     map[string]time.Time
	lastUnowned time.Time

	// taken is the claim on each unit held or being handed on
	// (claimingQueue.claimOf), read off the run goroutine; takes numbers them.
	taken sync.Map // string → *claim
	takes atomic.Uint64

	mu        sync.Mutex
	releasing map[string]*claim
	handovers sync.WaitGroup

	// share is each unit's cap on rows delivered and unsettled, as of the
	// last tick; held counts them across the units.
	share, held atomic.Int64

	ownedGauge, membersGauge, unownedGauge atomic.Int64
	// ownedUnits is the units held as of the last tick, and unitStates every
	// unit's backlog as the lowest live member last read it (nil elsewhere).
	ownedUnits atomic.Pointer[[]string]
	unitStates atomic.Pointer[[]mq.UnitState]
	rankZero   atomic.Bool
	gauges     metric.Registration

	failed            chan error
	reported, stopped atomic.Bool
	// halting ends the ticks (halt); quit also cuts handovers short (stop).
	halting, quit, done chan struct{}
	haltOnce, stopOnce  sync.Once
}

// claim is one unit this process holds.
type claim struct {
	unit     string
	cons     mq.Consumer
	stopOnce sync.Once
	stopFn   func()
	// inflight counts rows delivered and not yet settled, the unit's and the
	// deferred rows of its tables this process fetched.
	inflight atomic.Int64
	// take numbers this hold on the unit (deferringClaims.DeferredEpoch).
	take uint64
	// free is set once no other consumer holds the unit (mq.UnitHolder): a
	// unit is bound as soon as it is assigned, while its previous owner may
	// still be writing what it holds, deferred rows included. leaving is set
	// once this process gives the unit up.
	free, leaving atomic.Bool
	// handing orders a deferred read's start against the unit's giving up
	// (reserve, leave).
	handing sync.Mutex
	// halted closes once the unit has stopped fetching.
	halted chan struct{}
}

// reads reports whether this process may read the deferred rows of the
// unit's tables: it holds the unit, no other consumer does, and it is not
// handing it on. A nil claim reads nothing.
func (cl *claim) reads() bool {
	return cl != nil && cl.free.Load() && !cl.leaving.Load()
}

// reserve counts one deferred read in the unit's inflight if the unit reads,
// reporting whether it did. It and leave exclude each other, so a handover
// either finds the read counted or the read finds the unit leaving.
func (cl *claim) reserve() bool {
	if cl == nil {
		return false
	}
	cl.handing.Lock()
	defer cl.handing.Unlock()
	if !cl.reads() {
		return false
	}
	cl.inflight.Add(1)
	return true
}

// leave marks the unit as being given up: no deferred read starts from here.
func (cl *claim) leave() {
	cl.handing.Lock()
	cl.leaving.Store(true)
	cl.handing.Unlock()
}

// stop halts the unit's fetching, keeping its pin, and returns once what it
// fetched has reached the handler, where the consumer can tell (mq.Halter).
func (cl *claim) stop() {
	cl.stopOnce.Do(func() {
		if h, ok := cl.cons.(mq.Halter); ok {
			h.Halt()
		}
		if cl.stopFn != nil {
			cl.stopFn()
		}
		close(cl.halted)
	})
}

func (l *claimLoop) run() {
	t := time.NewTicker(l.q.cfg.Every)
	defer t.Stop()
	for {
		l.tick()
		select {
		case <-l.halting:
			return
		case <-t.C:
		}
	}
}

// tick reads membership, then gives up or takes units to match this
// process's assignment. A failed read skips the rest of the tick: acting on
// a partial view of the members would move units for nothing.
func (l *claimLoop) tick() {
	ctx, cancel := context.WithTimeout(l.ctx, tickTimeout)
	defer cancel()
	defer l.snapshotOwned()
	defer func() { m := l.member; l.memberSnap.Store(&m) }()
	l.reap()
	if l.member == nil {
		l.joinMembers(ctx)
	}
	live, err := l.readMembers(ctx)
	if err != nil {
		l.warn("ingest: could not read the shard claim membership", err)
		return
	}
	l.membersGauge.Store(int64(len(live)))
	// Apart, so processes whose lists of extras differ for a while (each
	// refreshes it on its own timer) still agree on the configured units.
	configured, extra := l.q.sq.IngestUnits()
	assignment := assignUnits(configured, live)
	maps.Copy(assignment, assignUnits(extra, live))
	mine := l.member != nil && slices.Contains(live, l.slot)
	targets := map[string]bool{}
	if mine {
		for u, s := range assignment {
			if s == l.slot {
				targets[u] = true
			}
		}
	}
	if len(targets) > 0 {
		l.share.Store(int64(unitShare(l.q.cfg.MaxHeld, len(targets), l.prefetch)))
	}
	l.giveUp(targets)
	l.take(ctx, targets, len(targets), live)
	l.freeUnits(ctx)
	l.prev = assignment
	l.rankZero.Store(mine && len(live) > 0 && live[0] == l.slot)
	l.readUnowned()
}

// snapshotOwned publishes what the process holds for the gauges.
func (l *claimLoop) snapshotOwned() {
	units := slices.Sorted(maps.Keys(l.owned))
	l.ownedUnits.Store(&units)
	l.ownedGauge.Store(int64(len(units)))
}

// memberTerm is the membership term as of the last tick, nil for none.
func (l *claimLoop) memberTerm() coord.Term {
	if t := l.memberSnap.Load(); t != nil {
		return *t
	}
	return nil
}

// readMembers reads which membership slots are live, a few at a time.
func (l *claimLoop) readMembers(ctx context.Context) ([]int, error) {
	held := make([]bool, l.slots)
	errs := make([]error, l.slots)
	sem := make(chan struct{}, membershipReaders)
	var wg sync.WaitGroup
	for j := range l.slots {
		sem <- struct{}{}
		wg.Go(func() {
			defer observability.Crash("shard_claims")
			defer func() { <-sem }()
			held[j], errs[j] = l.q.obs.Held(ctx, memberLease(j))
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	var live []int
	for j, h := range held {
		if h {
			live = append(live, j)
		}
	}
	return live, nil
}

// reap drops the membership term if it ended under this process; the same
// tick joins again, and gives up whatever the new slot is not assigned.
func (l *claimLoop) reap() {
	if l.member == nil {
		return
	}
	select {
	case <-l.member.Done():
		slog.Warn("ingest: lost the shard claim membership lease; giving up every shard", "slot", l.slot, "error", l.member.Err())
		claimEvents.Add(context.Background(), 1, eventAttr("lost"))
		l.member = nil
	default:
	}
}

// joinMembers takes the lowest free membership slot. With every slot taken,
// or on an error, the process stays a member of none this tick.
func (l *claimLoop) joinMembers(ctx context.Context) {
	for j := range l.slots {
		term, err := l.q.c.TryAcquire(ctx, memberLease(j))
		switch {
		case err == nil:
			l.member, l.slot = term, j
			slog.Info("ingest: joined the shard claim membership", "slot", j)
			return
		case errors.Is(err, coord.ErrHeld):
		case errors.Is(err, coord.ErrClosed):
			return
		default:
			l.warn("ingest: could not join the shard claim membership", err)
			return
		}
	}
}

// freeUnits marks each unit held that no other consumer holds any longer
// (claim.free), asking the broker about the ones not marked yet: until then
// the unit's previous owner may still be writing its tables' deferred rows.
func (l *claimLoop) freeUnits(ctx context.Context) {
	for _, cl := range l.owned {
		if cl.free.Load() {
			continue
		}
		h, ok := cl.cons.(mq.UnitHolder)
		if !ok {
			cl.free.Store(true)
			continue
		}
		if free, err := h.Uncontested(ctx); err == nil && free {
			cl.free.Store(true)
		}
	}
}

// giveUp hands on every unit held that is not a target, and forgets the
// takeovers of units that are no longer targets.
func (l *claimLoop) giveUp(targets map[string]bool) {
	for u := range l.orphaned {
		if !targets[u] {
			delete(l.orphaned, u)
		}
	}
	for _, u := range slices.Sorted(maps.Keys(l.owned)) {
		if targets[u] {
			continue
		}
		cl := l.owned[u]
		delete(l.owned, u)
		cl.leave()
		l.mu.Lock()
		l.releasing[u] = cl
		l.mu.Unlock()
		l.handovers.Go(func() {
			defer observability.Crash("shard_claims", slog.String("unit", cl.unit))
			l.handOver(cl)
		})
	}
}

// take binds every target not held yet. A unit whose previous owner is no
// longer a member is reset first, so its unsettled rows come back at once.
func (l *claimLoop) take(ctx context.Context, targets map[string]bool, count int, live []int) {
	for _, u := range slices.Sorted(maps.Keys(targets)) {
		if _, ok := l.owned[u]; ok || l.isReleasing(u) {
			continue
		}
		owner, known := l.prev[u]
		dead := known && owner != l.slot && !slices.Contains(live, owner)
		alone := l.prev == nil && len(live) == 1 && live[0] == l.slot
		if dead || alone {
			if _, waiting := l.orphaned[u]; !waiting {
				l.orphaned[u] = time.Now()
			}
		}
		if since, ok := l.orphaned[u]; ok {
			switch reset, err := l.q.sq.ResetOrphaned(ctx, u); {
			case errors.Is(err, mq.ErrUnitHeld) && time.Since(since) < orphanWait:
				continue // its pin has not lapsed yet, or it was active too recently
			case errors.Is(err, mq.ErrUnitHeld):
			case err != nil:
				l.warn("ingest: could not take over a shard's unsettled rows; they come back after ack_wait", err)
			case reset:
				claimEvents.Add(context.Background(), 1, eventAttr("reset"))
				slog.Info("ingest: took over a shard's unsettled rows", "unit", u, "waited", time.Since(since).Round(time.Millisecond))
			}
			delete(l.orphaned, u)
		}
		if err := l.open(u, count); err != nil {
			if !l.configured[u] {
				slog.Info("ingest: could not bind a shard durable outside the configured ones", "unit", u, "error", err)
				continue
			}
			if errors.Is(err, mq.ErrConsumerNotFound) || errors.Is(err, mq.ErrConsumerMismatch) {
				// Its durable or stream is gone, or the durable no longer
				// fits: the same end as a delivery the broker ends because
				// the durable was deleted under it.
				l.fail(fmt.Errorf("shard %s: %w: %w", u, mq.ErrDeliveryEnded, err))
				return
			}
			// Anything else (a request the server did not answer while a
			// consumer leader moves) is tried again next tick; the unit
			// shows as unowned meanwhile, and a failure that lasts logs an
			// error.
			claimEvents.Add(context.Background(), 1, eventAttr("bind_failed"))
			since, ok := l.unbound[u]
			if !ok {
				since = time.Now()
				l.unbound[u] = since
			}
			err = fmt.Errorf("shard %s: %w", u, err)
			if unbound := time.Since(since); unbound >= bindEscalate && l.ctx.Err() == nil {
				slog.Error("ingest: a shard has not been bound for a while; its rows wait", "unbound_for", unbound.Round(time.Second), "error", err)
			} else {
				l.warn("ingest: could not bind a shard; trying again next tick", err)
			}
			continue
		}
		delete(l.unbound, u)
	}
}

func (l *claimLoop) isReleasing(u string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, ok := l.releasing[u]
	return ok
}

// unitShare is each of count units' cap on rows delivered and unsettled:
// an even share of maxHeld, and never under twice the prefetch, so a unit
// at its cap still has a fetch-ahead in hand while as many rows are being
// written.
func unitShare(maxHeld, count, prefetch int) int {
	return max(min(maxHeld, 2*prefetch), maxHeld/max(1, count))
}

// open binds unit u and starts delivering it, under the unit's share of
// MaxHeld, counting each row until it settles.
func (l *claimLoop) open(u string, count int) error {
	cfg := l.cfg
	cfg.Units = []string{u}
	cfg.MaxHeld = func() int { return int(l.share.Load()) }
	cons, err := l.q.sq.CreateConsumer(l.ctx, cfg)
	if err != nil {
		return err
	}
	cl := &claim{unit: u, cons: cons, halted: make(chan struct{}), take: l.takes.Add(1)}
	if _, ok := cons.(mq.UnitHolder); !ok {
		cl.free.Store(true) // a consumer that cannot say is taken to hold its unit alone
	}
	share := l.prefetch
	if share > 0 {
		share = max(1, share/max(1, count))
	}
	l.taken.Store(u, cl)
	stop, failed, err := cons.Consume(func(m *mq.Message) {
		cl.inflight.Add(1)
		l.held.Add(1)
		// The row leaves this process's hands at its first settle attempt,
		// or, if the worker never makes one (it leaves some rows for the
		// broker to redeliver), once the broker would redeliver it anyway.
		letGo := sync.OnceFunc(func() {
			cl.inflight.Add(-1)
			l.held.Add(-1)
		})
		expire := time.AfterFunc(l.q.cfg.SlotExpiry, letGo)
		m.OnSettled(func() { expire.Stop(); letGo() })
		l.handler(m)
	}, share)
	if err != nil {
		l.taken.Delete(u)
		return err
	}
	cl.stopFn = stop
	l.owned[u] = cl
	l.watch(cl, failed)
	claimEvents.Add(context.Background(), 1, eventAttr("taken"))
	slog.Info("ingest: took a shard", "unit", u, "slot", l.slot)
	return nil
}

// watch reports a configured unit's delivery ending on its own; an extra's
// ending is the operator deleting it once drained.
func (l *claimLoop) watch(cl *claim, failed <-chan error) {
	go func() {
		defer observability.Crash("shard_claims", slog.String("unit", cl.unit))
		select {
		case err := <-failed:
			if !l.configured[cl.unit] {
				slog.Info("ingest: stopped draining a shard outside the configured ones", "unit", cl.unit, "reason", err)
				return
			}
			l.fail(fmt.Errorf("shard %s: %w", cl.unit, err))
		case <-cl.halted:
		case <-l.quit:
		}
	}()
}

// handOver stops fetching cl's unit, keeping its pin, waits for what it
// delivered to settle, bounded by Handover (or cut short by stop), and
// releases it.
func (l *claimLoop) handOver(cl *claim) {
	began := time.Now()
	cl.stop()
	deadline := time.After(l.q.cfg.Handover)
	poll := time.NewTicker(settlePoll)
	defer poll.Stop()
wait:
	for cl.inflight.Load() > 0 {
		select {
		case <-poll.C:
		case <-deadline:
			claimEvents.Add(context.Background(), 1, eventAttr("handover_timeout"))
			slog.Warn("ingest: handing a shard on before its rows settled", "unit", cl.unit, "unsettled", cl.inflight.Load())
			break wait
		case <-l.quit:
			break wait
		}
	}
	l.release(cl)
	l.taken.CompareAndDelete(cl.unit, cl)
	l.mu.Lock()
	delete(l.releasing, cl.unit)
	l.mu.Unlock()
	handoverSeconds.Record(context.Background(), time.Since(began).Seconds())
	claimEvents.Add(context.Background(), 1, eventAttr("released"))
	slog.Info("ingest: handed a shard on", "unit", cl.unit, "took", time.Since(began).Round(time.Millisecond))
}

// release gives cl's unit up at the broker, best effort: a pin not released
// lapses on its own.
func (l *claimLoop) release(cl *claim) {
	r, ok := cl.cons.(mq.Releaser)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), releaseWait)
	defer cancel()
	if err := r.Release(ctx); err != nil {
		slog.Warn("ingest: could not release a shard; its pin lapses on its own", "unit", cl.unit, "error", err)
	}
}

// readUnowned has the lowest live member read every unit's backlog, and
// count the units with rows and no owner, every UnownedEvery; the others
// report nothing.
func (l *claimLoop) readUnowned() {
	if !l.rankZero.Load() || time.Since(l.lastUnowned) < l.q.cfg.UnownedEvery {
		return
	}
	// A context of its own, not what the tick's reads left.
	ctx, cancel := context.WithTimeout(l.ctx, tickTimeout)
	defer cancel()
	states, err := l.q.sq.UnitStates(ctx)
	if err != nil {
		l.warn("ingest: could not read the shards' backlogs", err)
		return
	}
	l.lastUnowned = time.Now()
	n := 0
	for _, s := range states {
		if s.Unowned() {
			n++
		}
	}
	l.unownedGauge.Store(int64(n))
	l.unitStates.Store(&states)
}

func (l *claimLoop) warn(msg string, err error) {
	if l.ctx.Err() == nil {
		slog.Warn(msg, "error", err)
	}
}

func (l *claimLoop) fail(err error) {
	if l.stopped.Load() || !l.reported.CompareAndSwap(false, true) {
		return
	}
	l.failed <- err
}

// halt ends the ticks and halts every unit held or being handed over, at
// once, returning when none will deliver again.
func (l *claimLoop) halt() {
	l.haltOnce.Do(func() {
		close(l.halting)
		<-l.done
		var halts sync.WaitGroup
		for _, cl := range l.owned {
			cl.leave()
			halts.Go(func() {
				defer observability.Crash("shard_claims", slog.String("unit", cl.unit))
				cl.stop()
			})
		}
		l.mu.Lock()
		for _, cl := range l.releasing {
			halts.Go(func() {
				defer observability.Crash("shard_claims", slog.String("unit", cl.unit))
				cl.stop()
			})
		}
		l.mu.Unlock()
		halts.Wait()
	})
}

// stop ends the claims: every unit is halted, then released, and the
// membership lease resigned, at once. The worker halts the claims and
// flushes what it held before calling it, so each unit's next owner receives
// only rows newer than the ones written here.
func (l *claimLoop) stop() {
	l.stopOnce.Do(func() {
		l.stopped.Store(true)
		l.cancel()
		l.halt()
		close(l.quit)
		l.handovers.Wait()
		// At once, so a broker that no longer answers costs one release's
		// wait, not one per unit.
		var releases sync.WaitGroup
		for _, cl := range l.owned {
			releases.Go(func() {
				defer observability.Crash("shard_claims", slog.String("unit", cl.unit))
				l.release(cl)
			})
			claimEvents.Add(context.Background(), 1, eventAttr("released"))
		}
		releases.Wait()
		clear(l.owned)
		l.taken.Clear()
		l.snapshotOwned()
		if l.member != nil {
			ctx, cancel := context.WithTimeout(context.Background(), releaseWait)
			if err := l.member.Resign(ctx); err != nil {
				slog.Warn("ingest: resign failed; the lease runs out on its own", "lease", l.member.Name(), "error", err)
			}
			cancel()
		}
		if l.gauges != nil {
			_ = l.gauges.Unregister()
		}
	})
}

var (
	claimEvents, _ = otel.Meter("wavehouse-ingest").Int64Counter(
		"wavehouse_ingest_shard_events_total",
		metric.WithDescription("Shard claim events in this process: taken, released (handed on or stopped), reset (a dead owner's unsettled rows redelivered at takeover), handover_timeout (released before its rows settled), lost (the membership lease ended under it), bind_failed (a shard could not be bound; tried again next tick)"),
	)
	handoverSeconds, _ = otel.Meter("wavehouse-ingest").Float64Histogram(
		"wavehouse_ingest_shard_handover_seconds",
		metric.WithDescription("Time from giving a shard up to releasing it: the drain of what it had delivered"),
		metric.WithUnit("s"),
		// One 50 ms poll up to twice the one-minute handover bound.
		metric.WithExplicitBucketBoundaries(.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120),
	)
)

// claimMeter is the meter the claim gauges register on (tests substitute
// their own rather than the global provider, which binds only once).
var claimMeter = func() metric.Meter { return otel.Meter("wavehouse-ingest") }

// claimEventNames are wavehouse_ingest_shard_events_total's events, all
// exported at 0 once a process claims shards (#905).
var claimEventNames = []string{"taken", "released", "reset", "handover_timeout", "lost", "bind_failed"}

func eventAttr(event string) metric.AddOption {
	return metric.WithAttributes(attribute.String("event", event))
}

// registerClaimGauges registers the gauges on the meter provider in place
// now: an observable made before the provider was set cannot be registered
// with one made after.
func registerClaimGauges(l *claimLoop) (metric.Registration, error) {
	meter := claimMeter()
	owned, err := meter.Int64ObservableGauge("wavehouse_ingest_shards_owned",
		metric.WithDescription("Shards this process holds and consumes"))
	if err != nil {
		return nil, err
	}
	members, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_members",
		metric.WithDescription("Ingest processes this process last counted sharing the shards"))
	if err != nil {
		return nil, err
	}
	unowned, err := meter.Int64ObservableGauge("wavehouse_ingest_shards_unowned",
		metric.WithDescription("Shards with rows waiting that no process holds, as the lowest-ranked member last counted them; the other members report nothing"))
	if err != nil {
		return nil, err
	}
	held, err := meter.Int64ObservableGauge("wavehouse_ingest_rows_held",
		metric.WithDescription("Rows this process holds delivered and not yet acked or nacked, across its shards"))
	if err != nil {
		return nil, err
	}
	ownedShard, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_owned",
		metric.WithDescription("1 for each shard this process holds and consumes"))
	if err != nil {
		return nil, err
	}
	pending, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_pending",
		metric.WithDescription("Rows stored on the shard and not yet delivered to any process, as the lowest-ranked member last read it; the other members report nothing"))
	if err != nil {
		return nil, err
	}
	ackPending, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_ack_pending",
		metric.WithDescription("Rows delivered from the shard and awaiting an ack or a nak, as the lowest-ranked member last read it; at wavehouse_ingest_shard_max_ack_pending the broker delivers nothing more from the shard"))
	if err != nil {
		return nil, err
	}
	maxAckPending, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_max_ack_pending",
		metric.WithDescription("The shard durable's max_ack_pending, as the lowest-ranked member last read it"))
	if err != nil {
		return nil, err
	}
	redelivered, err := meter.Int64ObservableGauge("wavehouse_ingest_shard_redelivered",
		metric.WithDescription("Rows delivered from the shard more than once that still await an ack or a nak, as the lowest-ranked member last read it"))
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		o.ObserveInt64(owned, l.ownedGauge.Load())
		o.ObserveInt64(members, l.membersGauge.Load())
		o.ObserveInt64(held, l.held.Load())
		if units := l.ownedUnits.Load(); units != nil {
			for _, u := range *units {
				o.ObserveInt64(ownedShard, 1, shardAttr(u))
			}
		}
		if !l.rankZero.Load() {
			return nil
		}
		o.ObserveInt64(unowned, l.unownedGauge.Load())
		if states := l.unitStates.Load(); states != nil {
			for _, s := range *states {
				o.ObserveInt64(pending, int64(s.Pending), shardAttr(s.Unit))
				o.ObserveInt64(ackPending, int64(s.AckPending), shardAttr(s.Unit))
				o.ObserveInt64(maxAckPending, int64(s.MaxAckPending), shardAttr(s.Unit))
				o.ObserveInt64(redelivered, int64(s.Redelivered), shardAttr(s.Unit))
			}
		}
		return nil
	}, owned, members, unowned, held, ownedShard, pending, ackPending, maxAckPending, redelivered)
}

// shardAttr labels a per-shard series: bounded by the unit count, never by
// tenants or tables.
func shardAttr(unit string) metric.ObserveOption {
	return metric.WithAttributes(attribute.String("shard", unit))
}
