package ingest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil/storedir"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// dedupeStage is a dedupe stage of one consumer: deliver hands it a record
// as the stage would, and reports the record's acks.
type dedupeStage struct {
	mu      sync.Mutex
	handler func(*mq.Message)
	acked   []string
	// handedBack is the records handed back with a delay, in order; naked
	// the ones handed back at once.
	handedBack, naked []string
	cfg               mq.ConsumerConfig
}

func (s *dedupeStage) CreateConsumer(_ context.Context, cfg mq.ConsumerConfig) (mq.Consumer, error) {
	s.cfg = cfg
	return s, nil
}

func (s *dedupeStage) Consume(handler func(*mq.Message), _ int) (func(), <-chan error, error) {
	s.mu.Lock()
	s.handler = handler
	s.mu.Unlock()
	return func() {}, make(chan error), nil
}

// deliver hands the worker a record on topic with dedupe id (none for "").
func (s *dedupeStage) deliver(topic mq.Topic, data, id string, retention time.Duration) {
	msg := s.message(topic, data, id, retention)
	s.mu.Lock()
	handler := s.handler
	s.mu.Unlock()
	handler(msg)
}

// message is a record as the stage would deliver it, its acks and naks
// recorded.
func (s *dedupeStage) message(topic mq.Topic, data, id string, retention time.Duration) *mq.Message {
	msg := mq.NewMessage(context.Background(), topic, []byte(data), time.Now(), nil, func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.acked = append(s.acked, data)
		return nil
	}, func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.naked = append(s.naked, data)
		return nil
	}, mq.WithNakDelay(func(time.Duration) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.handedBack = append(s.handedBack, data)
		return nil
	}))
	if id != "" {
		msg.Headers = mq.Headers{}
		for _, opt := range DedupeOpts(dedupe.Key{Table: topic.Table, ID: id}, retention) {
			opt(msg.Headers)
		}
	}
	return msg
}

func (s *dedupeStage) handedBackRecords() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.handedBack...)
}

func (s *dedupeStage) ackedRecords() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.acked...)
}

// ingestQueue records what the worker published, and can refuse publishes.
type ingestQueue struct {
	mu        sync.Mutex
	published []publishedRecord
	fail      func(n int) error // the nth publish's error, counted from 1
	refuse    func(mq.Topic) error
	calls     int
}

type publishedRecord struct {
	topic mq.Topic
	data  string
	key   string // the idempotency key, "" for none
}

func (q *ingestQueue) Publish(_ context.Context, topic mq.Topic, data []byte, opts ...mq.PublishOpt) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls++
	if q.fail != nil {
		if err := q.fail(q.calls); err != nil {
			return err
		}
	}
	if q.refuse != nil {
		if err := q.refuse(topic); err != nil {
			return err
		}
	}
	h := mq.Headers{}
	for _, opt := range opts {
		opt(h)
	}
	q.published = append(q.published, publishedRecord{topic: topic, data: string(data), key: h.IdempotencyKey()})
	return nil
}

func (q *ingestQueue) Close() error { return nil }

// attempts is how many publishes the queue was asked for, refused ones too.
func (q *ingestQueue) attempts() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.calls
}

func (q *ingestQueue) records() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]string, len(q.published))
	for i, p := range q.published {
		out[i] = p.data
	}
	return out
}

// flakyStore fails its first reserves and commits with the errors given.
type flakyStore struct {
	dedupe.Deduplicator
	mu                  sync.Mutex
	reserveErrs, commit []error
	reserves            int
}

func (f *flakyStore) Reserve(ctx context.Context, keys []dedupe.Key, lease time.Duration) ([]dedupe.Claim, error) {
	f.mu.Lock()
	f.reserves++
	var err error
	if len(f.reserveErrs) > 0 {
		err, f.reserveErrs = f.reserveErrs[0], f.reserveErrs[1:]
	}
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.Deduplicator.Reserve(ctx, keys, lease)
}

func (f *flakyStore) Commit(ctx context.Context, claims []dedupe.Claim, retention time.Duration) error {
	f.mu.Lock()
	var err error
	if len(f.commit) > 0 {
		err, f.commit = f.commit[0], f.commit[1:]
	}
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.Deduplicator.Commit(ctx, claims, retention)
}

type dedupeHarness struct {
	stage  *dedupeStage
	out    *ingestQueue
	stores map[tenant.ID]dedupe.Deduplicator
	stop   func(context.Context) error
}

// window takes one window of records through a worker over the harness's
// queues and stores, as a lane would: the test, not the timing of the
// deliveries, says which records share it.
func (h *dedupeHarness) window(t *testing.T, msgs ...*mq.Message) {
	t.Helper()
	w := &dedupeWorker{ctx: t.Context(), out: h.out, stores: func(id tenant.ID) dedupe.Deduplicator { return h.stores[id] }, cfg: DedupeWorkerConfig{Shards: 1, Lease: time.Minute}}
	require.True(t, w.handle(msgs))
}

// startDedupe runs a dedupe worker over real stores for acme and globex,
// with its backoff cut to nothing. wrap replaces a tenant's store.
func startDedupe(t *testing.T, shards int, wrap func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator) *dedupeHarness {
	t.Helper()
	embedded := dedupe.NewEmbedded(storedir.New(t))
	h := &dedupeHarness{stage: &dedupeStage{}, out: &ingestQueue{}, stores: map[tenant.ID]dedupe.Deduplicator{}}
	for _, id := range []tenant.ID{"acme", "globex"} {
		m := embedded.Tenant(id)
		require.NoError(t, m.Apply(true))
		t.Cleanup(func() { _ = m.Close() })
		var d dedupe.Deduplicator = m
		if wrap != nil {
			d = wrap(id, d)
		}
		h.stores[id] = d
	}
	prevSleep := dedupeSleep
	dedupeSleep = func(ctx context.Context, _ time.Duration) bool { return ctx.Err() == nil }
	t.Cleanup(func() { dedupeSleep = prevSleep })
	stop, _, err := StartDedupeWorker(t.Context(), h.stage, h.out, func(id tenant.ID) dedupe.Deduplicator { return h.stores[id] },
		DedupeWorkerConfig{Shards: shards, Lease: time.Minute})
	require.NoError(t, err)
	h.stop = stop
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = stop(ctx)
	})
	return h
}

func (h *dedupeHarness) wait(t *testing.T, acks int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(h.stage.ackedRecords()) == acks }, 10*time.Second, 2*time.Millisecond,
		"acked %v, published %v", h.stage.ackedRecords(), h.out.records())
}

var events = mq.Topic{Tenant: "acme", Table: "events"}

// A record whose id the store has not seen is published to the ingest queue
// under its idempotency key and acked; the same id again is acked and
// dropped, in the same window or a later one, and another tenant's record
// with that id is its own.
func TestDedupeWorker_PublishesNewIDsOnceAndDropsRepeats(t *testing.T) {
	h := startDedupe(t, 1, nil)
	h.stage.deliver(events, "a1", "1", 0)
	h.stage.deliver(events, "a2", "2", 0)
	h.stage.deliver(events, "a1-again", "1", 0)
	h.wait(t, 3)
	h.stage.deliver(events, "a2-later", "2", 0)
	h.stage.deliver(mq.Topic{Tenant: "globex", Table: "events"}, "g1", "1", 0)
	h.wait(t, 5)

	assert.Equal(t, []string{"a1", "a2", "g1"}, h.out.records(), "each id once, in the order delivered")
	assert.ElementsMatch(t, []string{"a1", "a2", "a1-again", "a2-later", "g1"}, h.stage.ackedRecords(), "a duplicate is acked too")
	h.out.mu.Lock()
	defer h.out.mu.Unlock()
	assert.Equal(t, dedupe.IdempotencyKey("acme", dedupe.Key{Table: "events", ID: "1"}), h.out.published[0].key)
	assert.Equal(t, events, h.out.published[0].topic)
	assert.NotEqual(t, h.out.published[0].key, h.out.published[2].key, "another tenant's id is another key")
	assert.Equal(t, DedupeConsumerName, h.stage.cfg.Durable)
}

// A record with no dedupe id on the stage is published as it is, with no
// check and no idempotency key.
func TestDedupeWorker_ARecordWithNoIDIsPublishedUnchecked(t *testing.T) {
	h := startDedupe(t, 1, nil)
	h.stage.deliver(events, "plain", "", 0)
	h.stage.deliver(events, "plain", "", 0)
	h.wait(t, 2)
	assert.Equal(t, []string{"plain", "plain"}, h.out.records())
	h.out.mu.Lock()
	defer h.out.mu.Unlock()
	assert.Empty(t, h.out.published[0].key)
}

// A store that cannot answer holds the shard: the window is tried again in
// place until it goes through, and nothing behind it overtakes it.
func TestDedupeWorker_HoldsItsShardWhileTheStoreCannotAnswer(t *testing.T) {
	var store *flakyStore
	h := startDedupe(t, 1, func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator {
		if id != "acme" {
			return d
		}
		store = &flakyStore{Deduplicator: d, reserveErrs: []error{dedupe.ErrUnavailable, dedupe.ErrUnavailable, errors.New("boom")}}
		return store
	})
	for i := range 5 {
		h.stage.deliver(events, "r"+strconv.Itoa(i), strconv.Itoa(i), 0)
	}
	h.wait(t, 5)
	assert.Equal(t, []string{"r0", "r1", "r2", "r3", "r4"}, h.out.records(), "in order, each once")
	store.mu.Lock()
	defer store.mu.Unlock()
	assert.GreaterOrEqual(t, store.reserves, 4, "three failed tries and the one that went through")
}

// An id another claim holds is waited out in place: the record is published
// once that claim is released, and dropped if it is committed instead.
func TestDedupeWorker_WaitsOutAnIDInFlight(t *testing.T) {
	h := startDedupe(t, 1, nil)
	held, err := h.stores["acme"].Reserve(t.Context(), []dedupe.Key{{Table: "events", ID: "1"}, {Table: "events", ID: "2"}}, time.Minute)
	require.NoError(t, err)

	h.stage.deliver(events, "one", "1", 0)
	h.stage.deliver(events, "two", "2", 0)
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, h.out.records(), "held while the ids are in flight")
	assert.Empty(t, h.stage.ackedRecords())

	require.NoError(t, h.stores["acme"].Release(t.Context(), held[:1]))
	require.NoError(t, h.stores["acme"].Commit(t.Context(), held[1:], 0))
	h.wait(t, 2)
	assert.Equal(t, []string{"one"}, h.out.records(), "the released id is this record's; the committed one makes its record a duplicate")
}

// An ingest queue that is full for one table holds the shard, as a store
// that cannot answer does: the refused record is tried again in place, and
// nothing behind it, another table's records included, is published ahead
// of it. Once the queue has room the window goes through in the order it
// was delivered, each record once.
func TestDedupeWorker_AFullIngestQueueHoldsItsShard(t *testing.T) {
	orders := mq.Topic{Tenant: "acme", Table: "orders"}
	var full atomic.Bool
	full.Store(true)
	h := startDedupe(t, 1, nil)
	h.out.refuse = func(topic mq.Topic) error {
		if topic.Table == "events" && full.Load() {
			return mq.ErrQueueFull
		}
		return nil
	}
	h.stage.deliver(events, "e1", "1", 0)
	h.stage.deliver(orders, "o1", "1", 0)
	h.stage.deliver(events, "e2", "2", 0)
	require.Eventually(t, func() bool { return h.out.attempts() >= 3 }, 10*time.Second, 2*time.Millisecond, "the refused record is tried again")
	assert.Empty(t, h.out.records(), "nothing passes the record the queue refused")
	assert.Empty(t, h.stage.ackedRecords())
	assert.Empty(t, h.stage.handedBackRecords(), "and nothing is handed back to come round out of order")

	full.Store(false)
	h.wait(t, 3)
	assert.Equal(t, []string{"e1", "o1", "e2"}, h.out.records(), "in the order delivered, each once")
}

// An event the ingest queue refuses for its size is sent again as it is, and never
// without its source: nobody judged that row.
func TestDedupeWorker_SendsOnlyTheEventItWasGiven(t *testing.T) {
	const event = `{"table_name":"events","scope":"","received_timestamp":"t","format":"JSONCompactEachRow","columns":["id","v"],"row":[1,20],"source":{"v":20.0}}`
	h := startDedupe(t, 1, nil)
	h.out.fail = func(n int) error {
		if n <= 2 {
			return fmt.Errorf("wrapped: %w", mq.ErrTooLarge)
		}
		return nil
	}
	h.stage.deliver(events, event, "1", 0)
	h.wait(t, 1)
	assert.Equal(t, []string{event}, h.out.records())
	assert.Equal(t, 3, h.out.attempts())
}

// A publish the ingest queue could not take for another reason holds the
// window and is tried again from where it stopped: the records before it are
// not published twice.
func TestDedupeWorker_PicksAPublishUpWhereItFailed(t *testing.T) {
	h := startDedupe(t, 1, nil)
	h.out.fail = func(n int) error {
		if n == 2 || n == 3 {
			return mq.ErrUnavailable
		}
		return nil
	}
	h.window(t, h.stage.message(events, "a", "1", 0), h.stage.message(events, "b", "2", 0), h.stage.message(events, "c", "3", 0))
	assert.Equal(t, []string{"a", "b", "c"}, h.out.records())
	assert.Equal(t, 5, h.out.attempts(), "a once, b until it went through, c once")
	assert.Equal(t, []string{"a", "b", "c"}, h.stage.ackedRecords())
}

// A dedupe id reaches the store as the client sent it: ids that differ only
// by the whitespace around them are two ids, though a broker trims a header's
// value, and one that is all whitespace is an id.
func TestDedupeWorker_AnIDCrossesTheStageUnchanged(t *testing.T) {
	for _, id := range []string{"x", " x ", " ", "x\t", "é/😀", "eA"} {
		h := mq.Headers{}
		for _, opt := range DedupeOpts(dedupe.Key{Table: "events", ID: id}, 0) {
			opt(h)
		}
		wire := h.Get(DedupeIDHeader)
		assert.Equal(t, strings.TrimSpace(wire), wire, "id %q: nothing for a broker to trim", id)
		assert.NotEmpty(t, wire)
		got, ok := DedupeKey("events", h)
		require.True(t, ok)
		assert.Equal(t, dedupe.Key{Table: "events", ID: id}, got, "id %q", id)
	}
	_, ok := DedupeKey("events", mq.Headers{})
	assert.False(t, ok, "no header is no id")

	// An id too long to store verbatim rides as the hash the store keeps:
	// the header is small however long the id, and the key read back is the
	// key the id makes, so the two are one id to the store and the queue.
	long := dedupe.Key{Table: "events", ID: strings.Repeat("x", 600_000)}
	hdr := mq.Headers{}
	for _, opt := range DedupeOpts(long, 0) {
		opt(hdr)
	}
	assert.Less(t, len(hdr.Get(DedupeIDHeader)), 100)
	back, ok := DedupeKey("events", hdr)
	require.True(t, ok)
	assert.True(t, back.Hashed())
	assert.Equal(t, dedupe.IdempotencyKey("acme", long), dedupe.IdempotencyKey("acme", back))
	assert.Equal(t, dedupe.AppendKey(nil, dedupe.KeyPrefix("acme"), long), dedupe.AppendKey(nil, dedupe.KeyPrefix("acme"), back))

	h := startDedupe(t, 1, nil)
	h.window(t, h.stage.message(events, "plain", "x", 0), h.stage.message(events, "padded", " x ", 0), h.stage.message(events, "blank", " ", 0),
		h.stage.message(events, "plain-again", "x", 0), h.stage.message(events, "padded-again", " x ", 0))
	assert.Equal(t, []string{"plain", "padded", "blank"}, h.out.records(), "three ids, each once")
}

// A window's retry marks as asked-before only the tenants an earlier try
// reached: a try stops at the first tenant whose store fails, and the
// tenants behind it are asked for the first time on a later one, which is
// when the store counts what it counts once per record.
func TestDedupeWorker_ARetryMarksOnlyTheTenantsAlreadyAsked(t *testing.T) {
	var mu sync.Mutex
	marks := map[tenant.ID][]bool{}
	h := startDedupe(t, 1, func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator {
		var errs []error
		if id == "acme" {
			errs = []error{dedupe.ErrUnavailable}
		}
		return &markingStore{flakyStore: flakyStore{Deduplicator: d, reserveErrs: errs}, mark: func(retried bool) {
			mu.Lock()
			defer mu.Unlock()
			marks[id] = append(marks[id], retried)
		}}
	})
	h.window(t, h.stage.message(events, "a", "1", 0), h.stage.message(mq.Topic{Tenant: "globex", Table: "events"}, "g", "1", 0))
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []bool{false, true}, marks["acme"], "asked, failed, asked again")
	assert.Equal(t, []bool{false}, marks["globex"], "first asked on the second try, and not as a retry")
}

// markingStore reports whether each Reserve came marked as a retry.
type markingStore struct {
	flakyStore
	mark func(retried bool)
}

func (m *markingStore) Reserve(ctx context.Context, keys []dedupe.Key, lease time.Duration) ([]dedupe.Claim, error) {
	m.mark(dedupe.IsRetried(ctx))
	return m.flakyStore.Reserve(ctx, keys, lease)
}

// A commit that fails is tried again before the window is acked, and its
// records are not published again: once it is through, the ids are
// duplicates.
func TestDedupeWorker_RetriesACommit(t *testing.T) {
	h := startDedupe(t, 1, func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator {
		if id != "acme" {
			return d
		}
		return &flakyStore{Deduplicator: d, commit: []error{dedupe.ErrUnavailable, dedupe.ErrUnavailable}}
	})
	h.stage.deliver(events, "a", "1", 0)
	h.wait(t, 1)
	h.stage.deliver(events, "a-again", "1", 0)
	h.wait(t, 2)
	assert.Equal(t, []string{"a"}, h.out.records())
}

// A tenant whose dedupe went off after its records were accepted has them
// published without a check, as its records are from then on.
func TestDedupeWorker_DedupeSwitchedOffPublishesUnchecked(t *testing.T) {
	h := startDedupe(t, 1, nil)
	require.NoError(t, h.stores["acme"].(*dedupe.Managed).Apply(false))
	h.stage.deliver(events, "a", "1", 0)
	h.stage.deliver(events, "a", "1", 0)
	h.wait(t, 2)
	assert.Equal(t, []string{"a", "a"}, h.out.records())
}

// Each dedupe shard has a lane of its own: a shard whose store cannot answer
// holds its own records and not another shard's.
func TestDedupeWorker_AShardHeldUpHoldsNoOther(t *testing.T) {
	const shards = 8
	stuck := mq.Topic{Tenant: "acme", Table: "events"}
	other := mq.Topic{Tenant: "globex", Table: "t0"}
	for i := 1; dedupe.ShardOf(other.Tenant, other.Table, shards) == dedupe.ShardOf(stuck.Tenant, stuck.Table, shards); i++ {
		other.Table = "t" + strconv.Itoa(i)
	}
	release := make(chan struct{})
	h := startDedupe(t, shards, func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator {
		if id != "acme" {
			return d
		}
		return blockingStore{Deduplicator: d, until: release}
	})
	h.stage.deliver(stuck, "stuck", "1", 0)
	h.stage.deliver(other, "free", "1", 0)
	require.Eventually(t, func() bool { return len(h.out.records()) == 1 }, 10*time.Second, 2*time.Millisecond)
	assert.Equal(t, []string{"free"}, h.out.records())
	close(release)
	h.wait(t, 2)
	assert.ElementsMatch(t, []string{"free", "stuck"}, h.out.records())
}

// blockingStore answers ErrUnavailable until its channel is closed.
type blockingStore struct {
	dedupe.Deduplicator
	until chan struct{}
}

func (b blockingStore) Reserve(ctx context.Context, keys []dedupe.Key, lease time.Duration) ([]dedupe.Claim, error) {
	select {
	case <-b.until:
		return b.Deduplicator.Reserve(ctx, keys, lease)
	default:
		return nil, dedupe.ErrUnavailable
	}
}

// The retention a record was accepted under is what its id is committed
// for: an id committed for a short one can be claimed again once it is out.
func TestDedupeWorker_CommitsForTheRecordsRetention(t *testing.T) {
	h := startDedupe(t, 1, nil)
	h.stage.deliver(events, "short", "1", time.Second)
	h.stage.deliver(events, "forever", "2", 0)
	h.wait(t, 2)
	time.Sleep(2100 * time.Millisecond)
	h.stage.deliver(events, "short-again", "1", time.Second)
	h.stage.deliver(events, "forever-again", "2", 0)
	h.wait(t, 4)
	assert.Equal(t, []string{"short", "forever", "short-again"}, h.out.records())
}

func TestStartDedupeWorker_RequiresItsParts(t *testing.T) {
	_, _, err := StartDedupeWorker(t.Context(), nil, &ingestQueue{}, func(tenant.ID) dedupe.Deduplicator { return nil }, DedupeWorkerConfig{})
	require.Error(t, err)
}

// A worker stopped while it holds a window hands the window back, and what
// is queued behind it, and what still arrives, at once and unacked: the next
// owner is delivered them ahead of anything newer. The claims of the records
// not published are released, so that owner need not wait a lease out.
func TestDedupeWorker_StopHandsBackWhatItHolds(t *testing.T) {
	release := make(chan struct{})
	h := startDedupe(t, 1, func(id tenant.ID, d dedupe.Deduplicator) dedupe.Deduplicator {
		if id != "acme" {
			return d
		}
		return blockingStore{Deduplicator: d, until: release}
	})
	h.stage.deliver(events, "a", "1", 0)
	require.Eventually(t, func() bool {
		h.stage.mu.Lock()
		defer h.stage.mu.Unlock()
		return h.stage.handler != nil
	}, time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond) // the lane has taken "a" and is retrying it
	h.stage.deliver(events, "b", "2", 0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, h.stop(ctx))
	h.stage.deliver(events, "c", "3", 0) // delivered after the stop began

	h.stage.mu.Lock()
	naked := append([]string(nil), h.stage.naked...)
	h.stage.mu.Unlock()
	assert.ElementsMatch(t, []string{"a", "b", "c"}, naked)
	assert.Empty(t, h.stage.ackedRecords())
	assert.Empty(t, h.out.records())
}

// A worker stopped while its window holds claims it could not publish under
// (the ingest queue cannot be reached) releases them: the ids can be claimed
// at once by the next owner, which does not have to wait their lease out.
func TestDedupeWorker_StopReleasesTheClaimsItHeld(t *testing.T) {
	h := startDedupe(t, 1, nil)
	h.out.fail = func(int) error { return mq.ErrUnavailable }
	h.stage.deliver(events, "a", "1", 0)
	h.stage.deliver(events, "b", "2", 0)
	keys := []dedupe.Key{{Table: "events", ID: "1"}, {Table: "events", ID: "2"}}
	require.Eventually(t, func() bool {
		h.out.mu.Lock()
		defer h.out.mu.Unlock()
		return h.out.calls > 0
	}, 10*time.Second, 2*time.Millisecond, "the window never reached its publish")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, h.stop(ctx))
	claims, err := h.stores["acme"].Reserve(t.Context(), keys, time.Minute)
	require.NoError(t, err)
	for _, c := range claims {
		assert.Equal(t, dedupe.Claimed, c.Status, "id %s was left in flight", c.Key.ID)
	}
	assert.Empty(t, h.stage.ackedRecords())
}
