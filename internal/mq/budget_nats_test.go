//go:build integration

package mq

import (
	"bytes"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// samePartition is a table of tenant id whose rows are stored on partition p
// of the shipped topology.
func samePartition(t *testing.T, id tenant.ID, p int) Topic {
	t.Helper()
	for i := range 1000 {
		if topic := (Topic{Tenant: id, Table: "t" + strconv.Itoa(i)}); mustPartition(topic) == p {
			return topic
		}
	}
	t.Fatalf("no table of %s on partition %d", id, p)
	return Topic{}
}

// A tenant whose waiting rows pass its byte budget is refused, and no other
// tenant is, although they share the partition and the partition has room:
// the budget is in bytes, so a few wide rows reach it where the per-topic
// message cap never would. Once its rows are written, it publishes again.
func TestExternalNATS_ATenantOverItsByteBudgetIsRefusedAlone(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 50 * time.Millisecond })
	wide := Topic{Tenant: "acme", Table: "wide"}
	p := mustPartition(wide)
	narrow := samePartition(t, "globex", p)
	require.NoError(t, e.SetMaxBytes(t.Context(), "acme", 256<<10))
	require.NoError(t, e.SetMaxBytes(t.Context(), "globex", 256<<10))

	// 64 KiB rows: five pass acme's 256 KiB. globex's many small rows stay
	// far under the same budget.
	row := bytes.Repeat([]byte("x"), 64<<10)
	for range 200 {
		require.NoError(t, e.Publish(t.Context(), narrow, []byte(`{"id":1}`)))
	}
	refused := false
	for range 40 {
		err := e.Publish(t.Context(), wide, row)
		if err != nil {
			require.ErrorIs(t, err, ErrQueueFull)
			require.ErrorContains(t, err, "mq.max_bytes_gb")
			refused = true
			break
		}
		time.Sleep(60 * time.Millisecond) // a reading between publishes
	}
	require.True(t, refused, "acme is refused once its waiting rows are over its budget")
	held := f.streamMsgs(t, shippedPartition(p)) - 200
	assert.Less(t, held, uint64(12), "soon after it passed its budget, not at the partition's limit")

	// Refused publishes change nothing of what waits, so nothing of what
	// each tenant is charged: a burst of tiny rows from the refused tenant
	// neither lets it back in nor moves its bytes onto its neighbour.
	for range 64 {
		require.ErrorIs(t, e.Publish(t.Context(), wide, []byte("x")), ErrQueueFull)
	}
	time.Sleep(150 * time.Millisecond) // readings after the burst
	require.ErrorIs(t, e.Publish(t.Context(), wide, []byte("x")), ErrQueueFull)

	// Its neighbour in the partition, and its own other tables' partitions,
	// are another matter: the neighbour is not refused.
	require.NoError(t, e.Publish(t.Context(), narrow, []byte(`{"id":2}`)))
	// The whole tenant is over its budget, whatever the table.
	require.ErrorIs(t, e.Publish(t.Context(), Topic{Tenant: "acme", Table: "other"}, []byte("x")), ErrQueueFull)

	// Written and acked, its rows no longer wait.
	cons, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable})
	require.NoError(t, err)
	stop, _, err := cons.Consume(func(m *Message) { _ = m.Ack() }, 64)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.Eventually(t, func() bool { return e.Publish(t.Context(), wide, []byte("x")) == nil },
		10*time.Second, 50*time.Millisecond, "under its budget again, acme publishes")
}

// A tenant whose budget is larger than its partition is fenced all the same:
// once the partition is nearly full, the tenant holding more than its share
// of it is refused there (alone in it, it holds everything in it), and its
// neighbour keeps publishing into what is left.
func TestExternalNATS_ANearlyFullPartitionRefusesItsLargestTenant(t *testing.T) {
	t.Parallel()
	f := newNATSFixture(t)
	tp := shippedTopology(t)
	wide := Topic{Tenant: "acme", Table: "wide"}
	p := mustPartition(wide)
	tp.stream(t, shippedPartition(p)).MaxBytes = 1 << 20
	f.apply(t, tp)
	e := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 50 * time.Millisecond })
	narrow := samePartition(t, "globex", p)
	// The seed's budget: fifty thousand times the partition.
	require.NoError(t, e.SetMaxBytes(t.Context(), "acme", 50<<30))
	require.NoError(t, e.SetMaxBytes(t.Context(), "globex", 50<<30))

	// The neighbour's rows are written as they come, so it has none waiting:
	// acme is alone in the partition, as the tenant that fills one usually is.
	cons, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable})
	require.NoError(t, err)
	stop, _, err := cons.Consume(func(m *Message) {
		if m.Topic().Tenant == "globex" {
			_ = m.Ack()
		}
	}, 64)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.NoError(t, e.Publish(t.Context(), narrow, []byte(`{"id":1}`)))
	row := bytes.Repeat([]byte("x"), 32<<10)
	refused := false
	for range 60 {
		err := e.Publish(t.Context(), wide, row)
		if err != nil {
			require.ErrorIs(t, err, ErrQueueFull)
			require.ErrorContains(t, err, "its share", "refused by WaveHouse, with room left, not by a full partition")
			refused = true
			break
		}
		time.Sleep(60 * time.Millisecond) // a reading between publishes
	}
	require.True(t, refused, "acme is refused before it fills the partition")
	for range 20 {
		require.NoError(t, e.Publish(t.Context(), narrow, []byte(`{"id":2}`)), "its neighbour is not")
	}
	// Its tables in the other partitions are not refused either.
	other := samePartition(t, "acme", (p+1)%4)
	require.NoError(t, e.Publish(t.Context(), other, []byte("x")))
}

// A process that has published nothing for a tenant with a wide backlog, as
// one just started has not, learns the size of that tenant's rows from the
// server: it refuses that tenant, and not the neighbour whose small rows are
// all it has published.
func TestExternalNATS_AFreshProcessChargesAWideBacklogToItsTenant(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	old := f.broker(t, nil)
	wide := Topic{Tenant: "acme", Table: "wide"}
	p := mustPartition(wide)
	narrow := samePartition(t, "globex", p)
	row := bytes.Repeat([]byte("x"), 64<<10)
	for range 10 {
		require.NoError(t, old.Publish(t.Context(), wide, row))
	}

	fresh := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 50 * time.Millisecond })
	require.NoError(t, fresh.SetMaxBytes(t.Context(), "acme", 256<<10))
	require.NoError(t, fresh.SetMaxBytes(t.Context(), "globex", 256<<10))
	// Its first publish is a small row of the wide tenant's, stored before
	// it has read anything: that row does not stand for the backlog.
	require.NoError(t, fresh.Publish(t.Context(), wide, []byte("x")))
	for range 1000 {
		require.NoError(t, fresh.Publish(t.Context(), narrow, []byte(`{"id":1}`)), "the tenant with small rows is never the one refused")
	}
	require.Eventually(t, func() bool {
		r := fresh.usage.reading.Load()
		return r != nil && r.waiting["acme"] > 600<<10
	}, 5*time.Second, 20*time.Millisecond, "the wide rows are charged to their tenant")
	r := fresh.usage.reading.Load()
	assert.Less(t, r.waiting["globex"], int64(256<<10), "and not to its neighbour: %d", r.waiting["globex"])
	require.NoError(t, fresh.Publish(t.Context(), narrow, []byte(`{"id":2}`)))
	require.ErrorIs(t, fresh.Publish(t.Context(), wide, []byte("x")), ErrQueueFull)
}

// A publish the partition drops as a duplicate stores no row, and adds no size
// sample: a client that repeats an idempotency key with small bodies does not
// shrink what its tenant's waiting rows are taken to weigh.
func TestExternalNATS_ADuplicatePublishAddsNoSizeSample(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	topic := Topic{Tenant: "acme", Table: "dup"}
	subj, _, err := natsIngestSubject("wh", 4, 8, topic)
	require.NoError(t, err)
	wide := bytes.Repeat([]byte("x"), 64<<10)
	require.NoError(t, e.Publish(t.Context(), topic, wide, WithIdempotencyKey("order-1")))
	mean := e.usage.meanSize(subj)
	require.Greater(t, mean, int64(64<<10))
	for range 64 {
		require.NoError(t, e.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey("order-1")), "a duplicate is still a success")
	}
	assert.Equal(t, uint64(1), f.streamMsgs(t, shippedPartition(mustPartition(topic))), "one row is stored")
	assert.Equal(t, mean, e.usage.meanSize(subj), "and one size counted")
	// A new row counts as before: a small one halves the mean, near enough.
	require.NoError(t, e.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey("order-2")))
	assert.Equal(t, uint64(2), f.streamMsgs(t, shippedPartition(mustPartition(topic))))
	assert.InDelta(t, float64(mean)/2, float64(e.usage.meanSize(subj)), 200)
}

// The same when the answer to a publish is lost and its retry is answered as
// a duplicate. A row counted already adds no sample, however its key is
// repeated; a row this publish's own lost attempt stored is counted once,
// under a caller's idempotency key or without one.
func TestExternalNATS_ARetriedDuplicateIsCountedOnce(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, func(c *NATSConfig) { c.budgetEvery = time.Hour })
	// As read once, empty, before anything was stored: repeats are told from
	// new rows from a stream's first reading on, and no reading runs during
	// the test to fit the rows itself.
	e.usage.seen.Store(shippedPartition(mustPartition(Topic{Tenant: "acme", Table: "retried"})), uint64(0))
	topic := Topic{Tenant: "acme", Table: "retried"}
	subj, _, err := natsIngestSubject("wh", 4, 8, topic)
	require.NoError(t, err)
	stream := shippedPartition(mustPartition(topic))
	wide := bytes.Repeat([]byte("x"), 64<<10)
	require.NoError(t, e.Publish(t.Context(), topic, wide, WithIdempotencyKey("order-1")))
	mean := e.usage.meanSize(subj)

	flaky := &flakyPublish{JetStream: e.js}
	e.js = flaky
	// An older key, small bodies, every first answer lost: each retry is
	// answered as a duplicate of the wide row, which is counted already.
	for range 3 {
		flaky.lose.Store(1)
		require.NoError(t, e.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey("order-1")))
	}
	assert.Equal(t, uint64(1), f.streamMsgs(t, stream))
	assert.Equal(t, mean, e.usage.meanSize(subj), "a retried duplicate of a counted row is no new sample")

	// A new key whose first answer is lost: the row is stored by that
	// attempt, the retry is answered as its duplicate, and it is counted,
	// once. Wide rows that went uncounted would leave the topic looking
	// small, and its bytes charged to its neighbours.
	flaky.lose.Store(1)
	require.NoError(t, e.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey("order-2")))
	assert.Equal(t, uint64(2), f.streamMsgs(t, stream))
	half := e.usage.meanSize(subj)
	assert.InDelta(t, float64(mean)/2, float64(half), 200, "the new row's sample")
	require.NoError(t, e.Publish(t.Context(), topic, wide, WithIdempotencyKey("order-2")))
	assert.Equal(t, half, e.usage.meanSize(subj), "and no more for repeating its key")

	// No key at all: the same.
	flaky.lose.Store(1)
	require.NoError(t, e.Publish(t.Context(), topic, []byte("x")))
	assert.Equal(t, uint64(3), f.streamMsgs(t, stream))
	assert.InDelta(t, float64(mean)/3, float64(e.usage.meanSize(subj)), 200)
}

// A process that fitted a backlog it did not store takes those rows as
// counted: repeats of their keys, sent with small bodies, are answered as
// duplicates and add no sample, so the wide backlog stays charged as wide.
// The backlog is stored after the process's first reading of the partition,
// so that reading's floor is not what keeps them out. This is the property
// end to end; the mark a fit raises is pinned by
// TestTenantBudgets_CountsEachRowOnce, since here the fitted sequence and the
// stored row's size would each keep the mean where it is without it.
func TestExternalNATS_RepeatsOfAFittedBacklogAddNoSample(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	old := f.broker(t, nil)
	topic := Topic{Tenant: "acme", Table: "fitted"}
	subj, _, err := natsIngestSubject("wh", 4, 8, topic)
	require.NoError(t, err)
	stream := shippedPartition(mustPartition(topic))

	fresh := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 50 * time.Millisecond })
	// A publish to another topic starts its readings: the first finds the
	// partition empty.
	require.NoError(t, fresh.Publish(t.Context(), Topic{Tenant: "globex", Table: "other"}, []byte("x")))
	require.Eventually(t, func() bool { _, ok := fresh.usage.seen.Load(stream); return ok }, 5*time.Second, 10*time.Millisecond)
	base, _ := fresh.usage.seen.Load(stream)

	wide := bytes.Repeat([]byte("x"), 64<<10)
	keys := []string{"order-1", "order-2", "order-3", "order-4"}
	for _, k := range keys {
		require.NoError(t, old.Publish(t.Context(), topic, wide, WithIdempotencyKey(k)))
	}
	require.Eventually(t, func() bool { return fresh.usage.meanSize(subj) > 64<<10 }, 5*time.Second, 20*time.Millisecond, "the backlog is fitted")
	mean := fresh.usage.meanSize(subj)
	last, err := f.admin.Stream(t.Context(), stream)
	require.NoError(t, err)
	require.Greater(t, last.CachedInfo().State.LastSeq, base.(uint64), "the rows are past what the first reading saw")

	// The older keys again, oldest first, with small bodies.
	for _, k := range keys {
		require.NoError(t, fresh.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey(k)))
	}
	assert.Equal(t, uint64(4), f.streamMsgs(t, stream), "nothing new is stored")
	assert.Equal(t, mean, fresh.usage.meanSize(subj), "and nothing new is counted")
}

// A repeat that is counted, a row another process stored that this one had
// no sample of, is counted at the size of the row the stream holds, whatever
// body the repeat itself carried.
func TestExternalNATS_ACountedRepeatIsSizedByTheStoredRow(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	old := f.broker(t, nil)
	topic := Topic{Tenant: "acme", Table: "resized"}
	subj, _, err := natsIngestSubject("wh", 4, 8, topic)
	require.NoError(t, err)
	// No readings during the test, as after one that found the stream empty.
	fresh := f.broker(t, func(c *NATSConfig) { c.budgetEvery = time.Hour })
	fresh.usage.seen.Store(shippedPartition(mustPartition(topic)), uint64(0))

	wide := bytes.Repeat([]byte("x"), 64<<10)
	require.NoError(t, old.Publish(t.Context(), topic, wide, WithIdempotencyKey("order-1")))
	require.NoError(t, fresh.Publish(t.Context(), topic, []byte("x"), WithIdempotencyKey("order-1")))
	assert.Equal(t, messageSize(subj, len(wide)), fresh.usage.meanSize(subj), "the stored row's size, not the repeat's one byte")
}

// A process that publishes nothing reads nothing, and a tenant with no budget
// recorded is never refused by one.
func TestExternalNATS_NoBudgetNoRefusal(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 20 * time.Millisecond })
	time.Sleep(100 * time.Millisecond)
	assert.Nil(t, e.usage.reading.Load(), "nothing is read before the first publish")

	topic := Topic{Tenant: "acme", Table: "free"}
	row := bytes.Repeat([]byte("x"), 32<<10)
	for range 8 {
		require.NoError(t, e.Publish(t.Context(), topic, row))
	}
	require.Eventually(t, func() bool {
		r := e.usage.reading.Load()
		return r != nil && r.waiting["acme"] >= 8*32<<10
	}, 5*time.Second, 20*time.Millisecond, "what waits is read once the process publishes")
	require.NoError(t, e.Publish(t.Context(), topic, row), "no budget, no refusal")
}
