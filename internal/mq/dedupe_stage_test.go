package mq

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/testutil/storedir"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// The embedded dedupe stage is a stream of the tenant's own, apart from its
// ingest queue: a record published to it reaches the stage's consumer with
// its headers, and neither the ingest worker's consumer nor the live feed;
// a row published to the ingest queue reaches those two and not the stage's
// consumer.
func TestEmbeddedNATS_DedupeStage(t *testing.T) {
	t.Parallel()
	e := newTestEmbedded(t, "acme")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	topic := Topic{Tenant: "acme", Table: "events", Scope: "s1"}

	live := make(chan string, 4)
	require.NoError(t, e.Subscribe(ctx, func(msg *Message) { live <- string(msg.Data) }, func() {}))

	ingested, staged := make(chan *Message, 4), make(chan *Message, 4)
	consume := func(cm ConsumerManager, durable string, out chan *Message) {
		c, err := cm.CreateConsumer(ctx, ConsumerConfig{Durable: durable, AckWait: time.Minute, MaxAckPending: 100})
		require.NoError(t, err)
		stop, _, err := c.Consume(func(msg *Message) {
			assert.NoError(t, msg.Ack())
			out <- msg
		}, 16)
		require.NoError(t, err)
		t.Cleanup(stop)
	}
	consume(e, "worker", ingested)
	consume(e.Dedupe(), "dedupe", staged)

	require.NoError(t, e.Dedupe().Publish(ctx, topic, []byte("staged"), WithHeader("Wh-Dedupe-Id", "42")))
	require.NoError(t, e.Publish(ctx, topic, []byte("queued")))

	got := <-staged
	assert.Equal(t, "staged", string(got.Data))
	assert.Equal(t, topic, got.Topic(), "the topic it was published on, the stage's subject prefix stripped")
	assert.Equal(t, "42", got.Headers.Get("Wh-Dedupe-Id"))
	assert.Equal(t, "queued", string((<-ingested).Data))
	assert.Equal(t, "queued", <-live)

	select {
	case msg := <-staged:
		t.Fatalf("the stage's consumer was handed an ingest row: %s", msg.Data)
	case msg := <-ingested:
		t.Fatalf("the ingest worker's consumer was handed a staged record: %s", msg.Data)
	case data := <-live:
		t.Fatalf("the live feed carried a staged record: %s", data)
	case <-time.After(200 * time.Millisecond):
	}

	_, err := e.Dedupe().CreateConsumer(ctx, ConsumerConfig{Durable: "units", Units: []string{"x"}})
	require.ErrorIs(t, err, ErrUnitsUnsupported)
	assert.ErrorContains(t, e.Dedupe().Publish(ctx, Topic{Table: "events"}, []byte("x")), "tenant")
}

// The stage has a tenth of the tenant's budget, on top of it, as a work queue
// that refuses when full and republishes nothing. Full, it refuses its own
// records and leaves the ingest queue the room the dedupe worker needs to
// move them on: the two never share a cap.
func TestEmbeddedNATS_DedupeStage_HasItsOwnBudget(t *testing.T) {
	t.Parallel()
	e := newTestEmbedded(t, "acme")
	stage := streamConfig(t, e, "STAGE_acme")
	assert.Equal(t, []string{"dedupe.acme.>"}, stage.Subjects)
	assert.Equal(t, jetstream.WorkQueuePolicy, stage.Retention)
	assert.Equal(t, jetstream.DiscardNew, stage.Discard)
	assert.Equal(t, int64(testBudget/10), stage.MaxBytes)
	assert.Nil(t, stage.RePublish)

	topic := Topic{Tenant: "acme", Table: "events"}
	big := make([]byte, 64<<10)
	var err error
	for range 2 * testBudget / 10 / len(big) {
		if err = e.Dedupe().Publish(t.Context(), topic, big); err != nil {
			break
		}
	}
	require.ErrorIs(t, err, ErrQueueFull, "the stage fills at its own cap")
	require.NoError(t, e.Publish(t.Context(), topic, big), "and the ingest queue still takes what the worker passes on")

	require.NoError(t, e.SetMaxBytes(t.Context(), "acme", 2*testBudget))
	assert.Equal(t, int64(2*testBudget/10), streamConfig(t, e, "STAGE_acme").MaxBytes, "resized with the tenant's budget")
}

// The stage is one of the tenant's queue: a tenant with none open is
// refused there as on the ingest queue.
func TestEmbeddedNATS_DedupeStage_NoQueue(t *testing.T) {
	t.Parallel()
	e := openEmbedded(t, t.TempDir())
	err := e.Dedupe().Publish(t.Context(), Topic{Tenant: "acme", Table: "events"}, []byte("x"))
	require.ErrorIs(t, err, ErrQueueFull)
}

func TestNATSDedupeSubject(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "clicks", Scope: "s"}
	subj, err := natsDedupeSubject("wh", 32, topic)
	require.NoError(t, err)
	assert.Equal(t, "wh.dedupe.19.acme.clicks.s", subj, "the shard is dedupe.ShardOf's")
	one, err := natsDedupeSubject("wh", 1, topic)
	require.NoError(t, err)
	assert.Equal(t, "wh.dedupe.0.acme.clicks.s", one)
	assert.Equal(t, "wh.dedupe.19.>", natsDedupeShardFilter("wh", 19))
	assert.Equal(t, "wh.dedupe.>", natsDedupeSubjects("wh"))

	key, ok := natsTopicKey("wh", subj)
	require.True(t, ok)
	assert.Equal(t, topic, parseTopicKey(key))
	for _, not := range []string{"wh.dedupe.x.acme.clicks", "wh.dedupe.19", "wh.dedupe.19."} {
		_, ok := natsTopicKey("wh", not)
		assert.False(t, ok, not)
	}
	_, err = natsDedupeSubject("wh", 4, Topic{Table: "clicks"})
	require.Error(t, err, "no tenant")
}

// A tenant on disk with an ingest stream and no stage stream, one no longer
// served whose queue an earlier build opened, does not keep the stage's
// consumer from starting: it joins the tenants that have a stage, and that
// one too once a budget gives it one.
func TestEmbeddedNATS_DedupeStage_ATenantWithNoStageStream(t *testing.T) {
	t.Parallel()
	dir := storedir.New(t)
	first := openEmbedded(t, dir)
	for _, id := range []tenant.ID{"acme", "old"} {
		require.NoError(t, first.SetReplayWindow(t.Context(), id, testWindow))
		require.NoError(t, first.SetMaxBytes(t.Context(), id, testBudget))
	}
	require.NoError(t, first.js.DeleteStream(t.Context(), "STAGE_old"))
	require.NoError(t, first.Close())

	e := openEmbedded(t, dir)
	require.NoError(t, e.SetReplayWindow(t.Context(), "acme", testWindow))
	require.NoError(t, e.SetMaxBytes(t.Context(), "acme", testBudget)) // old is not served: no budget
	staged := make(chan string, 4)
	c, err := e.Dedupe().CreateConsumer(t.Context(), ConsumerConfig{Durable: "dedupe", AckWait: time.Minute, MaxAckPending: 100})
	require.NoError(t, err, "the tenant without a stage stream is passed over")
	stop, _, err := c.Consume(func(msg *Message) {
		assert.NoError(t, msg.Ack())
		staged <- string(msg.Topic().Tenant) + "/" + string(msg.Data)
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)
	w, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: "worker", AckWait: time.Minute, MaxAckPending: 100})
	require.NoError(t, err, "its ingest stream is still the ingest worker's to drain")
	_ = w

	require.NoError(t, e.Dedupe().Publish(t.Context(), Topic{Tenant: "acme", Table: "events"}, []byte("a")))
	assert.Equal(t, "acme/a", <-staged)

	// Served again: its budget opens the stage stream, and the consumer joins it.
	require.NoError(t, e.SetReplayWindow(t.Context(), "old", testWindow))
	require.NoError(t, e.SetMaxBytes(t.Context(), "old", testBudget))
	require.NoError(t, e.Dedupe().Publish(t.Context(), Topic{Tenant: "old", Table: "events"}, []byte("b")))
	select {
	case got := <-staged:
		assert.Equal(t, "old/b", got)
	case <-time.After(10 * time.Second):
		t.Fatal("the consumer never joined the stage stream opened later")
	}
}
