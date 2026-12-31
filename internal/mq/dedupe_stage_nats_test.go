//go:build integration

package mq

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The dedupe stage on an external NATS (#968): a record published to it is
// held by the dedupe stream under its table's dedupe shard, delivered to the
// stage's consumer with its headers, and seen neither by the live feed nor
// by an ingest shard's durable. Its units are the dedupe shards' durables.
func TestExternalNATS_DedupeStage(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	topic := Topic{Tenant: "acme", Table: "events", Scope: "s1"}

	stage, ok := e.Dedupe().(Sharded)
	require.True(t, ok, "the stage is sharded")
	configured, extra := stage.IngestUnits()
	assert.Equal(t, []string{"WH_DEDUPE/wh-dedupe-0"}, configured)
	assert.Empty(t, extra)

	live := make(chan string, 4)
	require.NoError(t, e.Subscribe(ctx, func(msg *Message) { live <- string(msg.Data) }, func() {}))

	require.NoError(t, e.Dedupe().Publish(ctx, topic, []byte("staged"), WithHeader("Wh-Dedupe-Id", "42")))
	states, err := stage.UnitStates(ctx)
	require.NoError(t, err)
	require.Len(t, states, 1)
	assert.Equal(t, 1, states[0].Pending+states[0].AckPending, "the record waits under its dedupe shard's durable")

	staged := make(chan *Message, 4)
	c, err := e.Dedupe().CreateConsumer(ctx, ConsumerConfig{Durable: "dedupe", AckWait: 30 * time.Second, MaxHeld: func() int { return 100 }})
	require.NoError(t, err)
	stop, _, err := c.Consume(func(msg *Message) {
		assert.NoError(t, msg.Ack())
		staged <- msg
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)

	ingested := make(chan string, 4)
	w, err := e.CreateConsumer(ctx, ConsumerConfig{Durable: workerDurable, MaxHeld: func() int { return 100 }})
	require.NoError(t, err)
	stopWorker, _, err := w.Consume(func(msg *Message) {
		assert.NoError(t, msg.Ack())
		ingested <- string(msg.Data)
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stopWorker)

	select {
	case got := <-staged:
		assert.Equal(t, "staged", string(got.Data))
		assert.Equal(t, topic, got.Topic())
		assert.Equal(t, "42", got.Headers.Get("Wh-Dedupe-Id"))
	case <-time.After(15 * time.Second):
		t.Fatal("the staged record never reached the stage's consumer")
	}

	require.NoError(t, e.Publish(ctx, topic, []byte("queued")))
	assert.Equal(t, "queued", <-ingested)
	assert.Equal(t, "queued", <-live)
	select {
	case msg := <-staged:
		t.Fatalf("the stage's consumer was handed an ingest row: %s", msg.Data)
	case data := <-ingested:
		t.Fatalf("an ingest shard's durable was handed a staged record: %s", data)
	case data := <-live:
		t.Fatalf("the live feed carried a staged record: %s", data)
	case <-time.After(300 * time.Millisecond):
	}
}

// A dedupe stream at its max_bytes refuses a record as a full partition
// refuses a row.
func TestExternalNATS_DedupeStage_Full(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	f.shrink(t, "WH_DEDUPE", 1)
	err := e.Dedupe().Publish(t.Context(), Topic{Tenant: "acme", Table: "events"}, []byte("staged"))
	require.ErrorIs(t, err, ErrQueueFull)
}

// A record is held to the partitions' max_msg_size, the smallest and as it is now, on
// the dedupe stage too, though its stream takes more, and at the same size with the
// longest id and with none: what the stage takes, a partition takes from the dedupe
// worker too, with an idempotency key and a trace.
func TestExternalNATS_DedupeStage_IngestLimit(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	topic := Topic{Tenant: "acme", Table: "events"}
	record := make([]byte, 100<<10)
	require.NoError(t, e.Dedupe().Publish(t.Context(), topic, record))

	limit := func(p int, size int32) {
		s, err := f.admin.Stream(t.Context(), shippedPartition(p))
		require.NoError(t, err)
		cfg := s.CachedInfo().Config
		cfg.MaxMsgSize = size
		_, err = f.admin.UpdateStream(t.Context(), cfg)
		require.NoError(t, err)
	}
	for p := range 4 {
		limit(p, 96<<10)
	}
	limit(2, 64<<10)
	e.recheck()
	require.ErrorIs(t, e.Dedupe().Publish(t.Context(), topic, record), ErrTooLarge)

	const largest = 64<<10 - headerRoom
	onward := topicIn(t, "acme", 2, 4, 8)
	for _, id := range []string{"42", strings.Repeat("4", 1400)} {
		require.NoError(t, e.Dedupe().Publish(t.Context(), topic, record[:largest], WithHeader("Wh-Dedupe-Id", id)))
		require.ErrorIs(t, e.Dedupe().Publish(t.Context(), topic, record[:largest+1], WithHeader("Wh-Dedupe-Id", id)), ErrTooLarge)
	}
	require.NoError(t, e.Publish(t.Context(), onward, record[:largest]))
	require.ErrorIs(t, e.Publish(t.Context(), onward, record[:largest+1]), ErrTooLarge)
	require.NoError(t, e.Publish(t.Context(), onward, record[:largest], WithIdempotencyKey(strings.Repeat("a", 32)), WithHeader("Traceparent", strings.Repeat("b", 55))))
	require.ErrorIs(t, e.Publish(t.Context(), onward, record[:64<<10]), ErrTooLarge)

	for p := range 4 {
		limit(p, -1)
	}
	e.recheck()
	require.NoError(t, e.Dedupe().Publish(t.Context(), topic, record))
}
