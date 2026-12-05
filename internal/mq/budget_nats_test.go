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

// A process that publishes nothing reads nothing, and a tenant with no budget
// recorded is never refused by one.
func TestExternalNATS_NoBudgetNoRefusal(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, func(c *NATSConfig) { c.budgetEvery = 20 * time.Millisecond })
	time.Sleep(100 * time.Millisecond)
	assert.Nil(t, e.usage.waiting.Load(), "nothing is read before the first publish")

	topic := Topic{Tenant: "acme", Table: "free"}
	row := bytes.Repeat([]byte("x"), 32<<10)
	for range 8 {
		require.NoError(t, e.Publish(t.Context(), topic, row))
	}
	require.Eventually(t, func() bool {
		w := e.usage.waiting.Load()
		return w != nil && (*w)["acme"] >= 8*32<<10
	}, 5*time.Second, 20*time.Millisecond, "what waits is read once the process publishes")
	require.NoError(t, e.Publish(t.Context(), topic, row), "no budget, no refusal")
}
