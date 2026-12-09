//go:build integration

package mq

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sameShard is a topic delivered through the same shard durable as topic,
// with that durable's partition stream and name.
func sameShard(t *testing.T, topic Topic) (other Topic, stream, durable string) {
	t.Helper()
	p, s := natsRoute(topic, 4, 8)
	for i := 0; ; i++ {
		other = Topic{Tenant: "globex", Table: "t" + strconv.Itoa(i)}
		if np, ns := natsRoute(other, 4, 8); np == p && ns == s {
			return other, shippedPartition(p), natsShardDurable("wh-ingest", s)
		}
	}
}

// #702: one tenant's table handing every row back for a retry, with more
// rows than a shard durable's max_ack_pending used to allow (100,000 in the
// manifests of earlier releases; 2,000 is enough here against the 1,000 the
// server gives a durable that sets none), does not stop the shard. The rows
// wait out their delay under the durable, which has no cap, and a neighbour's
// rows stored behind them are delivered. When the table takes rows again,
// each is delivered and acked once.
func TestExternalNATS_RowsWaitingOutARetryDoNotStallTheirShard(t *testing.T) {
	t.Parallel()
	const rows = 2000
	refused := Topic{Tenant: "acme", Table: "events"}
	neighbour, stream, durable := sameShard(t, refused)
	f := shippedFixture(t)
	e := f.broker(t, nil)
	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}, MaxHeld: func() int { return 200 }})
	require.NoError(t, err)
	c.(*externalConsumer).spread = func() float64 { return 0 }

	var mu sync.Mutex
	refusing := true
	acked := map[string]int{}
	healthy := make(chan string, 8)
	stop, _, err := c.Consume(func(m *Message) {
		if m.Topic() == neighbour {
			assert.NoError(t, m.Ack())
			healthy <- string(m.Data)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		if refusing {
			assert.NoError(t, m.NakWithDelay(2*time.Second))
			return
		}
		assert.NoError(t, m.Ack())
		acked[string(m.Data)]++
	}, 64)
	require.NoError(t, err)
	t.Cleanup(stop)

	for i := range rows {
		require.NoError(t, e.Publish(t.Context(), refused, []byte(strconv.Itoa(i))))
	}
	cons, err := f.admin.Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := cons.Info(t.Context())
		return err == nil && info.NumAckPending == rows && info.NumPending == 0
	}, 60*time.Second, 50*time.Millisecond, "every refused row is delivered and waits out its retry under the durable")

	for i := range 4 {
		require.NoError(t, e.Publish(t.Context(), neighbour, []byte("n"+strconv.Itoa(i))))
	}
	for i := range 4 {
		select {
		case got := <-healthy:
			assert.Equal(t, "n"+strconv.Itoa(i), got)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the neighbour's rows were not delivered: the shard stalled behind the rows waiting out a retry")
		}
	}

	mu.Lock()
	refusing = false
	mu.Unlock()
	require.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(acked) == rows }, 90*time.Second, 50*time.Millisecond, "every row is written once its table takes rows")
	require.Eventually(t, func() bool { return f.streamMsgs(t, stream) == 0 }, 20*time.Second, 50*time.Millisecond, "and nothing is left on the partition")
	mu.Lock()
	defer mu.Unlock()
	for body, n := range acked {
		assert.Equal(t, 1, n, "row %s was written once", body)
	}
}

// A shard durable that still has a max_ack_pending, as the manifests of
// earlier releases gave it, is refused: under it the #702 stall is back.
func TestExternalNATS_ACappedShardDurableIsRefused(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "events"}
	_, stream, durable := sameShard(t, topic)
	f := shippedFixture(t)
	e := f.broker(t, nil)
	cons, err := f.admin.Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	cfg := cons.CachedInfo().Config
	require.Equal(t, -1, cfg.MaxAckPending, "the shipped durable has none")
	cfg.MaxAckPending = 100000
	_, err = f.admin.UpdateConsumer(t.Context(), stream, cfg)
	require.NoError(t, err)

	_, err = e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}})
	require.ErrorIs(t, err, ErrConsumerMismatch)
	assert.ErrorContains(t, err, "max_ack_pending is 100000, and must be -1")
}

// A row handed back again and again waits twice as long each time: the
// backlog of an outage is not delivered again every few seconds.
func TestExternalNATS_ARowHandedBackAgainWaitsLonger(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "events"}
	_, stream, durable := sameShard(t, topic)
	f := shippedFixture(t)
	e := f.broker(t, nil)
	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}})
	require.NoError(t, err)
	c.(*externalConsumer).spread = func() float64 { return 0 }
	at := make(chan time.Time, 8)
	stop, _, err := c.Consume(func(m *Message) {
		at <- time.Now()
		assert.NoError(t, m.NakWithDelay(time.Second))
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.NoError(t, e.Publish(t.Context(), topic, []byte("row")))
	var seen []time.Time
	for range 4 {
		select {
		case got := <-at:
			seen = append(seen, got)
		case <-time.After(30 * time.Second):
			require.FailNow(t, "the row was not delivered again")
		}
	}
	for i, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
		gap := seen[i+1].Sub(seen[i])
		assert.GreaterOrEqual(t, gap, want-100*time.Millisecond, "delivery %d", i+2)
		assert.Less(t, gap, want+want/2+time.Second, "delivery %d", i+2)
	}
}
