//go:build integration

package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/mq/natstest"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// A tenant whose ClickHouse refuses inserts does not stall the tables that
// share its shard (#702). The refusing tenant sends several times the rows
// the shard's durable may hold unacked (max_ack_pending); a healthy tenant's
// table in the same shard is written throughout, because the refused rows
// are moved to the deferred stream rather than handed back to the shard, where
// each would keep its place under that cap. Once the ClickHouse takes
// inserts again, the deferred rows are written in the order they were accepted.
func TestShardClaims_RefusingClickHouseDoesNotStallItsShard(t *testing.T) {
	t.Parallel()
	const (
		limit = 32        // the shard durable's max_ack_pending
		rows  = 6 * limit // the refusing tenant's rows
		more  = 20        // the healthy tenant's rows sent once those are in
		wait  = 30 * time.Second
	)
	srv := natstest.Start(t)
	pub := shardBroker(t, srv.URL())
	down := mq.Topic{Tenant: "down", Table: "t"}
	unit := unitOf(t, srv, pub, down, seqEnvelope(t, down.Table, 0))
	var up mq.Topic
	for i := 0; up.Table == ""; i++ {
		topic := mq.Topic{Tenant: "up", Table: "x" + strconv.Itoa(i)}
		if unitOf(t, srv, pub, topic, seqEnvelope(t, topic.Table, 0)) == unit {
			up = topic
		}
	}
	// The operator's durable, with a cap the test can pass many times over.
	stream, durable, _ := strings.Cut(unit, "/")
	js := srv.Operator.JetStream()
	c, err := js.Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	cfg := c.CachedInfo().Config
	cfg.MaxAckPending = limit
	_, err = js.UpdateConsumer(t.Context(), stream, cfg)
	require.NoError(t, err)

	log := &insertLog{}
	var refusing atomic.Bool
	refusing.Store(true)
	taking := log.server(t, "down", nil).Config.Handler
	downCH := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refusing.Load() {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		taking.ServeHTTP(w, r)
	}))
	t.Cleanup(downCH.Close)
	upCH := log.server(t, "up", nil)

	broker := shardBroker(t, srv.URL())
	leases, err := broker.Leases(t.Context(), natstest.CoordBucket, "proc-a", mq.WithLeaseTimings(3*time.Second, 2100*time.Millisecond, 100*time.Millisecond))
	require.NoError(t, err)
	q, err := ingest.ClaimShards(broker, leases, ingest.ClaimConfig{Every: 100 * time.Millisecond})
	require.NoError(t, err)
	target := func(id tenant.ID) chconn.Target {
		if id == down.Tenant {
			return chconn.Target{URL: downCH.URL, Database: "db"}
		}
		return chconn.Target{URL: upCH.URL, Database: "db"}
	}
	// Short batches and a short backoff, so the test is over in seconds.
	limits := func(tenant.ID) (ingest.Limits, bool) {
		return ingest.Limits{MaxBatchBytes: 1 << 20, MaxBatchWait: 100 * time.Millisecond, InsertTimeout: 10 * time.Second, RetryBackoffMax: time.Second}, true
	}
	stop, failed, err := ingest.StartIngestWorker(context.WithoutCancel(t.Context()), q, &testutil.MockCache{}, target, nil, limits, ingest.ConsumerSettings{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = stop(context.Background()) })

	for i := 1; i < rows; i++ {
		require.NoError(t, pub.Publish(t.Context(), down, seqEnvelope(t, down.Table, i)))
		if i%(rows/10) == 0 {
			require.NoError(t, pub.Publish(t.Context(), up, seqEnvelope(t, up.Table, i/(rows/10))))
		}
	}
	deferred := func() uint64 {
		n, err := srv.Operator.StreamMsgs(t.Context(), "WH_DEFERRED")
		require.NoError(t, err)
		return n
	}
	// Until the refused rows are off the shard, or, were they handed back to
	// it instead, until they fill its cap: the state #702 stalled in.
	require.Eventually(t, func() bool {
		_, _, unsettled := unitState(t, srv, unit)
		return deferred() == rows || unsettled >= limit
	}, wait, 50*time.Millisecond)

	// The refusing tenant's rows are several times the shard's cap, and its
	// ClickHouse still refuses: the healthy table is written all the same.
	for i := 11; i <= 10+more; i++ {
		require.NoError(t, pub.Publish(t.Context(), up, seqEnvelope(t, up.Table, i)))
	}
	began := time.Now()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, log.table(up.Table), 11+more, "the healthy table stalled behind the refusing tenant's rows")
	}, wait, 50*time.Millisecond)
	t.Logf("with %d refused rows against a max_ack_pending of %d, %s's %d rows were written %s after they were published",
		rows, limit, up.Table, more, time.Since(began).Round(10*time.Millisecond))
	assert.True(t, inOrder(log.table(up.Table), 11+more))
	assert.Empty(t, log.table(down.Table), "the refusing ClickHouse has taken nothing")
	// The worker may still be moving the last refused batch.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, uint64(rows), deferred(), "every refused row is moved to the deferred stream")
		_, _, unsettled := unitState(t, srv, unit)
		assert.Zero(c, unsettled, "and none of them holds a place under the shard's max_ack_pending")
	}, wait, 50*time.Millisecond)

	refusing.Store(false)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, log.table(down.Table), rows)
		assert.Zero(c, deferred(), "the deferred stream drains")
	}, wait, 50*time.Millisecond)
	assert.True(t, inOrder(log.table(down.Table), rows), "the deferred rows are written in the order they were accepted: %v", log.table(down.Table))

	// A row sent after the recovery is written directly: the table is no
	// longer deferred.
	require.NoError(t, pub.Publish(t.Context(), down, seqEnvelope(t, down.Table, rows)))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Len(c, log.table(down.Table), rows+1)
	}, wait, 50*time.Millisecond)
	assert.Zero(t, deferred())
	select {
	case err := <-failed:
		t.Fatalf("the worker failed: %v", err)
	default:
	}
}
