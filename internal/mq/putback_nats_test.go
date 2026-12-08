//go:build integration

package mq

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// putBackFixture is the shipped topology with topic's shard durable capped at
// maxAckPending, and a second topic delivered through the same durable.
func putBackFixture(t *testing.T, topic Topic, maxAckPending int, edit func(*jetstream.StreamConfig)) (f *natsFixture, stream, durable string, neighbour Topic) {
	t.Helper()
	p, s := natsRoute(topic, 4, 8)
	stream, durable = shippedPartition(p), natsShardDurable("wh-ingest", s)
	for i := 0; ; i++ {
		neighbour = Topic{Tenant: "globex", Table: "t" + strconv.Itoa(i)}
		if np, ns := natsRoute(neighbour, 4, 8); np == p && ns == s {
			break
		}
	}
	f = newNATSFixture(t)
	tp := shippedTopology(t)
	for i := range tp.Consumers[stream] {
		if tp.Consumers[stream][i].Durable == durable {
			tp.Consumers[stream][i].MaxAckPending = maxAckPending
		}
	}
	if edit != nil {
		edit(tp.stream(t, stream))
	}
	f.apply(t, tp)
	return f, stream, durable, neighbour
}

func putBackCount(t *testing.T, reader *sdkmetric.ManualReader, unit string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var n int64
	for _, sm := range rm.ScopeMetrics {
		for _, md := range sm.Metrics {
			if md.Name != "wavehouse_mq_rows_put_back_total" {
				continue
			}
			for _, dp := range md.Data.(metricdata.Sum[int64]).DataPoints {
				if v, _ := dp.Attributes.Value(attribute.Key("shard")); v.AsString() == unit {
					n += dp.Value
				}
			}
		}
	}
	return n
}

// #702: one tenant's table handing every row back for a retry, with far more
// rows than its shard's max_ack_pending, does not stop the shard: the rows
// past half the cap are put back on the partition, so a neighbour's rows
// stored behind them are delivered. When the table takes rows again each is
// delivered and acked once, with the time its partition first accepted it.
// Not parallel: it swaps the package's put-back counter.
func TestExternalNATS_RowsWaitingOutARetryDoNotStallTheirShard(t *testing.T) { //nolint:paralleltest // swaps the put-back counter
	reader := sdkmetric.NewManualReader()
	restore, err := UsePutBackMeter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	t.Cleanup(restore)

	const rows, maxAckPending = 64, 16
	refused := Topic{Tenant: "acme", Table: "events"}
	f, stream, durable, neighbour := putBackFixture(t, refused, maxAckPending, nil)
	e := f.broker(t, nil)
	unit := stream + "/" + durable
	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{unit}})
	require.NoError(t, err)

	var refusing atomic.Bool
	refusing.Store(true)
	var mu sync.Mutex
	accepted := map[string]time.Time{}
	acked := map[string]int{}
	moved := false
	healthy := make(chan string, 8)
	stop, _, err := c.Consume(func(m *Message) {
		if m.Topic() == neighbour {
			assert.NoError(t, m.Ack())
			healthy <- string(m.Data)
			return
		}
		body := string(m.Data)
		mu.Lock()
		if first, ok := accepted[body]; !ok {
			accepted[body] = m.accepted
		} else if !first.Equal(m.accepted) {
			moved = true
		}
		mu.Unlock()
		if refusing.Load() {
			assert.NoError(t, m.NakWithDelay(3*time.Second))
			return
		}
		assert.NoError(t, m.Ack())
		mu.Lock()
		acked[body]++
		mu.Unlock()
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)

	for i := range rows {
		require.NoError(t, e.Publish(t.Context(), refused, []byte(strconv.Itoa(i))))
	}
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
	before := putBackCount(t, reader, unit)
	assert.Positive(t, before, "rows past half the cap were put back")
	// And each no more than once in putBackEvery, however fast the shard
	// brings it round: unpaced, these rows go round thousands of times.
	time.Sleep(2 * putBackEvery)
	assert.LessOrEqual(t, putBackCount(t, reader, unit)-before, int64(3*rows), "each row is stored again at most once in putBackEvery")

	refusing.Store(false)
	require.Eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(acked) == rows }, 60*time.Second, 50*time.Millisecond, "every row is written once its table takes rows")
	require.Eventually(t, func() bool { return f.streamMsgs(t, stream) == 0 }, 20*time.Second, 50*time.Millisecond, "and nothing is left on the partition")
	mu.Lock()
	defer mu.Unlock()
	for body, n := range acked {
		assert.Equal(t, 1, n, "row %s was written once", body)
	}
	assert.False(t, moved, "a row put back keeps the time its partition first accepted it")
}

// A row is stored again before it is acked, so a table at its
// max_msgs_per_subject takes none back: its rows are handed back with their
// delay, as they were before, none is lost or stored twice, and the shard
// fills to its cap.
func TestExternalNATS_ATableAtItsCapTakesNoRowBack(t *testing.T) {
	t.Parallel()
	const rows, maxAckPending = 32, 16
	refused := Topic{Tenant: "acme", Table: "events"}
	f, stream, durable, _ := putBackFixture(t, refused, maxAckPending, func(s *jetstream.StreamConfig) { s.MaxMsgsPerSubject = rows })
	e := f.broker(t, nil)
	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}})
	require.NoError(t, err)
	for i := range rows { // to the cap, before any is delivered
		require.NoError(t, e.Publish(t.Context(), refused, []byte(strconv.Itoa(i))))
	}
	stop, _, err := c.Consume(func(m *Message) { assert.NoError(t, m.NakWithDelay(time.Minute)) }, 16)
	require.NoError(t, err)
	t.Cleanup(stop)
	cons, err := f.admin.Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := cons.Info(t.Context())
		return err == nil && info.NumAckPending == maxAckPending
	}, 20*time.Second, 50*time.Millisecond, "every row delivered was handed back with its delay")
	assert.EqualValues(t, rows, f.streamMsgs(t, stream), "no row lost, none stored twice")
}

// deliveredMsg is a stored row as a shard durable would deliver it: all
// putBack reads of one.
type deliveredMsg struct {
	jetstream.Msg
	raw    *jetstream.RawStreamMsg
	stream string
}

func (m deliveredMsg) Subject() string      { return m.raw.Subject }
func (m deliveredMsg) Data() []byte         { return m.raw.Data }
func (m deliveredMsg) Headers() nats.Header { return m.raw.Header }
func (m deliveredMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{Stream: m.stream, Timestamp: m.raw.Time, Sequence: jetstream.SequencePair{Stream: m.raw.Sequence}}, nil
}

// A row put back twice (its ack was lost, and it was delivered again) is
// stored once, and the copy carries the row's own headers, when the partition
// first accepted it, and none of the first publish's server headers.
func TestExternalNATS_ARowPutBackTwiceIsStoredOnce(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "events"}
	f, stream, _, _ := putBackFixture(t, topic, 16, nil)
	e := f.broker(t, nil)
	require.NoError(t, e.Publish(t.Context(), topic, []byte("row"), WithHeader("X-Trace", "abc"), WithIdempotencyKey("key-1")))
	s, err := f.admin.Stream(t.Context(), stream)
	require.NoError(t, err)
	subj, _, err := natsIngestSubject(DefaultNATSSubjectPrefix, 4, 8, topic)
	require.NoError(t, err)
	first, err := s.GetLastMsgForSubject(t.Context(), subj)
	require.NoError(t, err)
	m := deliveredMsg{raw: first, stream: stream}
	meta, err := m.Metadata()
	require.NoError(t, err)

	for range 2 {
		done := make(chan error, 1)
		e.putBack(m, func(err error) { done <- err })
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			require.FailNow(t, "putBack did not answer")
		}
	}
	assert.EqualValues(t, 2, f.streamMsgs(t, stream), "the row and one copy")

	copied, err := s.GetLastMsgForSubject(t.Context(), m.Subject())
	require.NoError(t, err)
	assert.Greater(t, copied.Sequence, meta.Sequence.Stream)
	assert.Equal(t, []byte("row"), copied.Data)
	assert.Equal(t, "abc", copied.Header.Get("X-Trace"))
	assert.Equal(t, meta.Timestamp.UTC().Format(time.RFC3339Nano), copied.Header.Get(acceptedHeader))
	assert.Equal(t, putBackIDPrefix+stream+"."+strconv.FormatUint(meta.Sequence.Stream, 10), copied.Header.Get(idempotencyHeader), "not the first publish's idempotency key")
}

// The partition republishes a row put back to the live subject like any row
// it stores. The live feed delivers the row once, when it was first stored,
// and reports no gap for the copy; a replay sends it once, and not at all
// when asked for what was accepted after it.
func TestExternalNATS_ARowPutBackIsOneEvent(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "events"}
	f, stream, durable, _ := putBackFixture(t, topic, 16, nil)
	e := f.broker(t, nil)
	live := make(chan string, 8)
	var lost atomic.Int32
	require.NoError(t, e.Subscribe(t.Context(), func(m *Message) { live <- string(m.Data) }, func() { lost.Add(1) }))
	next := func() string {
		select {
		case got := <-live:
			return got
		case <-time.After(10 * time.Second):
			require.FailNow(t, "no live event")
			return ""
		}
	}

	require.NoError(t, e.Publish(t.Context(), topic, []byte("row")))
	require.Equal(t, "row", next())
	time.Sleep(50 * time.Millisecond)
	after := time.Now()

	// The shard's consumer hands the row back with its waiting rows at
	// their limit, so it is put back and acked, and holds what comes after.
	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}})
	require.NoError(t, err)
	part := c.(*externalConsumer).parts[0]
	part.waiting.limit, part.waiting.pending, part.waiting.readAt = 1, 1, time.Now().Add(time.Hour)
	var deliveries atomic.Int32
	stop, _, err := c.Consume(func(m *Message) {
		if deliveries.Add(1) == 1 {
			assert.NoError(t, m.NakWithDelay(time.Minute))
		}
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.Eventually(t, func() bool { return deliveries.Load() == 2 }, 20*time.Second, 10*time.Millisecond, "the copy is delivered in its turn")
	require.Eventually(t, func() bool { return f.streamMsgs(t, stream) == 1 }, 20*time.Second, 10*time.Millisecond, "and the row it was made from is acked")

	require.NoError(t, e.Publish(t.Context(), topic, []byte("next")))
	assert.Equal(t, "next", next(), "the copy was not an event")
	assert.Zero(t, lost.Load(), "and its sequence was no gap")

	replayed := func(since time.Time) []string {
		got := []string{}
		require.NoError(t, e.ReplaySince(t.Context(), topic, since, func(data []byte) bool {
			got = append(got, string(data))
			return true
		}))
		return got
	}
	assert.Equal(t, []string{"row", "next"}, replayed(time.Time{}))
	assert.Equal(t, []string{"next"}, replayed(after), "the row was accepted before, whenever it was stored again")
}

// A row put back while a replay reads its partition is past where that read
// ends, and gone from where it was. The replay's read of what the partition
// stored meanwhile sends it, and only it: a row accepted since is the live
// feed's.
func TestExternalNATS_AReplaySendsARowPutBackAheadOfIt(t *testing.T) {
	t.Parallel()
	topic := Topic{Tenant: "acme", Table: "events"}
	f, stream, durable, _ := putBackFixture(t, topic, 16, nil)
	e := f.broker(t, nil)
	for _, row := range []string{"a", "b"} {
		require.NoError(t, e.Publish(t.Context(), topic, []byte(row)))
	}
	s, err := f.admin.Stream(t.Context(), stream)
	require.NoError(t, err)
	began := s.CachedInfo().State.LastSeq // what a replay beginning now reads up to

	c, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable, Units: []string{stream + "/" + durable}})
	require.NoError(t, err)
	part := c.(*externalConsumer).parts[0]
	part.waiting.limit, part.waiting.pending, part.waiting.readAt = 1, 1, time.Now().Add(time.Hour)
	var putBack atomic.Bool
	stop, _, err := c.Consume(func(m *Message) {
		if string(m.Data) == "b" && putBack.CompareAndSwap(false, true) {
			assert.NoError(t, m.NakWithDelay(time.Minute))
		}
	}, 16)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		info, err := s.Info(t.Context())
		return err == nil && info.State.Msgs == 2 && info.State.LastSeq > began
	}, 20*time.Second, 10*time.Millisecond, "b is put back and acked where it was")
	require.NoError(t, e.Publish(t.Context(), topic, []byte("c")))

	p, _ := natsRoute(topic, 4, 8)
	subj, err := natsWaitingSubject(DefaultNATSSubjectPrefix, p, topic)
	require.NoError(t, err)
	src := replaySource{nc: e.nc, js: e.js, apiPrefix: e.apiPrefix, putsBack: true}
	q := replayQueue{stream: stream, subject: subj}
	var got []string
	send := func(data []byte) bool { got = append(got, string(data)); return true }
	more, err := src.waiting(t.Context(), q, 0, began, time.Time{}, send)
	require.NoError(t, err)
	require.True(t, more)
	require.Equal(t, []string{"a"}, got, "b is no longer where the replay began reading")
	more, err = src.movedOn(t.Context(), q, began, time.Time{}, send)
	require.NoError(t, err)
	require.True(t, more)
	assert.Equal(t, []string{"a", "b"}, got, "the row put back, and not the one accepted since")

	all := []string{}
	require.NoError(t, e.ReplaySince(t.Context(), topic, time.Time{}, func(data []byte) bool { all = append(all, string(data)); return true }))
	assert.Equal(t, []string{"a", "b", "c"}, all)
}
