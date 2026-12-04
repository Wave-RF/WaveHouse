//go:build integration

package mq

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// delivered consumes every unit of e and returns the first n messages on
// topics' tables, unsettled, in the order each table's arrived.
func delivered(t *testing.T, e *ExternalNATS, n int) []*Message {
	t.Helper()
	cons, err := e.CreateConsumer(t.Context(), ConsumerConfig{Durable: workerDurable})
	require.NoError(t, err)
	var (
		mu   sync.Mutex
		msgs []*Message
	)
	stop, _, err := cons.Consume(func(m *Message) {
		mu.Lock()
		msgs = append(msgs, m)
		mu.Unlock()
	}, 64)
	require.NoError(t, err)
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(msgs) >= n
	}, 15*time.Second, 10*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	return slices.Clone(msgs)
}

// of is the messages of msgs on topic's table, in order.
func of(msgs []*Message, table Topic) []*Message {
	var out []*Message
	for _, m := range msgs {
		if got := m.Topic(); got.Tenant == table.Tenant && got.Table == table.Table {
			out = append(out, m)
		}
	}
	return out
}

func ackAll(t *testing.T, msgs []*Message) {
	t.Helper()
	for _, m := range msgs {
		require.NoError(t, m.DoubleAck(t.Context()))
	}
}

// kept is how many of a Defer's rows it stored.
func kept(stored []bool) int {
	n := 0
	for _, ok := range stored {
		if ok {
			n++
		}
	}
	return n
}

func dataOf(msgs []*Message) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = string(m.Data)
	}
	return out
}

// unitPending is the rows unit's durable has delivered and not had settled:
// what its max_ack_pending caps.
func (f *natsFixture) unitPending(t *testing.T, unit string) int {
	t.Helper()
	stream, durable, ok := cutUnit(unit)
	require.True(t, ok, unit)
	c, err := f.admin.Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	return c.CachedInfo().NumAckPending
}

func cutUnit(unit string) (stream, durable string, ok bool) {
	i := slices.Index([]byte(unit), '/')
	if i < 0 {
		return "", "", false
	}
	return unit[:i], unit[i+1:], true
}

// The reason for the deferred queue (#702): a row moved there and acked no
// longer counts against its shard durable's max_ack_pending, where a row
// handed back with a delay keeps counting. It is read back in the order it
// was accepted, with the time its partition accepted it, and once every row
// of the table is written the table's consumer is gone.
func TestExternalNATS_DeferredRowsLeaveTheirShard(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "refused"}
	for _, d := range []string{"a", "b"} {
		require.NoError(t, e.Publish(t.Context(), table, []byte(d)))
	}
	require.NoError(t, e.Publish(t.Context(), Topic{Tenant: "acme", Table: "refused", Scope: "s"}, []byte("c")))
	require.NoError(t, e.Publish(t.Context(), table, []byte("handed back")))
	msgs := delivered(t, e, 4)
	unit := e.DeferredUnit(table)
	configured, _ := e.IngestUnits()
	require.Contains(t, configured, unit)
	require.Equal(t, 4, f.unitPending(t, unit), "delivered and unsettled, the rows count against their shard")

	// One handed back with a delay, as a refused insert's rows were: it
	// still does.
	msgs, back := msgs[:3], msgs[3]
	require.NoError(t, back.NakWithDelay(time.Hour))
	require.Never(t, func() bool { return f.unitPending(t, unit) != 4 }, 300*time.Millisecond, 50*time.Millisecond)

	stored, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 3, kept(stored))
	ackAll(t, msgs)
	assert.Equal(t, 1, f.unitPending(t, unit), "deferred and acked, the others do not")
	assert.Equal(t, uint64(1), f.streamMsgs(t, shippedPartition(mustPartition(table))))
	assert.Equal(t, uint64(3), f.streamMsgs(t, "WH_DEFERRED"))

	tables, err := e.DeferredTables(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []Topic{table}, tables, "one table, whatever its rows' scopes")
	has, err := e.HasDeferred(t.Context(), table)
	require.NoError(t, err)
	assert.True(t, has)
	has, err = e.HasDeferred(t.Context(), Topic{Tenant: "acme", Table: "refuse"})
	require.NoError(t, err)
	assert.False(t, has, "a table whose name another's begins with has none")

	got, drained, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.False(t, drained)
	assert.Equal(t, []string{"a", "b"}, dataOf(got), "oldest first, up to the limit")
	for i, m := range got {
		assert.Equal(t, table, m.Topic())
		assert.True(t, m.accepted.Equal(msgs[i].accepted), "row %d keeps the time its partition accepted it", i)
		assert.Empty(t, m.origin, "a deferred row is not deferred again")
	}
	rest, drained, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.False(t, drained)
	require.Equal(t, []string{"c"}, dataOf(rest))
	assert.Equal(t, "s", rest[0].Topic().Scope)

	none, drained, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Empty(t, none)
	assert.False(t, drained, "fetched and not yet settled, the rows are still deferred")

	ackAll(t, append(got, rest...))
	none, drained, err = e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Empty(t, none)
	assert.True(t, drained)
	assert.Zero(t, f.streamMsgs(t, "WH_DEFERRED"))
	s, err := f.admin.Stream(t.Context(), "WH_DEFERRED")
	require.NoError(t, err)
	assert.Equal(t, 1, s.CachedInfo().State.Consumers, "a drained table keeps its consumer, which expires once idle: no look that found it empty takes it from a reader given a row since")
	has, err = e.HasDeferred(t.Context(), table)
	require.NoError(t, err)
	assert.False(t, has)
	tables, err = e.DeferredTables(t.Context())
	require.NoError(t, err)
	assert.Empty(t, tables)
}

// One table's deferred rows hold back no other's: each is read through a
// consumer of its own, so a table whose rows keep being handed back stops
// only itself. A table named with the other's name as a prefix is another
// table.
func TestExternalNATS_DeferredTablesAreReadApart(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	down, up, prefixed := Topic{Tenant: "acme", Table: "t"}, Topic{Tenant: "globex", Table: "t"}, Topic{Tenant: "acme", Table: "t1"}
	for _, topic := range []Topic{down, down, up, prefixed} {
		require.NoError(t, e.Publish(t.Context(), topic, []byte(topic.Tenant.String()+"/"+topic.Table)))
	}
	msgs := delivered(t, e, 4)
	for _, table := range []Topic{down, up, prefixed} {
		rows := of(msgs, table)
		stored, err := e.Defer(t.Context(), rows)
		require.NoError(t, err)
		require.Equal(t, len(rows), kept(stored))
		ackAll(t, rows)
	}
	tables, err := e.DeferredTables(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []Topic{down, prefixed, up}, tables)

	refused, _, err := e.FetchDeferred(t.Context(), down, 10)
	require.NoError(t, err)
	require.Len(t, refused, 2)
	for _, m := range refused {
		require.NoError(t, m.NakWithDelay(time.Hour))
	}
	for _, table := range []Topic{up, prefixed} {
		got, _, err := e.FetchDeferred(t.Context(), table, 10)
		require.NoError(t, err)
		require.Equal(t, []string{table.Tenant.String() + "/" + table.Table}, dataOf(got))
		ackAll(t, got)
		_, drained, err := e.FetchDeferred(t.Context(), table, 10)
		require.NoError(t, err)
		assert.True(t, drained, "%v", table)
	}
	none, drained, err := e.FetchDeferred(t.Context(), down, 10)
	require.NoError(t, err)
	assert.Empty(t, none)
	assert.False(t, drained, "the refused table's rows wait out their delay, deferred")
	assert.Equal(t, uint64(2), f.streamMsgs(t, "WH_DEFERRED"))
}

// A deferred row fetched and handed back with no delay is the next one
// fetched, ahead of the table's rows not fetched yet: a table whose write
// failed is read again from its oldest row, whenever that is.
func TestExternalNATS_ADeferredRowHandedBackIsFetchedFirst(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "order"}
	for _, d := range []string{"a", "b", "c", "d"} {
		require.NoError(t, e.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, e, 4)
	stored, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 4, kept(stored))
	ackAll(t, msgs)

	first, _, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(first))
	for _, m := range first {
		require.NoError(t, m.Nak())
	}
	// A nak is not awaited. The worker's next read of the table is a backoff
	// away, at least half a second, which is what this waits.
	time.Sleep(500 * time.Millisecond)
	again, _, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(again), "the rows handed back, not the ones behind them")
	ackAll(t, again)
	rest, _, err := e.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, dataOf(rest))
}

// A table's deferred rows go to one process at a time, whatever each believes
// of the table's shard: the first to fetch is the consumer's pinned reader,
// and another is given nothing, with rows ready and none unsettled, until
// that reader has not fetched for the ack wait.
func TestExternalNATS_DeferredRowsHaveOneReader(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	a, b := f.broker(t, nil), f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "fenced"}
	for _, d := range []string{"a", "b", "c", "d"} {
		require.NoError(t, a.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, a, 4)
	stored, err := a.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 4, kept(stored))
	ackAll(t, msgs)

	first, _, err := a.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(first))

	other, drained, err := b.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Empty(t, other, "the rows behind the ones its reader holds are not another process's")
	assert.False(t, drained)

	ackAll(t, first)
	other, drained, err = b.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Empty(t, other, "nor once its reader holds none")
	assert.False(t, drained, "a table with rows another process reads is not drained, and keeps its consumer")

	// A fetch whose caller is out of time takes nothing and says nothing of
	// the table.
	late, cancel := context.WithCancel(t.Context())
	cancel()
	none, drained, err := a.FetchDeferred(late, table, 2)
	require.NoError(t, err)
	assert.Empty(t, none)
	assert.False(t, drained)

	rest, _, err := a.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, dataOf(rest))
	ackAll(t, rest)
}

// The server drops a consumer's pin when its leader changes, with the last
// reader's unsettled rows not yet due. A process that was not the table's
// reader takes no row while some are given out and not settled, pin or no
// pin, so it does not write the rows behind them first.
func TestExternalNATS_ANewReaderWaitsForUnsettledRows(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	a, b := f.broker(t, nil), f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "unpinned"}
	for _, d := range []string{"a", "b", "c", "d"} {
		require.NoError(t, a.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, a, 4)
	stored, err := a.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 4, kept(stored))
	ackAll(t, msgs)

	first, _, err := a.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(first))

	// The pin goes, as at a leader change.
	key, err := tableKey(table)
	require.NoError(t, err)
	s, err := f.admin.Stream(t.Context(), "WH_DEFERRED")
	require.NoError(t, err)
	require.NoError(t, s.UnpinConsumer(t.Context(), deferredConsumerName(key), natsPriorityGroup))

	for range 3 {
		other, drained, err := b.FetchDeferred(t.Context(), table, 2)
		require.NoError(t, err)
		assert.Empty(t, other, "rows a and b are still their reader's")
		assert.False(t, drained)
	}

	// Settled, there is nothing to wait for: the table is the next reader's.
	ackAll(t, first)
	var rest []*Message
	require.Eventually(t, func() bool {
		rest, _, err = b.FetchDeferred(t.Context(), table, 2)
		return err == nil && len(rest) > 0
	}, 5*time.Second, 50*time.Millisecond)
	assert.Equal(t, []string{"c", "d"}, dataOf(rest))
	ackAll(t, rest)
}

// A process that is not a table's reader of late holds off only while a row
// given out may not be due again: the server counts a row handed back as
// given out until it is delivered again, so a table whose last delivery is
// an ack wait old is read at once, its own handed-back rows included.
func TestDeferredHeld(t *testing.T) {
	t.Parallel()
	now := time.Now()
	at := func(ago time.Duration) *time.Time { last := now.Add(-ago); return &last }
	info := func(pending int, last *time.Time) *jetstream.ConsumerInfo {
		return &jetstream.ConsumerInfo{NumAckPending: pending, TimeStamp: now, Delivered: jetstream.SequenceInfo{Last: last}}
	}
	const wait = 65 * time.Second
	held := func(i *jetstream.ConsumerInfo) bool { return (&deferredRead{}).held(i, wait, now) }
	assert.False(t, held(info(0, at(time.Second))), "nothing given out")
	assert.True(t, held(info(3, at(time.Second))), "a row given out a second ago may be a reader's still")
	assert.True(t, held(info(1, at(wait-time.Second))))
	assert.False(t, held(info(3, at(wait))), "every row given out is due again")
	assert.False(t, held(info(3, at(time.Hour))), "a long backoff's own handed-back rows hold nothing")

	// A restarted server knows the rows given out and not when: they are
	// waited for from when they were first seen, once.
	r := &deferredRead{}
	assert.True(t, r.held(info(3, nil), wait, now))
	assert.True(t, r.held(info(3, nil), wait, now.Add(wait-time.Second)))
	assert.False(t, r.held(info(3, nil), wait, now.Add(wait)), "due by now, whenever they were given out")
	assert.True(t, r.held(info(3, nil), wait, now.Add(2*wait)), "rows found so again are waited for afresh")
	assert.False(t, r.held(info(0, nil), wait, now.Add(2*wait)))

	// A sight long after the last is of other rows: the wait starts again,
	// where an old first sight would let them be read at once.
	r = &deferredRead{}
	assert.True(t, r.held(info(3, nil), wait, now))
	assert.True(t, r.held(info(3, nil), wait, now.Add(3*wait)))
	assert.True(t, r.held(info(3, nil), wait, now.Add(4*wait-time.Second)), "counted from the new first sight")
	assert.False(t, r.held(info(3, nil), wait, now.Add(4*wait)))
}

// shortAckFixture is the shipped topology with every shard durable's ack
// wait at wait, and a broker over it that asks for the same, so that an ack
// wait, and with it a deferred consumer's pin, can run out inside a test.
func shortAckFixture(t *testing.T, wait time.Duration) (*natsFixture, func() *ExternalNATS) {
	t.Helper()
	f := newNATSFixture(t)
	tp := shippedTopology(t)
	for stream := range tp.Consumers {
		for i := range tp.Consumers[stream] {
			tp.Consumers[stream][i].AckWait = wait
		}
	}
	f.apply(t, tp)
	return f, func() *ExternalNATS {
		return f.broker(t, func(c *NATSConfig) { c.Topology.AckWait = wait })
	}
}

// deferFour defers rows a to d of table through e, in order.
func deferFour(t *testing.T, e *ExternalNATS, table Topic) {
	t.Helper()
	for _, d := range []string{"a", "b", "c", "d"} {
		require.NoError(t, e.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, e, 4)
	stored, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 4, kept(stored))
	ackAll(t, msgs)
}

// nextDeferred fetches table's deferred rows through e until some come, and
// reports how long that took.
func nextDeferred(t *testing.T, e *ExternalNATS, table Topic, limit int, within time.Duration) ([]*Message, time.Duration) {
	t.Helper()
	began := time.Now()
	var rows []*Message
	require.Eventually(t, func() bool {
		var err error
		rows, _, err = e.FetchDeferred(t.Context(), table, limit)
		return err == nil && len(rows) > 0
	}, within, 100*time.Millisecond)
	return rows, time.Since(began)
}

// A reader that goes away with rows it never settled: the next process is
// given nothing until the pin has lapsed, an ack wait and a margin after that
// reader's last fetch, and then the unsettled rows first, ahead of the rows
// behind them.
func TestExternalNATS_AfterItsPinLapsesTheNextReaderStartsFromTheOldestRow(t *testing.T) {
	t.Parallel()
	const ackWait = 2 * time.Second
	_, broker := shortAckFixture(t, ackWait)
	a, b := broker(), broker()
	table := Topic{Tenant: "acme", Table: "lapsed"}
	deferFour(t, a, table)

	first, _, err := a.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(first)) // never settled

	rows, took := nextDeferred(t, b, table, 2, ackWait+deferredPinMargin+10*time.Second)
	assert.Equal(t, []string{"a", "b"}, dataOf(rows), "the rows the last reader left, not the ones behind them")
	assert.GreaterOrEqual(t, took, ackWait, "not before they were due again")
	ackAll(t, rows)
	rest, _ := nextDeferred(t, b, table, 2, 5*time.Second)
	assert.Equal(t, []string{"c", "d"}, dataOf(rest))
	ackAll(t, rest)
}

// The same when the server restarts under that reader, which drops the pin
// and the time of the consumer's last delivery, as a leader that caught up
// from a snapshot does: the next process waits for the unsettled rows from
// when it first saw them, and is given them first.
func TestExternalNATS_AfterARestartTheNextReaderStartsFromTheOldestRow(t *testing.T) {
	t.Parallel()
	const ackWait = 2 * time.Second
	f, broker := shortAckFixture(t, ackWait)
	a := broker()
	table := Topic{Tenant: "acme", Table: "restarted"}
	deferFour(t, a, table)

	first, _, err := a.FetchDeferred(t.Context(), table, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, dataOf(first)) // never settled

	f.restart(t)
	b := broker()
	rows, took := nextDeferred(t, b, table, 2, ackWait+deferredPinMargin+15*time.Second)
	assert.Equal(t, []string{"a", "b"}, dataOf(rows), "the rows the last reader left, not the ones behind them")
	assert.GreaterOrEqual(t, took, ackWait, "not before they were due again")
	ackAll(t, rows)
	rest, _ := nextDeferred(t, b, table, 2, 5*time.Second)
	assert.Equal(t, []string{"c", "d"}, dataOf(rest))
	ackAll(t, rest)
}

// A process that found a table drained does nothing to its consumer: a row
// deferred since, and given to the table's reader, stays that reader's, and
// is not delivered again to anyone while it is being written.
func TestExternalNATS_ADrainedLookLeavesTheReadersConsumer(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	a, b := f.broker(t, nil), f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "relooked"}
	for _, d := range []string{"a", "b", "c", "d", "e"} {
		require.NoError(t, a.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, a, 5)
	stored, err := a.Defer(t.Context(), msgs[:4])
	require.NoError(t, err)
	require.Equal(t, 4, kept(stored))
	ackAll(t, msgs[:4])
	rows, _, err := a.FetchDeferred(t.Context(), table, 4)
	require.NoError(t, err)
	require.Len(t, rows, 4)
	ackAll(t, rows)

	// The other process looks, and finds the table drained.
	require.Eventually(t, func() bool {
		none, drained, err := b.FetchDeferred(t.Context(), table, 4)
		return err == nil && len(none) == 0 && drained
	}, 5*time.Second, 50*time.Millisecond)

	// A row is deferred and its reader takes it.
	stored, err = a.Defer(t.Context(), msgs[4:])
	require.NoError(t, err)
	require.Equal(t, 1, kept(stored))
	ackAll(t, msgs[4:])
	held, _, err := a.FetchDeferred(t.Context(), table, 4)
	require.NoError(t, err)
	require.Equal(t, []string{"e"}, dataOf(held))

	// Whatever the other process does now, the row is not given out again.
	for range 3 {
		other, drained, err := b.FetchDeferred(t.Context(), table, 4)
		require.NoError(t, err)
		assert.Empty(t, other)
		assert.False(t, drained)
	}
	key, err := tableKey(table)
	require.NoError(t, err)
	s, err := f.admin.Stream(t.Context(), "WH_DEFERRED")
	require.NoError(t, err)
	c, err := s.Consumer(t.Context(), deferredConsumerName(key))
	require.NoError(t, err)
	info, err := c.Info(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, info.NumAckPending, "still its reader's one delivery")
	assert.Zero(t, info.NumRedelivered)
	ackAll(t, held)
}

// Naming a deferred write's failure may ask the server about the stream, and
// that too is inside the publish timeout: Defer returns by it whatever the
// lookup does.
func TestExternalNATS_DeferIsBoundedThroughItsStreamLookup(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, func(c *NATSConfig) { c.Topology.PublishTimeout = time.Second })
	table := Topic{Tenant: "acme", Table: "lookup"}
	require.NoError(t, e.Publish(t.Context(), table, []byte("a")))
	msgs := delivered(t, e, 1)

	looked := make(chan struct{}, 1)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	t.Cleanup(free)
	// A Defer that waited for the lookup after all is let go, to fail on
	// the time it took and not hang the test.
	watchdog := time.AfterFunc(5*time.Second, free)
	t.Cleanup(func() { watchdog.Stop() })
	e.lookStream = func(context.Context, string) error {
		select {
		case looked <- struct{}{}:
		default:
		}
		<-release // a lookup that never answers
		return nil
	}
	// No stream takes the row: the publish gets no stream's answer.
	require.NoError(t, f.admin.DeleteStream(t.Context(), "WH_DEFERRED"))

	began := time.Now()
	stored, err := e.Defer(t.Context(), msgs)
	took := time.Since(began)
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Zero(t, kept(stored))
	assert.Less(t, took, 2*time.Second, "the publish timeout bounds the call, the lookup included")
	select {
	case <-looked:
	default:
		t.Fatal("the failure was named without the stream lookup this test is about")
	}
	ackAll(t, msgs)
}

// A fetch whose caller has almost no time left loses no row: what the server
// sent is read, so the table's rows still come oldest first, with none
// skipped until its ack wait.
func TestExternalNATS_AFetchNearItsDeadlineLosesNoRow(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "nearly"}
	var want []string
	for i := range 40 {
		want = append(want, fmt.Sprintf("row-%02d", i))
		require.NoError(t, e.Publish(t.Context(), table, []byte(want[i])))
	}
	msgs := delivered(t, e, len(want))
	stored, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, len(want), kept(stored))
	ackAll(t, msgs)

	var got []string
	for i := 0; len(got) < len(want) && i < 4000; i++ {
		// From no time at all to a few round trips.
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i%8)*250*time.Microsecond)
		rows, _, err := e.FetchDeferred(ctx, table, 3)
		cancel()
		require.NoError(t, err)
		got = append(got, dataOf(rows)...)
		ackAll(t, rows)
	}
	assert.Equal(t, want, got)
}

// A Defer whose caller has gone starts no publication.
func TestExternalNATS_ACanceledDeferStoresNothing(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "canceled"}
	for _, d := range []string{"a", "b"} {
		require.NoError(t, e.Publish(t.Context(), table, []byte(d)))
	}
	msgs := delivered(t, e, 2)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	stored, err := e.Defer(gone, msgs)
	require.Error(t, err)
	assert.Zero(t, kept(stored))
	has, err := e.HasDeferred(t.Context(), table)
	require.NoError(t, err)
	assert.False(t, has)
	ackAll(t, msgs)
}

// A row deferred again before its ack landed, as its redelivery from the shard
// would be, is stored once.
func TestExternalNATS_DeferringARedeliveryStoresOnce(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "again"}
	require.NoError(t, e.Publish(t.Context(), table, []byte("a")))
	require.NoError(t, e.Publish(t.Context(), table, []byte("b")))
	msgs := delivered(t, e, 2)
	for range 2 {
		stored, err := e.Defer(t.Context(), msgs)
		require.NoError(t, err)
		require.Equal(t, 2, kept(stored))
	}
	assert.Equal(t, uint64(2), f.streamMsgs(t, "WH_DEFERRED"))
	assert.Equal(t, uint64(2), f.streamMsgs(t, shippedPartition(mustPartition(table))), "Defer acks nothing")

	_, err := e.Defer(t.Context(), []*Message{NewMessage(t.Context(), table, []byte("x"), time.Now(), nil, nil, nil)})
	require.ErrorContains(t, err, "did not come off the ingest queue")
	stored, err := e.Defer(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, stored)
}

// A topic at its share of the deferred stream is refused, as ErrQueueFull,
// and Defer says which rows it stored, one stored behind a refused one
// included (another scope's subject still had room): the caller acks exactly
// those, and leaves the rest on their shard.
func TestExternalNATS_DeferReportsEachRowAtAFullTopic(t *testing.T) {
	t.Parallel()
	f := newNATSFixture(t)
	tp := shippedTopology(t)
	tp.stream(t, "WH_DEFERRED").MaxMsgsPerSubject = 2
	f.apply(t, tp)
	e := f.broker(t, nil)
	table, scoped := Topic{Tenant: "acme", Table: "full"}, Topic{Tenant: "acme", Table: "full", Scope: "s"}
	for _, d := range []string{"a", "b", "c"} {
		require.NoError(t, e.Publish(t.Context(), table, []byte(d)))
	}
	require.NoError(t, e.Publish(t.Context(), scoped, []byte("scoped")))
	require.NoError(t, e.Publish(t.Context(), table, []byte("d")))
	msgs := delivered(t, e, 5)
	stored, err := e.Defer(t.Context(), msgs)
	require.ErrorIs(t, err, ErrQueueFull)
	assert.Equal(t, []bool{true, true, false, true, false}, stored)
	got, _, err := e.FetchDeferred(t.Context(), table, 10)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "scoped"}, dataOf(got))
}

// A table's consumer that expired, or was deleted, while its rows waited is
// made again by the next fetch, with every row still deferred to deliver.
func TestExternalNATS_FetchDeferredRemakesAConsumerThatIsGone(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table := Topic{Tenant: "acme", Table: "gone"}
	require.NoError(t, e.Publish(t.Context(), table, []byte("a")))
	msgs := delivered(t, e, 1)
	_, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	ackAll(t, msgs)

	first, _, err := e.FetchDeferred(t.Context(), table, 10)
	require.NoError(t, err)
	require.Len(t, first, 1) // left unsettled
	key, err := tableKey(table)
	require.NoError(t, err)
	info, err := f.admin.Stream(t.Context(), "WH_DEFERRED")
	require.NoError(t, err)
	c, err := info.Consumer(t.Context(), deferredConsumerName(key))
	require.NoError(t, err)
	cfg := c.CachedInfo().Config
	assert.Equal(t, []string{"wh.deferred.acme.gone", "wh.deferred.acme.gone.*"}, cfg.FilterSubjects)
	assert.Equal(t, jetstream.AckExplicitPolicy, cfg.AckPolicy)
	assert.Equal(t, DefaultAckWait, cfg.AckWait)
	assert.Equal(t, deferredInactiveThreshold, cfg.InactiveThreshold)
	assert.Equal(t, jetstream.PriorityPolicyPinned, cfg.PriorityPolicy)
	assert.Equal(t, DefaultAckWait+deferredPinMargin, cfg.PinnedTTL, "a reader's rows are due again before the next reader comes")
	require.NoError(t, f.admin.DeleteConsumer(t.Context(), "WH_DEFERRED", deferredConsumerName(key)))

	again, drained, err := e.FetchDeferred(t.Context(), table, 10)
	require.NoError(t, err)
	require.False(t, drained)
	assert.Equal(t, []string{"a"}, dataOf(again))
}

// A replay still finds a row that waits on the deferred stream: it is
// unwritten, like one waiting on its partition, and a replay since a time
// sends it by the time its partition accepted it, not the later time it was
// deferred.
func TestExternalNATS_ReplayReadsDeferredRows(t *testing.T) {
	t.Parallel()
	f := shippedFixture(t)
	e := f.broker(t, nil)
	table, other := Topic{Tenant: "acme", Table: "replayed"}, Topic{Tenant: "acme", Table: "replayed", Scope: "s"}
	require.NoError(t, e.Publish(t.Context(), table, []byte("deferred-1")))
	require.NoError(t, e.Publish(t.Context(), table, []byte("deferred-2")))
	require.NoError(t, e.Publish(t.Context(), other, []byte("scoped")))
	msgs := delivered(t, e, 3)
	accepted := msgs[len(msgs)-1].accepted
	time.Sleep(10 * time.Millisecond)
	deferred := time.Now()
	stored, err := e.Defer(t.Context(), msgs)
	require.NoError(t, err)
	require.Equal(t, 3, kept(stored))
	ackAll(t, msgs)
	require.NoError(t, e.Publish(t.Context(), table, []byte("waiting")))

	replayed := func(topic Topic, since time.Time) []string {
		got := []string{}
		require.NoError(t, e.ReplaySince(t.Context(), topic, since, func(data []byte) bool {
			got = append(got, string(data))
			return true
		}))
		return got
	}
	assert.ElementsMatch(t, []string{"deferred-1", "deferred-2", "waiting"}, replayed(table, time.Time{}))
	assert.Equal(t, []string{"scoped"}, replayed(other, time.Time{}), "a topic's own rows, not its table's other scopes'")
	assert.ElementsMatch(t, []string{"deferred-1", "deferred-2", "waiting"}, replayed(table, accepted.Add(-time.Minute)))
	assert.Equal(t, []string{"waiting"}, replayed(table, deferred), "deferred since, but accepted before")
}
