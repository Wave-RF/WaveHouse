package mq

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The rows a unit has waiting out a retry are counted from the server's last
// answer and what was handed back since, and one more may wait only under
// the limit.
func TestWaitingRows_MayWait(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	reads := make(chan struct{}, 8)
	read := func() { reads <- struct{}{} }
	readStarted := func() bool {
		select {
		case <-reads:
			return true
		case <-time.After(5 * time.Second):
			return false
		}
	}

	var none waitingRows
	assert.True(t, none.mayWait(now, "u", read), "a unit that defers nothing: every row may wait")
	assert.Empty(t, reads, "and nothing is read")
	// A limit of 0, half of a max_ack_pending of 1: no row may wait.
	one := waitingRows{on: true, known: true}
	assert.False(t, one.mayWait(now, "u", read))
	require.True(t, readStarted())

	// Before the server's count is known no row may wait: a previous owner
	// may have left the unit nearly full.
	w := waitingRows{on: true, limit: 2}
	assert.False(t, w.mayWait(now, "u", read), "the count is not known yet")
	require.True(t, readStarted(), "the first row handed back starts a read")
	assert.False(t, w.mayWait(now, "u", read))
	assert.Empty(t, reads, "one read at a time")
	w.read(now, "u", 0, errors.New("no answer"))
	assert.False(t, w.mayWait(now, "u", read), "nor after a read that failed")
	now = now.Add(waitingReadEvery)
	assert.False(t, w.mayWait(now, "u", read))
	require.True(t, readStarted())
	w.read(now, "u", 0, nil)
	now = now.Add(waitingReadEvery)

	assert.True(t, w.mayWait(now, "u", read))
	require.True(t, readStarted(), "a count a second old is read again")
	assert.True(t, w.mayWait(now, "u", read))
	assert.False(t, w.mayWait(now, "u", read), "the third is past the limit")
	assert.Empty(t, reads, "one read at a time")

	// The answer does not cover the rows handed back while the read was
	// out: they stay counted on top of it.
	w.read(now, "u", 0, nil)
	assert.False(t, w.mayWait(now.Add(time.Millisecond), "u", read), "two handed back since the read began, which its answer may not count")
	assert.Empty(t, reads, "the answer is fresh for waitingReadEvery")
	// The next read began after them, so its answer covers them.
	assert.False(t, w.mayWait(now.Add(waitingReadEvery), "u", read))
	require.True(t, readStarted(), "then it is read again")
	w.read(now.Add(waitingReadEvery), "u", 2, nil)
	assert.False(t, w.mayWait(now.Add(waitingReadEvery), "u", read), "the server counts the limit, rows another process handed back among them")
	assert.False(t, w.mayWait(now.Add(2*waitingReadEvery), "u", read))
	require.True(t, readStarted())
	w.read(now.Add(2*waitingReadEvery), "u", 0, nil)
	assert.True(t, w.mayWait(now.Add(2*waitingReadEvery), "u", read), "the server counts none, and none was handed back while it was asked")

	// A read that failed leaves the count standing, and is tried again.
	assert.True(t, w.mayWait(now.Add(3*waitingReadEvery), "u", read))
	require.True(t, readStarted())
	w.read(now.Add(3*waitingReadEvery), "u", 0, errors.New("no answer"))
	assert.False(t, w.mayWait(now.Add(3*waitingReadEvery), "u", read), "two handed back since the last answer: at the limit")
	assert.False(t, w.mayWait(now.Add(4*waitingReadEvery), "u", read))
	require.True(t, readStarted(), "a failed read is tried again after waitingReadEvery")

	// A count from before a quiet spell stands until a read answers: the
	// rows handed back then may still be waiting out their delay, so no new
	// allowance is given on the strength of the silence.
	w.read(now.Add(4*waitingReadEvery), "u", 2, nil)
	later := now.Add(4*waitingReadEvery + time.Hour)
	assert.False(t, w.mayWait(later, "u", read), "the old count stands")
	require.True(t, readStarted(), "and is read again")
	w.read(later, "u", 0, nil)
	assert.True(t, w.mayWait(later, "u", read), "the fresh one says the unit has room")
}

// A deferred row handed back again waits the delay asked for, doubled for
// each delivery it has had, up to deferredMaxDelay, and never less than it
// was asked to.
func TestDeferredDelay(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 2*time.Second, deferredDelay(2*time.Second, 0))
	assert.Equal(t, 2*time.Second, deferredDelay(2*time.Second, 1))
	assert.Equal(t, 4*time.Second, deferredDelay(2*time.Second, 2))
	assert.Equal(t, 32*time.Second, deferredDelay(2*time.Second, 5))
	assert.Equal(t, deferredMaxDelay, deferredDelay(2*time.Second, 20))
	assert.Equal(t, deferredMaxDelay, deferredDelay(2*time.Second, 1<<40), "however many deliveries")
	assert.Equal(t, 2*deferredMaxDelay, deferredDelay(2*deferredMaxDelay, 3), "a longer delay asked for is kept")
}

// A shard's deferred subject is its own with the shard token marked, so the
// shard durable's filter does not cover it, its deferred durable's does, and
// the topic it names is the same.
func TestNATSDeferredSubject(t *testing.T) {
	t.Parallel()
	got, ok := natsDeferredSubject("wh", "wh.ingest.2.5.acme.events.eu")
	require.True(t, ok)
	assert.Equal(t, "wh.ingest.2.d5.acme.events.eu", got)
	assert.Equal(t, "wh.ingest.2.d5.>", natsDeferredFilter("wh", 2, 5))
	assert.Equal(t, "wh-ingest-deferred-5", natsDeferredDurable("wh-ingest", 5))
	_, isShard := parseShardDurable("wh-ingest", natsDeferredDurable("wh-ingest", 5))
	assert.False(t, isShard, "a deferred durable is not taken for a shard's")

	key, ok := natsTopicKey("wh", got)
	require.True(t, ok)
	want, ok := natsTopicKey("wh", "wh.ingest.2.5.acme.events.eu")
	require.True(t, ok)
	assert.Equal(t, want, key)

	for _, subj := range []string{"wh.ingest.2.d5.acme.events", "wh.ingest.2.5", "wh.ingest.2", "wh.dlq.acme.events", "other.ingest.2.5.acme.events", "wh.ingest.2.x.acme.events"} {
		_, ok := natsDeferredSubject("wh", subj)
		assert.False(t, ok, subj)
	}
}

// A unit's MaxHeld is split between its own part and its deferred part: a
// sixty-fourth for the deferred one, half each while the deferred rows drain.
// A drain is asked for by the deferred part at its floor, started by the
// unit's own part once it holds no more than half, and ended by the deferred
// part when a fetch brings nothing and it holds none.
func TestConsumerPart_SplitsItsUnitsHeldRows(t *testing.T) {
	t.Parallel()
	unit := func(maxHeld int) (own, deferred *consumerPart) {
		split := &unitSplit{}
		part := func(isDeferred bool) *consumerPart {
			return &consumerPart{deferred: isDeferred, split: split, share: 1 << 20, maxHeld: func() int { return maxHeld }, wake: make(chan struct{}, 1)}
		}
		own, deferred = part(false), part(true)
		own.sibling, deferred.sibling = deferred, own
		return own, deferred
	}
	rooms := func(own, deferred *consumerPart) (int, int) {
		return own.room() + own.held, deferred.room() + deferred.held
	}

	const m = 640
	own, deferred := unit(m)
	ownCap, deferredCap := rooms(own, deferred)
	assert.Equal(t, m-m/deferredHeldFloor, ownCap, "nothing deferred: all but the floor")
	assert.Equal(t, m/deferredHeldFloor, deferredCap)

	// The deferred part at its floor asks for a drain, which waits while the
	// unit's own part holds more than half.
	deferred.held, own.held = m/deferredHeldFloor, m/2+1
	ownCap, deferredCap = rooms(own, deferred)
	assert.True(t, deferred.split.wanted.Load())
	assert.False(t, deferred.split.draining.Load())
	assert.Equal(t, m-m/deferredHeldFloor, ownCap)
	assert.Equal(t, m/deferredHeldFloor, deferredCap)

	// At half, the unit's own part starts it, at its own next fetch.
	own.held = m / 2
	_ = deferred.room()
	assert.False(t, deferred.split.draining.Load(), "the deferred part does not start a drain")
	ownCap, deferredCap = rooms(own, deferred)
	assert.True(t, deferred.split.draining.Load())
	assert.Equal(t, m/2, ownCap)
	assert.Equal(t, m/2, deferredCap)
	select {
	case <-deferred.wake:
	default:
		assert.Fail(t, "the deferred part is told of its room")
	}

	// It lasts while the deferred part holds a row, or its last fetch
	// brought one.
	deferred.held, deferred.fetchedNone = 1, true
	_, deferredCap = rooms(own, deferred)
	assert.Equal(t, m/2, deferredCap, "a row still held")
	deferred.held, deferred.fetchedNone = 0, false
	_, deferredCap = rooms(own, deferred)
	assert.Equal(t, m/2, deferredCap, "the last fetch brought rows")
	_ = own.room()
	assert.True(t, deferred.split.draining.Load(), "the unit's own part does not end a drain")

	// A fetch that brings nothing, with none held, ends it.
	deferred.fetchedNone = true
	_ = deferred.room()
	ownCap, deferredCap = rooms(own, deferred)
	assert.False(t, deferred.split.draining.Load())
	assert.False(t, deferred.split.wanted.Load())
	assert.Equal(t, m-m/deferredHeldFloor, ownCap, "the unit's own rows have their room back")
	assert.Equal(t, m/deferredHeldFloor, deferredCap)
	select {
	case <-own.wake:
	default:
		assert.Fail(t, "the unit's own part is told of its room")
	}

	// A MaxHeld under the floor's divisor: the deferred part still has a
	// row, one past it, and a drain still halves it.
	own, deferred = unit(4)
	ownCap, deferredCap = rooms(own, deferred)
	assert.Equal(t, 4, ownCap)
	assert.Equal(t, 1, deferredCap)
	deferred.held = 1
	_ = deferred.room()
	ownCap, deferredCap = rooms(own, deferred)
	assert.Equal(t, 2, ownCap)
	assert.Equal(t, 2, deferredCap)

	// A unit of one part has all of it.
	alone := &consumerPart{share: 1 << 20, maxHeld: func() int { return m }, wake: make(chan struct{}, 1)}
	assert.Equal(t, m, alone.room())
}
