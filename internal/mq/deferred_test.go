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
	assert.True(t, none.mayWait(now, "u", read), "no limit: every row may wait")
	assert.Empty(t, reads, "and nothing is read")

	w := waitingRows{limit: 2}
	assert.True(t, w.mayWait(now, "u", read))
	require.True(t, readStarted(), "the first row handed back starts a read")
	assert.True(t, w.mayWait(now, "u", read))
	assert.False(t, w.mayWait(now, "u", read), "the third is past the limit")
	assert.Empty(t, reads, "one read at a time")

	w.read(now, "u", 0, nil)
	assert.True(t, w.mayWait(now.Add(time.Millisecond), "u", read), "the server counts none: the rows handed back before the read are in its answer")
	assert.Empty(t, reads, "the answer is fresh for waitingReadEvery")
	assert.True(t, w.mayWait(now.Add(waitingReadEvery), "u", read))
	require.True(t, readStarted(), "then it is read again")
	assert.False(t, w.mayWait(now.Add(waitingReadEvery), "u", read))

	w.read(now.Add(waitingReadEvery), "u", 2, nil)
	assert.False(t, w.mayWait(now.Add(waitingReadEvery), "u", read), "the server counts the limit already, rows another process handed back among them")

	// A read that failed leaves the count standing, and is tried again.
	w.read(now.Add(waitingReadEvery), "u", 1, nil)
	assert.True(t, w.mayWait(now.Add(2*waitingReadEvery), "u", read))
	require.True(t, readStarted())
	w.read(now.Add(2*waitingReadEvery), "u", 0, errors.New("no answer"))
	assert.False(t, w.mayWait(now.Add(2*waitingReadEvery), "u", read), "one counted and one handed back since: at the limit")
	assert.False(t, w.mayWait(now.Add(3*waitingReadEvery), "u", read))
	require.True(t, readStarted(), "a failed read is tried again after waitingReadEvery")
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
