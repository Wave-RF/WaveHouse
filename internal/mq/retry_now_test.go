package mq

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAckTail(t *testing.T) {
	t.Parallel()
	prefix, tail, ok := ackTail("$JS.ACK.WH_INGEST_2.wh-ingest-0.1.7.9.1796849462866526238.4999")
	require.True(t, ok)
	assert.Equal(t, "$JS.ACK.WH_INGEST_2.wh-ingest-0.", prefix)
	assert.Equal(t, "1.7.9.1796849462866526238.4999", tail)
	// With a domain and an account hash ahead of the stream, and a token a
	// later server appended: the delivery count stays in the tail, so a
	// row's deliveries share one prefix.
	for _, extra := range []string{"", ".x", ".x.y"} {
		prefix, tail, ok = ackTail("$JS.ACK.hub.acc.WH_INGEST_2.wh-ingest-0.1.7.9.1796849462866526238.4999" + extra)
		require.True(t, ok)
		assert.Equal(t, "$JS.ACK.hub.acc.WH_INGEST_2.wh-ingest-0.", prefix)
		assert.Equal(t, "1.7.9.1796849462866526238.4999"+extra, tail)
	}
	for _, not := range []string{"no.dots", "$JS.ACK.S.c.1.7.9.5", "$JS.ACK.d.S.c.1.7.9.5.0"} {
		_, _, ok = ackTail(not)
		assert.False(t, ok, not)
	}
}

func reply(seq uint64) string {
	return "$JS.ACK.S.c.1." + strconv.FormatUint(seq, 10) + ".1.5.0"
}

// The rows handed back are asked for by topic, once each, a chunk at a
// time; a row delivered again meanwhile, or whose unit is no longer this
// process's, is not.
func TestWaitingRows(t *testing.T) {
	t.Parallel()
	acme := Topic{Tenant: "acme", Table: "events"}.key()
	globex := Topic{Tenant: "globex", Table: "events"}.key()
	isAcme := func(tp Topic) bool { return tp.Tenant == "acme" }
	var w waitingRows
	a, b := &consumerPart{}, &consumerPart{}

	rows, start := w.ask(isAcme)
	assert.Zero(t, rows)
	assert.False(t, start, "nothing waiting: no sender")

	for seq := uint64(1); seq <= 5; seq++ {
		w.handedBack(a, acme, seq, reply(seq))
	}
	w.handedBack(a, acme, 5, reply(5)) // handed back twice: one row
	w.handedBack(b, acme, 1, reply(1)) // another unit's row of the same sequence
	w.handedBack(a, globex, 9, reply(9))
	w.handedBack(a, acme, 6, "no.dots") // not an ack subject: not remembered
	assert.Equal(t, 7, w.n)

	w.delivered(a, acme, 2) // its delay ran out
	w.delivered(a, acme, 77)
	assert.Equal(t, 6, w.n)

	rows, start = w.ask(isAcme)
	assert.Equal(t, 5, rows)
	assert.True(t, start)
	rows, start = w.ask(isAcme)
	assert.Zero(t, rows, "asked for once")
	assert.False(t, start)

	w.delivered(a, acme, 3) // delivered between the asking and the sending
	w.handedBack(a, acme, 4, reply(4))
	assert.Equal(t, 5, w.n, "handed back again after the asking: waits again")

	first := w.next(2)
	assert.Len(t, first, 2)
	rest := w.next(10)
	assert.ElementsMatch(t, []string{reply(1), reply(5), reply(1)}, append(first, rest...), "a's 1 and 5 and b's 1")
	assert.Empty(t, w.next(10))
	assert.False(t, w.running, "the sender ends with nothing left")
	assert.Equal(t, 2, w.n, "acme's row 4 and globex's wait on")

	// A sender is started again for a later asking.
	rows, start = w.ask(func(Topic) bool { return true })
	assert.Equal(t, 2, rows)
	assert.True(t, start)
	w.forget(a, false) // a's pin went elsewhere
	assert.Empty(t, w.next(10))
	assert.Zero(t, w.n)
	assert.Empty(t, w.byTopic)

	w.handedBack(a, acme, 8, reply(8))
	assert.Equal(t, 1, w.n, "pinned again: its rows are remembered again")
	w.forget(a, true)
	w.handedBack(a, acme, 9, reply(9))
	assert.Zero(t, w.n, "ended: none taken")
}

func TestWaitingRows_RemembersNoMoreThanItsMax(t *testing.T) {
	t.Parallel()
	var w waitingRows
	part := &consumerPart{}
	key := Topic{Tenant: "acme", Table: "events"}.key()
	w.n = waitingRowsMax - 1
	w.handedBack(part, key, 1, reply(1))
	w.handedBack(part, key, 2, reply(2))
	assert.Equal(t, waitingRowsMax, w.n)
	rows, _ := w.ask(func(Topic) bool { return true })
	assert.Equal(t, 1, rows)
}
