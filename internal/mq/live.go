package mq

import (
	"context"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// The live feed, the same on both brokers. An ingest stream is a work queue,
// which refuses a second consumer on its subjects, so the events are not read
// from it: the stream republishes every row it stores to a plain subject no
// stream holds, and each process that relays events subscribes to that
// subject. A row reaches the feed once, when the queue has stored it, in the
// order the queue stored it, with the headers its publisher set. A row the
// external broker stores a second time, to move it to the end of its
// partition (putback.go), is republished again and dropped here: it was
// delivered when it was first stored.

// The headers the server sets on a republished row: the stream that stored
// it, and its sequence there.
const (
	republishedStream   = "Nats-Stream"
	republishedSequence = "Nats-Sequence"
)

// liveFeed is one subscription to a republish subject. A plain subscription
// has no redelivery, so the feed watches for rows it was not sent: every
// stream's rows carry its sequence, which rises by one a row, a connection
// that was lost may have missed any number, and the client drops the rows a
// subscription falling behind has no room for, which it counts. Whichever it
// is, lost is called before a later row is delivered.
type liveFeed struct {
	// deliver hands one republished row to the subscriber.
	deliver func(m *nats.Msg)
	lost    func()
	// connected reports whether the broker's connection is up: a row
	// delivered while it is down was received before it went.
	connected func() bool
	// dropped is how many rows the client has dropped from m's subscription
	// so far, for want of room; ok is false when it cannot say.
	dropped func(m *nats.Msg) (n int, ok bool)

	// mu makes a call to lost finish before the next row is delivered.
	mu sync.Mutex
	// last is the sequence of each stream's last row delivered.
	last map[string]uint64
	// drops is the client's count of dropped rows at the last row delivered.
	drops int
	// gap is set while rows may have been skipped, by a lost connection, a
	// break in a stream's sequence or a row the client dropped, and lost has
	// not been called for it.
	gap bool
}

func newLiveFeed(deliver func(m *nats.Msg), lost func(), connected func() bool) *liveFeed {
	return &liveFeed{deliver: deliver, lost: lost, connected: connected, dropped: subscriptionDrops, last: map[string]uint64{}}
}

// subscriptionDrops reads the client's count of the rows it dropped from the
// subscription m arrived on.
func subscriptionDrops(m *nats.Msg) (n int, ok bool) {
	if m.Sub == nil {
		return 0, false
	}
	n, err := m.Sub.Dropped()
	return n, err == nil
}

// receive is the subscription's handler: it delivers m, after reporting any
// row skipped ahead of it. A message that is not a republished row was not
// stored by the queue, and is dropped.
func (f *liveFeed) receive(m *nats.Msg) {
	stream := m.Header.Get(republishedStream)
	seq, err := strconv.ParseUint(m.Header.Get(republishedSequence), 10, 64)
	if stream == "" || err != nil {
		slog.Debug("mq: dropped a message on the live subject that no ingest stream republished", "component", "nats", "subject", m.Subject)
		return
	}
	f.mu.Lock()
	if last, seen := f.last[stream]; seen && seq != last+1 {
		f.gap = true
	}
	// The sequence shows no drop on a stream not seen yet, or seen last
	// before a report: the client's own count does. A dropped row was stored
	// before it was counted, so a reader sent back now replays it.
	if n, ok := f.dropped(m); ok && n != f.drops {
		f.drops = n
		f.gap = true
	}
	// Not while the connection is down: a reader sent back to the replay then
	// would find no broker. The reconnect reports it.
	if f.gap && f.connected() {
		f.report()
	}
	f.last[stream] = seq
	f.mu.Unlock()
	// A row put back on its partition, which alone on an ingest stream says
	// when it was accepted: counted above, so it leaves no gap, and not an
	// event.
	if m.Header.Get(acceptedHeader) != "" {
		return
	}
	f.deliver(m)
}

// report calls lost for everything skipped so far. Every reader there was is
// sent back to the replay, so no stream's earlier sequence means anything to
// the ones that come after. Under mu.
func (f *liveFeed) report() {
	f.gap = false
	clear(f.last)
	f.lost()
}

// disconnected notes that the connection is gone: whatever the queues store
// until it is back never reaches this subscription.
func (f *liveFeed) disconnected() {
	f.mu.Lock()
	f.gap = true
	f.mu.Unlock()
}

// reconnected reports the rows a lost connection skipped as soon as it is
// back, rather than at the next row, which a quiet table's readers could wait
// on for long. Not before: a reader sent back to the replay while the broker
// cannot be reached would find none.
func (f *liveFeed) reconnected() {
	f.mu.Lock()
	if f.gap {
		f.report()
	}
	f.mu.Unlock()
}

// subscribeTimeout bounds the round trip that puts a live subscription in
// place on the server.
const subscribeTimeout = 5 * time.Second

// subscribeLive subscribes feed to subject on nc until ctx is done or stop is
// called, either of which closes stopped. The rows arrive one at a time, on
// the client's delivery goroutine.
func subscribeLive(ctx context.Context, nc *nats.Conn, subject string, feed *liveFeed) (stop func(), stopped <-chan struct{}, err error) {
	sub, err := nc.Subscribe(subject, func(m *nats.Msg) {
		defer observability.Crash("mq_delivery")
		feed.receive(m)
	})
	if err != nil {
		return nil, nil, err
	}
	// Answered once the server holds the subscription, so a row stored after
	// this returns is delivered.
	if err := nc.FlushTimeout(subscribeTimeout); err != nil {
		_ = sub.Unsubscribe()
		return nil, nil, err
	}
	done := make(chan struct{})
	var once sync.Once
	stop = func() {
		once.Do(func() {
			_ = sub.Unsubscribe()
			close(done)
		})
	}
	go func() {
		defer observability.Crash("mq_live")
		select {
		case <-ctx.Done():
		case <-done:
		}
		stop()
	}()
	return stop, done, nil
}
