package mq

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// stalledJetStream is a JetStream whose publishes do not return until
// release is closed: a client writing to a socket that has stalled.
type stalledJetStream struct {
	jetstream.JetStream
	entered chan struct{}
	release chan struct{}
}

func (s stalledJetStream) PublishMsgAsync(*nats.Msg, ...jetstream.PublishOpt) (jetstream.PubAckFuture, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return nil, nats.ErrConnectionClosed
}

// A batch's acks wait for its history write, and the worker's flush margin
// counts on that wait's bound. Handing a row to the client can itself block,
// for as long as the client's flusher timeout when the socket has stalled, so
// the bound has to hold for the whole call, not only for the wait on the
// history's answers.
func TestHistoryWriter_RecordReturnsWithinItsTimeoutWhateverThePublishDoes(t *testing.T) {
	t.Parallel()
	js := stalledJetStream{entered: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(js.release) })
	const timeout = 200 * time.Millisecond
	h := historyWriter{js: js, timeout: timeout}
	topic := Topic{Tenant: tenant.Default, Table: "events"}
	msgs := []*Message{
		NewMessage(context.Background(), topic, []byte(`{"id":1}`), time.Time{}, nil, nil, nil),
		NewMessage(context.Background(), topic, []byte(`{"id":2}`), time.Time{}, nil, nil, nil),
	}

	start := time.Now()
	err := h.record(context.Background(), msgs, func(*Message) (string, bool) { return "wh.hist.0.events", true })
	took := time.Since(start)

	select {
	case <-js.entered:
	default:
		t.Fatal("the publish was never reached")
	}
	require.ErrorIs(t, err, ErrUnavailable)
	assert.ErrorContains(t, err, "2 of 2 rows not recorded", "nothing says which rows were stored")
	assert.GreaterOrEqual(t, took, timeout, "it gives the history its whole timeout")
	assert.Less(t, took, timeout+2*time.Second, "and returns then, with the publish still held")
}
