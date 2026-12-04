package mq

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fetchedRow is a fetched message with no headers; nothing else of it is
// read before the handler has it.
type fetchedRow struct{ jetstream.Msg }

func (fetchedRow) Headers() nats.Header { return nil }

// A fetched row's ack wait is running while it waits in the unit's queue for
// the handler, which a busy handler can make long. The time it carries to the
// worker is its fetch, not its turn: the worker's flush deadline counts from
// it.
func TestConsumerPart_ARowKeepsTheTimeItWasFetched(t *testing.T) {
	t.Parallel()
	p := &consumerPart{ready: make(chan struct{}, 1)}
	before := time.Now()
	p.enqueue(fetchedRow{})
	fetched := time.Now()
	time.Sleep(30 * time.Millisecond) // the handler is busy with an earlier row

	f, ok := p.next()
	require.True(t, ok)
	assert.False(t, f.at.Before(before))
	assert.False(t, f.at.After(fetched), "stamped at the fetch, not when its turn came %s later", time.Since(fetched))
}
