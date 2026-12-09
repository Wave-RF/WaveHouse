package mq

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// A row handed back waits the delay asked for, doubled for each delivery it
// has had after its first, up to redeliveryMaxDelay, and lengthened by a
// share of itself so rows handed back together come due apart; never less
// than it was asked to.
func TestRedeliveryDelay(t *testing.T) {
	t.Parallel()
	const s = 2 * time.Second
	assert.Equal(t, s, redeliveryDelay(s, 0, 0), "a delivery count not known")
	assert.Equal(t, s, redeliveryDelay(s, 1, 0), "the first delivery: the delay asked for")
	assert.Equal(t, 2*s, redeliveryDelay(s, 2, 0))
	assert.Equal(t, 16*s, redeliveryDelay(s, 5, 0))
	assert.Equal(t, redeliveryMaxDelay, redeliveryDelay(s, 20, 0))
	assert.Equal(t, redeliveryMaxDelay, redeliveryDelay(s, 1<<40, 0), "however many deliveries")
	assert.Equal(t, 2*redeliveryMaxDelay, redeliveryDelay(2*redeliveryMaxDelay, 3, 0), "a longer delay asked for is kept")

	assert.Equal(t, s+s/2, redeliveryDelay(s, 1, 0.5), "lengthened by the spread's share")
	assert.Equal(t, 3*s, redeliveryDelay(s, 2, 0.5))
	assert.Equal(t, redeliveryMaxDelay+redeliveryMaxDelay/2, redeliveryDelay(s, 20, 0.5), "past the cap too")

	assert.Zero(t, redeliveryDelay(0, 9, 0.9), "no delay asked for: delivered again at once")
	assert.Equal(t, -time.Second, redeliveryDelay(-time.Second, 9, 0.9))
}
