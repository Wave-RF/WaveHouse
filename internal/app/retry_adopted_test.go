package app

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

type adoptedRetrier struct {
	match func(mq.Topic) bool
}

func (r *adoptedRetrier) RetryNow(match func(mq.Topic) bool) int {
	r.match = match
	return 2
}

// A reload asks the queue for the waiting rows of the tenants it adopted,
// and of no other; a queue that cannot, or a reload that adopted none, asks
// for nothing.
func TestRetryAdopted(t *testing.T) {
	t.Parallel()
	r := &adoptedRetrier{}
	assert.Zero(t, retryAdopted(r, nil))
	assert.Nil(t, r.match, "nothing adopted")
	assert.Zero(t, retryAdopted(struct{}{}, []tenant.ID{"acme"}), "a queue with no retrier")

	assert.Equal(t, 2, retryAdopted(r, []tenant.ID{"acme", "globex"}))
	require.NotNil(t, r.match)
	assert.True(t, r.match(mq.Topic{Tenant: "acme", Table: "events"}))
	assert.True(t, r.match(mq.Topic{Tenant: "globex", Table: "orders"}))
	assert.False(t, r.match(mq.Topic{Tenant: "initech", Table: "events"}))
}
