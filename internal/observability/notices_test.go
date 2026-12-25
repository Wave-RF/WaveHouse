package observability

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNotices_OnePerKeyPerMinute(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var n Notices
		assert.True(t, n.Due("a"))
		assert.False(t, n.Due("a"))
		assert.True(t, n.Due("b"), "keys are independent")
		time.Sleep(time.Minute - time.Nanosecond)
		assert.False(t, n.Due("a"), "a refused line does not restart the minute, and neither ends it early")
		time.Sleep(time.Nanosecond)
		assert.True(t, n.Due("a"))
		assert.False(t, n.Due("a"))
	})
}
