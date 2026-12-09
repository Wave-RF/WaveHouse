// How long a row a shard hands back waits for its next delivery (#702).

package mq

import "time"

// redeliveryMaxDelay is the longest a row handed back with a shorter delay
// waits for its next delivery, before the spread: also about the longest
// such a row waits after its ClickHouse is back.
const redeliveryMaxDelay = 5 * time.Minute

// redeliveryDelay is how long a row of a shard durable waits for its next
// delivery when the worker hands it back asking for d, the row having been
// delivered deliveries times.
//
// A shard durable has no max_ack_pending (nats_topology.go), so the rows one
// tenant's ClickHouse refuses wait out their retries under it without
// stopping the shard's other tables. They are delivered again when their
// delay is out, though, and a row delivered again comes ahead of the rows not
// yet delivered: an outage's backlog coming due every few seconds, or all at
// once, would hold the other tables' rows up for as long as it takes to hand
// it back again. So the delay asked for is doubled for each delivery the row
// has had after its first, up to redeliveryMaxDelay (a longer one asked for
// is kept), and then lengthened by a share of itself, spread (0 to 1, random
// for each row), so the rows handed back together do not come due together:
// at most twice redeliveryMaxDelay, or twice a longer delay asked for.
//
// A row handed back with no delay is delivered again at once.
func redeliveryDelay(d time.Duration, deliveries uint64, spread float64) time.Duration {
	if d <= 0 {
		return d
	}
	if d < redeliveryMaxDelay {
		for i := uint64(1); i < deliveries && d < redeliveryMaxDelay; i++ {
			d *= 2
		}
		d = min(d, redeliveryMaxDelay)
	}
	return d + time.Duration(spread*float64(d))
}
