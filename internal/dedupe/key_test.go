package dedupe_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/stretchr/testify/assert"
)

// The idempotency key is 32 hex characters, stable for one tenant, table and
// id, and different when any of the three differs — ids too long to store
// verbatim included.
func TestIdempotencyKey(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", dedupe.MaxIDBytes+1)
	base := dedupe.IdempotencyKey("acme", dedupe.Key{Table: "clicks", ID: "e1"})
	assert.Regexp(t, `^[0-9a-f]{32}$`, base)
	assert.Equal(t, base, dedupe.IdempotencyKey("acme", dedupe.Key{Table: "clicks", ID: "e1"}))

	others := []string{
		dedupe.IdempotencyKey("globex", dedupe.Key{Table: "clicks", ID: "e1"}),
		dedupe.IdempotencyKey("acme", dedupe.Key{Table: "views", ID: "e1"}),
		dedupe.IdempotencyKey("acme", dedupe.Key{Table: "clicks", ID: "e2"}),
		dedupe.IdempotencyKey("acme", dedupe.Key{Table: "clicks", ID: long}),
		dedupe.IdempotencyKey("acme", dedupe.Key{Table: "clicks", ID: long + "y"}),
	}
	seen := map[string]bool{base: true}
	for _, k := range others {
		assert.False(t, seen[k], "collision: %s", k)
		seen[k] = true
	}
}

// ShardOf is routed on by the queue and by the store, in every process, so
// its values are pinned: a table that moved would leave what the store
// remembers of its ids behind.
func TestShardOf(t *testing.T) {
	t.Parallel()
	for _, n := range []int{-1, 0, 1} {
		assert.Zero(t, dedupe.ShardOf("acme", "clicks", n))
	}
	got := map[string]int{}
	for _, table := range []string{"clicks", "views", "db.t", ""} {
		got[table] = dedupe.ShardOf("acme", table, 32)
	}
	assert.Equal(t, map[string]int{"clicks": 19, "views": 4, "db.t": 24, "": 16}, got)
	assert.NotEqual(t, dedupe.ShardOf("acme", "clicks", 32), dedupe.ShardOf("globex", "clicks", 32), "the tenant is part of the key")

	// Growing the count moves a table only into the new shard.
	for i := range 200 {
		table := "t" + strconv.Itoa(i)
		if before, after := dedupe.ShardOf("acme", table, 8), dedupe.ShardOf("acme", table, 9); after != before {
			assert.Equal(t, 8, after, table)
		}
	}
}
