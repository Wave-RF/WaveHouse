package mq

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// A partition's bytes are shared out by each subject's messages times its
// mean size, so a tenant with few wide rows is charged for them and one with
// many narrow rows is not; the shares add up to the partition's bytes.
func TestShareBytes(t *testing.T) {
	t.Parallel()
	owner := func(subj string) (tenant.ID, bool) {
		switch subj[0] {
		case 'w':
			return "wide", true
		case 'n':
			return "narrow", true
		case 'u':
			return "unknown", true
		}
		return "", false
	}
	sizes := map[string]int64{"w1": 9000, "n1": 100, "n2": 100}
	size := func(subj string) int64 { return sizes[subj] }

	// 10 rows of 9,000 bytes against 1,000 of 100: 90,000 and 100,000.
	got := shareBytes(190_000, 1010, map[string]uint64{"w1": 10, "n1": 600, "n2": 400}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"wide": 90_000, "narrow": 100_000}, got)

	// The stream's real bytes are what is shared, whatever the sizes say:
	// the server stores more than the payloads.
	got = shareBytes(380_000, 1010, map[string]uint64{"w1": 10, "n1": 600, "n2": 400}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"wide": 180_000, "narrow": 200_000}, got)

	// A subject this process has published nothing to counts at the
	// partition's mean, and one that is no tenant's topic at nothing.
	got = shareBytes(2000, 20, map[string]uint64{"u1": 10, "n1": 10, "x": 5}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"unknown": 1000, "narrow": 1000}, got)

	assert.Empty(t, shareBytes(0, 0, nil, size, owner), "an empty partition is nobody's")
	assert.Empty(t, shareBytes(100, 1, map[string]uint64{"x": 1}, size, owner))
}

// A topic's mean size follows what is published to it.
func TestTenantBudgets_MeanSize(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	assert.Zero(t, b.meanSize("acme.t"))
	b.noteSize("acme.t", 800)
	assert.Equal(t, int64(800), b.meanSize("acme.t"), "the first publish is the mean")
	for range 64 {
		b.noteSize("acme.t", 1600)
	}
	assert.InDelta(t, 1600, b.meanSize("acme.t"), 16)
	assert.Zero(t, b.meanSize("acme.other"))
}

// A tenant is refused past its budget wherever it publishes, and past an even
// share of a nearly full partition in that partition only, whatever its
// budget. Its neighbours, and a partition with room, are not.
func TestBudgetReading_OverBudget(t *testing.T) {
	t.Parallel()
	r := &budgetReading{
		waiting: map[tenant.ID]int64{"big": 900, "small": 50, "spread": 300},
		partitions: map[string]partitionReading{
			"P0": {bytes: 850, limit: 1000, tenants: map[tenant.ID]int64{"big": 700, "small": 50, "spread": 100}},
			"P1": {bytes: 400, limit: 1000, tenants: map[tenant.ID]int64{"big": 200, "spread": 200}},
			"P2": {bytes: 900, limit: 0, tenants: map[tenant.ID]int64{"spread": 900}},
		},
	}
	const none = 0
	// Over its budget: refused in every partition.
	for _, p := range []string{"P0", "P1", "P2"} {
		err := r.overBudget("big", 800, p)
		require.ErrorIs(t, err, ErrQueueFull, p)
		assert.ErrorContains(t, err, "mq.max_bytes_gb")
	}
	require.NoError(t, r.overBudget("small", 800, "P0"))

	// A budget the partition is smaller than: at 85% full, the tenant with
	// more than a third of it is refused there, and its neighbours are not.
	err := r.overBudget("big", 1<<40, "P0")
	require.ErrorIs(t, err, ErrQueueFull)
	assert.ErrorContains(t, err, "even share")
	require.NoError(t, r.overBudget("small", 1<<40, "P0"))
	require.NoError(t, r.overBudget("spread", none, "P0"))
	require.NoError(t, r.overBudget("new", none, "P0"), "a tenant with nothing in it yet")
	// The same tenant where there is room, and in a partition with no limit.
	require.NoError(t, r.overBudget("big", 1<<40, "P1"))
	require.NoError(t, r.overBudget("spread", none, "P2"))

	// A partition's only tenant holds exactly its share: the server's own
	// limit is what refuses it, and nobody else is there to protect.
	alone := &budgetReading{partitions: map[string]partitionReading{"P0": {bytes: 990, limit: 1000, tenants: map[tenant.ID]int64{"big": 990}}}}
	require.NoError(t, alone.overBudget("big", none, "P0"))

	var absent *budgetReading
	require.NoError(t, absent.overBudget("big", 1, "P0"), "no reading refuses nothing")
}

// A reading is acted on for a few intervals and no longer: a tenant is not
// kept refused on what the partitions held before reading them began to fail.
func TestTenantBudgets_AStaleReadingIsNotActedOn(t *testing.T) {
	t.Parallel()
	b := &tenantBudgets{every: time.Second}
	now := time.Now()
	assert.Nil(t, b.current(now), "before the first reading")
	b.reading.Store(&budgetReading{at: now, waiting: map[tenant.ID]int64{"acme": 10}})
	require.NotNil(t, b.current(now.Add(budgetStaleAfter*time.Second)))
	require.Error(t, b.current(now.Add(time.Second)).overBudget("acme", 5, "P0"))
	stale := b.current(now.Add(budgetStaleAfter*time.Second + time.Millisecond))
	assert.Nil(t, stale)
	require.NoError(t, stale.overBudget("acme", 5, "P0"))
}

// The log says when a tenant starts being refused and why, once, and when it
// no longer is.
func TestExternalNATS_ReportBudgets(t *testing.T) { //nolint:paralleltest // captures the default logger
	logs := logtest.Capture(t, slog.LevelInfo)
	e := &ExternalNATS{}
	e.budgets.Store(tenant.ID("big"), int64(800))
	e.budgets.Store(tenant.ID("small"), int64(800))
	over := &budgetReading{
		waiting: map[tenant.ID]int64{"big": 900, "small": 50, "hog": 700},
		partitions: map[string]partitionReading{
			"P0": {bytes: 850, limit: 1000, tenants: map[tenant.ID]int64{"hog": 700, "small": 50, "big": 100}},
		},
	}
	e.reportBudgets(over)
	e.reportBudgets(over)
	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "over its mq.max_bytes_gb"), "said once: %s", out)
	assert.Equal(t, 1, strings.Count(out, "over an even share of nearly full partition P0"), out)
	assert.NotContains(t, out, `"tenant":"small"`)
	assert.NotContains(t, out, "no longer refused")

	e.reportBudgets(&budgetReading{waiting: map[tenant.ID]int64{"big": 100, "small": 50}})
	out = logs.String()
	assert.Equal(t, 2, strings.Count(out, "no longer refused"), out)
}
