package mq

import (
	"testing"

	"github.com/stretchr/testify/assert"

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
	got := map[tenant.ID]int64{}
	shareBytes(got, 190_000, 1010, map[string]uint64{"w1": 10, "n1": 600, "n2": 400}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"wide": 90_000, "narrow": 100_000}, got)

	// The stream's real bytes are what is shared, whatever the sizes say:
	// the server stores more than the payloads.
	got = map[tenant.ID]int64{}
	shareBytes(got, 380_000, 1010, map[string]uint64{"w1": 10, "n1": 600, "n2": 400}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"wide": 180_000, "narrow": 200_000}, got)

	// A subject this process has published nothing to counts at the
	// partition's mean, and one that is no tenant's topic at nothing.
	got = map[tenant.ID]int64{}
	shareBytes(got, 2000, 20, map[string]uint64{"u1": 10, "n1": 10, "x": 5}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"unknown": 1000, "narrow": 1000}, got)

	// Readings add up across partitions, and an empty one adds nothing.
	shareBytes(got, 500, 5, map[string]uint64{"n2": 5}, size, owner)
	shareBytes(got, 0, 0, nil, size, owner)
	shareBytes(got, 100, 1, map[string]uint64{"x": 1}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"unknown": 1000, "narrow": 1500}, got)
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
