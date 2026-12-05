package mq

import (
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// A partition's bytes are shared out by each subject's messages times its
// mean size, so a tenant with few wide rows is charged for their size and
// one with many narrow rows is not charged as if they were wide.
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

	// Every size known, the stream's real bytes are what is shared: the
	// server stores more than was published.
	got = shareBytes(380_000, 1010, map[string]uint64{"w1": 10, "n1": 600, "n2": 400}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"wide": 180_000, "narrow": 200_000}, got)

	// A wide backlog this process has yet to learn the size of, beside a
	// tenant whose rows it knows to be small: the small rows are charged
	// what they are, and the rest is the unknown tenant's, not theirs. At
	// the partition's mean the narrow tenant would be charged most of it.
	got = shareBytes(740_000, 1010, map[string]uint64{"u1": 10, "n1": 1000}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"narrow": 100_000, "unknown": 640_000}, got)

	// Unknown subjects split what is left by their messages, and a subject
	// that is no tenant's topic is nobody's.
	got = shareBytes(3000, 30, map[string]uint64{"u1": 15, "u2": 5, "n1": 10, "x": 5}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"unknown": 2000, "narrow": 1000}, got)

	// Known sizes that already pass the stream's bytes: everything is
	// scaled, the unknown at the partition's mean.
	got = shareBytes(1000, 20, map[string]uint64{"n1": 10, "u1": 10}, size, owner)
	assert.Equal(t, map[tenant.ID]int64{"narrow": 666, "unknown": 333}, got)

	assert.Empty(t, shareBytes(0, 0, nil, size, owner), "an empty partition is nobody's")
	assert.Empty(t, shareBytes(100, 1, map[string]uint64{"x": 1}, size, owner))
}

// A topic's size is the mean of the rows this process has had stored on it:
// a few small rows after many wide ones move it only as far as they move
// what waits, so a tenant cannot shrink its charge, and with it grow its
// neighbours', by a burst of them.
func TestTenantBudgets_MeanSize(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	assert.Zero(t, b.meanSize("acme.t"))
	for range 100 {
		b.noteSize("acme.t", 0, 64_000)
	}
	assert.Equal(t, int64(64_000), b.meanSize("acme.t"))
	for range 25 {
		b.noteSize("acme.t", 0, 100)
	}
	assert.Equal(t, int64((100*64_000+25*100)/125), b.meanSize("acme.t"), "what the 125 rows hold together, over 125")
	assert.Zero(t, b.meanSize("acme.other"))
}

// A mean counts no more rows than its topic has waiting, so the rows already
// written age out of it: a table that wrote small rows all day and then has
// wide ones pile up is charged for the wide ones, not at the day's mean,
// which would leave its neighbour charged for the difference.
func TestTenantBudgets_ABusyTopicsMeanFollowsWhatWaits(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	for range 100_000 {
		b.noteSize("acme.t", 0, 200)
	}
	began := time.Now()
	b.trimSizes(map[string]uint64{"acme.t": 10}, began) // ten of them wait: the rest are written
	for range 90 {
		b.noteSize("acme.t", 0, 1<<20)
	}
	b.trimSizes(map[string]uint64{"acme.t": 100}, began)
	assert.InDelta(t, float64(90<<20+10*200)/100, float64(b.meanSize("acme.t")), 1, "the hundred rows that wait")

	// The backlog written down to its newest rows, the mean is theirs in
	// proportion, and a topic emptied starts afresh.
	b.trimSizes(map[string]uint64{"acme.t": 50}, began)
	assert.InDelta(t, float64(90<<20+10*200)/100, float64(b.meanSize("acme.t")), 1)
	b.trimSizes(map[string]uint64{}, time.Now().Add(time.Second))
	assert.Zero(t, b.meanSize("acme.t"))
}

// A topic this process has stored nothing on is sized by samples of the
// server's messages, weighed as the whole backlog: one small row stored
// after it moves the mean by one row's part, and does not replace it.
func TestTenantBudgets_SamplesStandForTheBacklog(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	assert.True(t, b.unfitted("acme.t", 99))
	assert.False(t, b.unfitted("acme.t", 0), "nothing waits, nothing to fit")
	b.fitSize("acme.t", 10, 0)
	assert.Zero(t, b.meanSize("acme.t"), "no sample, no size")
	b.fitSize("acme.t", 99, 0, 60_000, 68_000)
	assert.Equal(t, int64(64_000), b.meanSize("acme.t"), "the oldest and the newest")
	assert.False(t, b.unfitted("acme.t", 500), "fitted once")
	b.fitSize("acme.t", 500, 0, 7)
	assert.Equal(t, int64(64_000), b.meanSize("acme.t"))
	b.noteSize("acme.t", 0, 100)
	assert.Equal(t, int64((99*64_000+100)/100), b.meanSize("acme.t"), "a wide backlog is still charged as wide after one small row")
}

// The same when the process stores a row on the topic before it has read the
// partitions, as one just started does for a tenant that keeps publishing:
// its one small row does not stand for the wide backlog behind it, which the
// samples are mixed in for.
func TestTenantBudgets_AFewStoredRowsDoNotStandForABacklog(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	b.noteSize("acme.t", 0, 100)
	require.True(t, b.unfitted("acme.t", 11), "one row known of the eleven that wait")
	b.fitSize("acme.t", 11, 0, 64_000, 64_000)
	assert.Equal(t, int64((100+10*64_000)/11), b.meanSize("acme.t"))
	assert.False(t, b.unfitted("acme.t", 11))

	// A mean that already counts all that waits is not sampled.
	var all tenantBudgets
	for range 5 {
		all.noteSize("acme.t", 0, 200)
	}
	assert.False(t, all.unfitted("acme.t", 5))
	assert.True(t, all.unfitted("acme.t", 6))
}

// A row stored after a reading and noted before that reading's fit is not one
// of the waiting rows the reading counted: the samples stand for all of
// those, and the newer row is counted on top, at its own size.
func TestTenantBudgets_AFitKeepsRowsNewerThanItsReadingApart(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	// The reading found two rows of 64,000 bytes, up to sequence 650. Before
	// its fit, sequence 652 is stored and noted, at 100 bytes.
	b.noteSize("s", 652, 100)
	b.beginReading(map[string]uint64{"s": 2}, 650)
	require.True(t, b.unfitted("s", 2))
	b.fitSize("s", 2, 650, 64_000)
	assert.Equal(t, int64((2*64_000+100)/3), b.meanSize("s"), "three rows wait: the two the reading found, and the new one")
	// The older rows' own answers, coming late, are in the fit already.
	b.noteSize("s", 649, 64_000)
	b.noteSize("s", 650, 64_000)
	assert.Equal(t, int64((2*64_000+100)/3), b.meanSize("s"))

	// Many rows stored after the stream answered and noted before the answer
	// was taken in, more than a few: each is told from the two wide rows
	// the reading found, so the fit still runs, for those two.
	var burst tenantBudgets
	for seq := uint64(651); seq <= 668; seq++ {
		burst.noteSize("s", seq, 100)
	}
	burst.beginReading(map[string]uint64{"s": 2}, 650)
	require.True(t, burst.unfitted("s", 2), "eighteen newer rows do not cover the two the reading found")
	burst.fitSize("s", 2, 650, 64_000)
	assert.Equal(t, int64((18*100+2*64_000)/20), burst.meanSize("s"))

	// A row noted before the reading is one of the waiting ones: the
	// samples stand for the rest only.
	var c tenantBudgets
	c.noteSize("s", 640, 100)
	c.beginReading(map[string]uint64{"s": 3}, 650)
	require.True(t, c.unfitted("s", 3))
	c.fitSize("s", 3, 650, 64_000)
	assert.Equal(t, int64((100+2*64_000)/3), c.meanSize("s"))

	// A busy subject, with far more rows stored between the reading and its
	// fit than a ring could hold: every one is counted apart, exactly. The
	// reading found one small row of this process's and 99 wide ones.
	var busy tenantBudgets
	busy.noteSize("s", 640, 100)
	busy.beginReading(map[string]uint64{"s": 100}, 650)
	for seq := uint64(651); seq <= 1650; seq++ {
		busy.noteSize("s", seq, 100)
	}
	require.True(t, busy.unfitted("s", 100), "the rows stored since do not make the mean look complete")
	busy.fitSize("s", 100, 650, 64_000)
	assert.Equal(t, int64((1001*100+99*64_000)/1100), busy.meanSize("s"))

	// A subject with no mean at the reading: rows noted before the fit are
	// told apart the same way. Two past the reading are counted on top of
	// the two it found.
	var late tenantBudgets
	late.beginReading(map[string]uint64{"s": 2}, 650)
	assert.Zero(t, late.meanSize("s"), "an empty mean is no size")
	late.noteSize("s", 651, 100)
	late.noteSize("s", 652, 100)
	require.True(t, late.unfitted("s", 2))
	late.fitSize("s", 2, 650, 64_000)
	assert.Equal(t, int64((2*100+2*64_000)/4), late.meanSize("s"))

	// And one at the reading's last sequence or under it, this process's own
	// row answered late, is one of the waiting rows: the sample stands for
	// the other, not for it again.
	var own tenantBudgets
	own.beginReading(map[string]uint64{"s": 2}, 650)
	own.noteSize("s", 649, 100)
	require.True(t, own.unfitted("s", 2))
	own.fitSize("s", 2, 650, 64_000)
	assert.Equal(t, int64((100+64_000)/2), own.meanSize("s"))

	// The rows stored since a reading stay in the mean when it is trimmed
	// to what that reading found waiting.
	var kept tenantBudgets
	kept.beginReading(map[string]uint64{"s": 1}, 650)
	kept.fitSize("s", 1, 650, 64_000)
	kept.noteSize("s", 651, 100)
	kept.noteSize("s", 652, 100)
	kept.trimSizes(map[string]uint64{"s": 1}, time.Now().Add(-time.Minute))
	assert.Equal(t, int64((64_000+200)/3), kept.meanSize("s"))
}

// A topic with nothing waiting starts its mean afresh, unless a row was
// stored on it after the reading that found it empty began.
func TestTenantBudgets_AnEmptiedTopicStartsAfresh(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	b.noteSize("acme.drained", 0, 64_000)
	b.noteSize("acme.waiting", 0, 64_000)
	began := time.Now().Add(time.Millisecond)
	time.Sleep(2 * time.Millisecond)
	b.noteSize("acme.new", 0, 100) // stored while the reading ran
	b.trimSizes(map[string]uint64{"acme.waiting": 1}, began)
	assert.Zero(t, b.meanSize("acme.drained"))
	assert.Equal(t, int64(64_000), b.meanSize("acme.waiting"))
	assert.Equal(t, int64(100), b.meanSize("acme.new"))
}

// A row stored while a reading drops its topic's mean is not lost with it: the
// mean the reading retired takes nothing more, and the row starts a new one.
func TestTenantBudgets_ARowStoredAsItsMeanIsDroppedIsKept(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	b.noteSize("acme.t", 0, 64_000)
	v, _ := b.sizes.Load("acme.t")
	old := v.(*sizeMean)
	b.trimSizes(map[string]uint64{}, time.Now().Add(time.Second)) // nothing waits: the mean is retired and dropped
	assert.Zero(t, b.meanSize("acme.t"))

	// The moment between the reading retiring the mean and taking it out of
	// the map, in which a publisher still finds it there: the publisher's
	// row is not added to it, to be lost with it, but starts a new mean.
	b.sizes.Store("acme.t", old)
	assert.Zero(t, b.meanSize("acme.t"), "a retired mean is no mean")
	b.noteSize("acme.t", 0, 100)
	assert.Equal(t, int64(100), b.meanSize("acme.t"))
	old.mu.Lock()
	assert.Equal(t, int64(1), old.n, "the retired mean took nothing more")
	old.mu.Unlock()
	now, _ := b.sizes.Load("acme.t")
	assert.NotSame(t, old, now.(*sizeMean))

	// Stores and readings at once, for the race detector.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				b.trimSizes(map[string]uint64{}, time.Now().Add(time.Second))
			}
		}
	})
	for range 2000 {
		b.noteSize("acme.busy", 0, 7)
	}
	close(stop)
	wg.Wait()
}

// A row is counted toward its topic's size once at most: when the stream
// stored it for the publish, or answered it as a repeat of a row past
// everything taken as counted on the subject, and never as a repeat of a row
// at or under that.
func TestTenantBudgets_CountsEachRowOnce(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	const stream, subj = "P0", "wh.ingest.0.1.acme.t"
	assert.True(t, b.counts(stream, subj, stored{seq: 10}))
	assert.False(t, b.counts(stream, subj, stored{seq: 12, repeat: true}), "before the stream's first reading no repeat is counted")
	b.seen.Store(stream, uint64(9))
	assert.False(t, b.counts(stream, subj, stored{seq: 10, repeat: true}), "its key repeated")
	assert.False(t, b.counts(stream, subj, stored{seq: 4, repeat: true}), "an older row's key repeated")
	assert.True(t, b.counts(stream, subj, stored{seq: 12, repeat: true}), "a keyed row a lost attempt stored")
	assert.False(t, b.counts(stream, subj, stored{seq: 12, repeat: true}), "once")
	assert.True(t, b.counts(stream, subj, stored{seq: 11}), "a row stored for the publish is counted, in whatever order the answers come")
	assert.True(t, b.counts(stream, "wh.ingest.0.1.acme.other", stored{seq: 13, repeat: true}), "each subject by itself")

	// What a stream held at its first reading is counted or gone: a repeat
	// of a row from before it adds nothing, on a subject with no mark yet.
	b.seen.Store("P1", uint64(500))
	assert.False(t, b.counts("P1", "wh.ingest.1.1.acme.old", stored{seq: 500, repeat: true}))
	assert.True(t, b.counts("P1", "wh.ingest.1.1.acme.old", stored{seq: 501, repeat: true}))

	// A mean fitted to the stream stands for every row on the subject up to
	// the stream's last sequence then: a repeat of one is counted already.
	b.fitSize("wh.ingest.1.1.acme.fitted", 3, 650, 64_000)
	assert.False(t, b.counts("P1", "wh.ingest.1.1.acme.fitted", stored{seq: 648, repeat: true}))
	// A row the fit found waiting is in the mean already, when its size is
	// noted after the reading; one stored after the fit is added.
	b.noteSize("wh.ingest.1.1.acme.fitted", 649, 100)
	assert.Equal(t, int64(64_000), b.meanSize("wh.ingest.1.1.acme.fitted"))
	b.noteSize("wh.ingest.1.1.acme.fitted", 652, 100)
	assert.Equal(t, int64((3*64_000+100)/4), b.meanSize("wh.ingest.1.1.acme.fitted"))
	assert.True(t, b.counts("P1", "wh.ingest.1.1.acme.fitted", stored{seq: 653, repeat: true}), "a keyed row stored after the fit")

	// Sequences are a stream's own. A topic fitted on the partition it used
	// to be in, at a high sequence, is not marked on the one it is in now,
	// whose sequences start low.
	b.fitSize("wh.ingest.1.1.acme.moved", 3, 9_000_000, 64_000)
	b.seen.Store("P2", uint64(0))
	assert.True(t, b.counts("P2", "wh.ingest.2.1.acme.moved", stored{seq: 5, repeat: true}))
	// And it is sized on each from that partition's own rows: the fit on
	// one does not stand in the way of a fit on the other.
	assert.True(t, b.unfitted("wh.ingest.2.1.acme.moved", 4))
	b.fitSize("wh.ingest.2.1.acme.moved", 4, 5, 100)
	assert.Equal(t, int64(64_000), b.meanSize("wh.ingest.1.1.acme.moved"))
	assert.Equal(t, int64(100), b.meanSize("wh.ingest.2.1.acme.moved"))

	// The limit of the rule: a keyed row whose lost attempt was overtaken by
	// a later publish before its retry was answered goes uncounted. An
	// unkeyed one in the same place is known to be the publish's own (no
	// repeat), and is counted.
	assert.True(t, b.counts(stream, subj, stored{seq: 21}), "the publish that overtook")
	assert.False(t, b.counts(stream, subj, stored{seq: 20, repeat: true}), "a keyed row overtaken goes without its sample")
	assert.True(t, b.counts(stream, subj, stored{seq: 19}), "an unkeyed row overtaken is still counted")
}

// A subject's mark is kept while a repeat of one of its rows can still be
// answered as a duplicate, and dropped after: rows waiting, or a publish
// inside the streams' duplicate window, keep it.
func TestTenantBudgets_ReleasesMarksPastTheDuplicateWindow(t *testing.T) {
	t.Parallel()
	var b tenantBudgets
	b.mark("idle", 5)
	b.mark("waiting", 5)
	now := time.Now()
	held := func(subj string) bool { _, ok := b.counted.Load(subj); return ok }
	b.releaseMarks(map[string]uint64{"waiting": 1}, 2*time.Minute, now.Add(time.Minute))
	assert.True(t, held("idle"), "inside the window")
	b.releaseMarks(map[string]uint64{"waiting": 1}, 2*time.Minute, now.Add(3*time.Minute))
	assert.False(t, held("idle"))
	assert.True(t, held("waiting"), "rows still wait on it")

	// A publish and a release of the same mark: whichever touches it first
	// wins, and the sequence is never lost with a dropped mark.
	//
	// The publish first: a release that read the mark's older time cannot
	// claim it any more.
	touched := &countMark{}
	touched.at.Store(now.Add(-time.Hour).UnixNano())
	raised, live := touched.raise(9, now)
	assert.True(t, raised)
	assert.True(t, live)
	assert.False(t, touched.release(2*time.Minute, now.Add(time.Minute)), "asked after a minute ago")
	assert.Equal(t, uint64(9), touched.seq.Load())

	// The release first: nothing is raised on the released mark, and mark
	// puts the sequence on the subject's next one.
	released := &countMark{}
	released.seq.Store(5)
	released.at.Store(now.Add(-time.Hour).UnixNano())
	require.True(t, released.release(2*time.Minute, now))
	raised, live = released.raise(9, now)
	assert.False(t, raised)
	assert.False(t, live)
	assert.Equal(t, uint64(5), released.seq.Load(), "left as it was")
	b.counted.Store("raced", released) // still in the map: the release has not deleted it yet
	assert.True(t, b.mark("raced", 9))
	v, ok := b.counted.Load("raced")
	require.True(t, ok)
	assert.NotSame(t, released, v.(*countMark))
	assert.Equal(t, uint64(9), v.(*countMark).seq.Load())
	assert.False(t, b.mark("raced", 9), "and a repeat of the row finds it counted")

	// Both at once, for the race detector: a sequence marked is on the
	// subject's mark afterwards, whatever the releases did meanwhile.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				b.releaseMarks(map[string]uint64{}, 0, time.Now().Add(time.Hour))
			}
		}
	})
	for seq := uint64(1); seq <= 2000; seq++ {
		b.mark("busy", seq)
	}
	close(stop)
	wg.Wait()
}

// A tenant is refused past its budget wherever it publishes, and past its share
// of a nearly full partition in that partition only, whatever its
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
	// more than a quarter of it (three tenants there, and a share kept for
	// one with nothing waiting) is refused there, and its neighbours are not.
	err := r.overBudget("big", 1<<40, "P0")
	require.ErrorIs(t, err, ErrQueueFull)
	assert.ErrorContains(t, err, "its share")
	require.NoError(t, r.overBudget("small", 1<<40, "P0"))
	require.NoError(t, r.overBudget("spread", none, "P0"))
	require.NoError(t, r.overBudget("new", none, "P0"), "a tenant with nothing in it yet")
	// The same tenant where there is room, and in a partition with no limit.
	require.NoError(t, r.overBudget("big", 1<<40, "P1"))
	require.NoError(t, r.overBudget("spread", none, "P2"))

	// The usual case: the tenant filling a partition is the only one with
	// rows waiting in it, its neighbours' being written as they come. It is
	// refused all the same, and a neighbour is not.
	alone := &budgetReading{partitions: map[string]partitionReading{"P0": {bytes: 850, limit: 1000, tenants: map[tenant.ID]int64{"big": 850}}}}
	require.ErrorIs(t, alone.overBudget("big", none, "P0"), ErrQueueFull)
	require.NoError(t, alone.overBudget("small", none, "P0"))
	// Under the mark, it is not.
	room := &budgetReading{partitions: map[string]partitionReading{"P0": {bytes: 790, limit: 1000, tenants: map[tenant.ID]int64{"big": 790}}}}
	require.NoError(t, room.overBudget("big", none, "P0"))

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
	assert.Equal(t, 1, strings.Count(out, "over its share of nearly full partition P0"), out)
	assert.NotContains(t, out, `"tenant":"small"`)
	assert.NotContains(t, out, "no longer refused")

	e.reportBudgets(&budgetReading{waiting: map[tenant.ID]int64{"big": 100, "small": 50}})
	out = logs.String()
	assert.Equal(t, 2, strings.Count(out, "no longer refused"), out)
}
