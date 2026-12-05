package mq

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// Tenant byte budgets on the external broker (#956). The partitions are
// shared: a partition's max_bytes is every tenant's in it, and the server has
// no byte limit per subject, only a message count (max_msgs_per_subject),
// which bounds nothing once rows are wide. So the budget is kept here. Each
// process that publishes reads what waits on the partitions, a tenant at a
// time, and refuses with ErrQueueFull, which is that tenant's 503 and no
// other's, the publishes of:
//
//   - a tenant with more than its mq.max_bytes_gb waiting, on all partitions
//     together;
//   - a tenant holding more than its share of a partition that is nearly
//     full, in that partition, the shares being counted for the tenants with
//     rows waiting there and one more. This one needs no budget to be the
//     right size:
//     a budget larger than a partition would otherwise let its tenant fill
//     the partition, which refuses every tenant in it.
//
// The server reports a stream's bytes, and its messages per subject, not its
// bytes per subject. A partition's bytes are shared out among its subjects by
// each one's messages times the mean size of its messages (shareBytes): of
// the rows this process has had stored on it, weighed as no more rows than
// it has waiting (sizeMean), starting, for a subject it has stored nothing on,
// from the subject's oldest and newest stored messages, which it reads from
// the server once (learnSizes). The shares add up to the partition's real
// bytes. It is an estimate: a process that stored only some of a topic's
// rows, or sampled two, takes them for all of them.

const (
	// budgetSampleEvery is how often a publishing process reads what waits
	// on the partitions. A tenant can pass its budget by what is published
	// in between.
	budgetSampleEvery = 2 * time.Second
	// budgetSampleTimeout bounds one reading.
	budgetSampleTimeout = 5 * time.Second
	// budgetStaleAfter is how many readings may fail before the last one is
	// no longer acted on: a tenant is not kept refused, or let through, on
	// what the partitions held a while ago.
	budgetStaleAfter = 5
	// budgetCrowdedPercent is how full a partition is, of its max_bytes,
	// when it starts refusing the tenants that hold more than their share
	// of it. What is left is the other tenants', and covers what is
	// published between two readings.
	budgetCrowdedPercent = 80
	// budgetRecentRows is how many of a subject's latest noted rows are
	// remembered by sequence, to tell which of them a reading's answer was
	// too early to count: the ones stored after the stream answered and
	// noted before the answer was taken in, a round trip's worth. A
	// thousand rows on one subject in that time is past what one process
	// publishes.
	budgetRecentRows = 1024
	// budgetLearnPerReading is how many subjects of unknown size one
	// reading of a partition asks the server about.
	budgetLearnPerReading = 32
	// budgetMessageOverhead is roughly what the server stores for a message
	// besides its subject and payload: its headers and record framing.
	budgetMessageOverhead = 64
)

// budgetReading is what waited on the partitions at one time.
type budgetReading struct {
	at time.Time
	// waiting is each tenant's bytes on all partitions together.
	waiting map[tenant.ID]int64
	// partitions is each partition's reading, by stream name.
	partitions map[string]partitionReading
}

// partitionReading is one partition's bytes, its max_bytes (0 for none), and
// each tenant's share of the bytes.
type partitionReading struct {
	bytes, limit int64
	tenants      map[tenant.ID]int64
}

// crowded reports whether id is refused in the partition: the partition is
// nearly full, and id holds more than a share of what is in it. The
// shares are counted for the tenants with rows waiting there and one more:
// a partition is a work queue, so a tenant whose rows are written as they
// come has none waiting and is not among them, and the tenant that fills a
// partition is as a rule alone in it. Alone, it holds all that is in the
// partition, and is refused as soon as the partition is nearly full.
func (p partitionReading) crowded(id tenant.ID) bool {
	if p.limit <= 0 || len(p.tenants) == 0 || p.bytes*100 < p.limit*budgetCrowdedPercent {
		return false
	}
	return p.tenants[id] > p.share()
}

// share is what a tenant may hold of a nearly full partition (crowded):
// less than an even split, so several tenants can be over it at once.
func (p partitionReading) share() int64 {
	return p.bytes / int64(len(p.tenants)+1)
}

// tenantBudgets is the external broker's reading of each tenant's waiting
// bytes, and what it has said of them.
type tenantBudgets struct {
	// publishes is set by the first Publish: a process that publishes
	// nothing reads nothing.
	publishes atomic.Bool
	// every is the time between readings.
	every time.Duration
	// reading is the last reading, replaced whole.
	reading atomic.Pointer[budgetReading]
	// sizes is the mean size of the messages waiting on each subject. By
	// subject, which names its partition: a topic with rows on two
	// partitions, after the partition count changed, is sized on each from
	// that partition's own rows.
	sizes sync.Map // string → *sizeMean
	// counted is the highest stream sequence of a row taken as counted in
	// its topic's mean, by subject (counts).
	counted sync.Map // string → *countMark
	// seen is each partition's last sequence at this process's first
	// reading of it, by stream name (counts).
	seen sync.Map // string → uint64
	// streams is the partitions' handles, by stream name. Under mu, as are
	// refused and failing.
	mu      sync.Mutex
	streams map[string]jetstream.Stream
	// refused is why each tenant was last found refused, for the log.
	refused map[tenant.ID]string
	// failing is whether the last reading failed, for the log.
	failing bool
}

// sizeMean is the mean size of a topic's waiting messages, as near as this
// process can tell: of the rows it has had stored on the topic, weighed as
// no more rows than the topic has waiting (trimSizes keeps the mean and cuts
// its weight), so the rows already written fade out of it as new ones are
// stored, each weighing what it does in the backlog. A few small
// rows sent after many wide ones move it only as far as they move what
// waits. Before the process has stored any, it starts from samples of the
// server's own messages, weighed as the whole backlog (learnSizes).
type sizeMean struct {
	mu     sync.Mutex
	sum, n int64
	// at is when it was last added to.
	at time.Time
	// fitted is whether samples of the server's messages were mixed in
	// for the waiting rows the mean did not count (fitSize).
	fitted bool
	// fitSeq is the stream's last sequence at that fit, 0 for none: the
	// rows up to it that waited then are in the mean already.
	fitSeq uint64
	// readSeq is the stream's last sequence at the reading in progress,
	// or the last one, and newer how many rows noted since are past it: a
	// fit tells by them the rows stored since its reading from the ones
	// the reading counted as waiting (beginReading).
	readSeq uint64
	newer   int64
	// recent is the stream sequences of the rows noted since the last
	// reading ended, the latest budgetRecentRows of them, written at next.
	// It covers the time between a reading's answer and beginReading,
	// which newer cannot: the rows noted then and past the reading's
	// sequence are found here. Emptied by each reading (trimSizes).
	recent []uint64
	next   int
	// retired is set, under mu, by the reading that drops the mean: nothing
	// is added to it from then on (live).
	retired bool
}

// counts reports whether the row a publish to subj, on stream, was answered
// with is to be counted toward its topic's size, and takes it as counted. A
// row the stream stored for this publish is. One that may be an earlier
// publish's (a repeat: the stream already held the caller's idempotency key)
// is counted when its sequence is past every row taken as counted on the
// subject: it is this publish's own, stored by an attempt whose answer was
// lost, or a row another process stored, which waits uncounted here either
// way. A repeat at or under that sequence is a row counted already, however
// often its key is sent again. Rows are taken as counted when their size is
// noted, when a fit stands for them (fitSize), and, all of a stream's rows at
// once, at this process's first reading of the stream (seen): what the
// stream held before then is either waiting, and fitted, or written, and no
// row at all. Before that first reading no repeat is counted.
//
// Sequences are a stream's own, so the marks are kept by subject, which names
// its partition: a topic whose rows wait on two streams, after the partition
// count changed, has a mark on each.
//
// For a repeat the rule is not exact, either way, by one sample a time. A
// keyed row whose first answer was lost, and that a later publish to the
// subject overtook before its retry was answered, sits under the mark
// uncounted, and goes without its sample. And two publishes of one key in
// flight at once, which the ingest path's dedupe claim keeps apart, can both
// be counted for the one row, when the repeat is answered first.
func (b *tenantBudgets) counts(stream, subj string, at stored) bool {
	if !at.repeat {
		b.mark(subj, at.seq)
		return true
	}
	base, ok := b.seen.Load(stream)
	if !ok || at.seq <= base.(uint64) {
		return false
	}
	return b.mark(subj, at.seq)
}

// mark raises subj's highest counted sequence to seq, reporting whether seq
// was past it.
func (b *tenantBudgets) mark(subj string, seq uint64) bool {
	for {
		v, ok := b.counted.Load(subj)
		if !ok {
			v, _ = b.counted.LoadOrStore(subj, &countMark{})
		}
		m := v.(*countMark)
		if raised, live := m.raise(seq, time.Now()); live {
			return raised
		}
		// releaseMarks has released this mark: the sequence goes on the
		// subject's next one, or a repeat of the row would find no mark
		// and be counted again.
		b.counted.CompareAndDelete(subj, m)
	}
}

// countMark is a subject's highest counted sequence, and when it was last
// asked after, in Unix nanoseconds, or markReleased once releaseMarks has
// claimed it.
type countMark struct {
	seq atomic.Uint64
	at  atomic.Int64
}

// markReleased is a mark's at once it has been released: nothing is raised
// on it from then on.
const markReleased = -1

// raise raises the mark to seq, as asked after at now. raised is whether seq
// was past it. live is false for a mark that has been released, which is left
// as it is. Touching at first, by a swap a release also has to win, is what
// keeps the two apart: once a raise has touched the mark, a release that read
// the older time cannot claim it, and once a release has claimed it, no
// raise lands on it.
func (m *countMark) raise(seq uint64, now time.Time) (raised, live bool) {
	for {
		at := m.at.Load()
		if at == markReleased {
			return false, false
		}
		if m.at.CompareAndSwap(at, now.UnixNano()) {
			break
		}
	}
	for {
		seen := m.seq.Load()
		if seq <= seen {
			return false, true
		}
		if m.seq.CompareAndSwap(seen, seq) {
			return true, true
		}
	}
}

// release claims the mark for dropping if it was last asked after more than
// window before now, reporting whether it did.
func (m *countMark) release(window time.Duration, now time.Time) bool {
	at := m.at.Load()
	return at != markReleased && now.Sub(time.Unix(0, at)) > window && m.at.CompareAndSwap(at, markReleased)
}

// releaseMarks drops the mark of every subject that has nothing waiting and
// has not been published to for window, the longest the streams remember a
// message id: a repeat of one of its rows can no longer be answered as a
// duplicate, so there is nothing left for the mark to tell apart. A mark
// dropped sooner would let such a repeat be counted a second time.
func (b *tenantBudgets) releaseMarks(waiting map[string]uint64, window time.Duration, now time.Time) {
	b.counted.Range(func(k, v any) bool {
		if m := v.(*countMark); waiting[k.(string)] == 0 && m.release(window, now) {
			b.counted.CompareAndDelete(k, m)
		}
		return true
	})
}

// noteSize counts one stored message of size bytes toward subj's mean.
//
// seq is the row's stream sequence. A row at or under the sequence a fit
// stood for is in the mean already and adds nothing: a reading that came
// between the stream storing the row and its size being noted found it
// waiting, and weighed it with the rest. The fit sets that sequence under
// the lock this takes, so the two cannot both count the row.
func (b *tenantBudgets) noteSize(subj string, seq uint64, size int64) {
	b.live(subj, func(m *sizeMean) {
		if m.fitSeq != 0 && seq <= m.fitSeq {
			return
		}
		m.sum, m.n, m.at = m.sum+size, m.n+1, time.Now()
		if len(m.recent) < budgetRecentRows {
			m.recent = append(m.recent, seq)
		} else {
			m.recent[m.next%budgetRecentRows] = seq
			m.next++
		}
		if seq > m.readSeq {
			m.newer++
		}
	})
}

// live runs change on a subject's mean, under its lock, making one if it has none.
// A mean that trimSizes has retired is never changed: its entry is dropped
// and a new one made, so a row stored while a reading drops its topic's mean
// starts the new mean and is not lost with the old one.
func (b *tenantBudgets) live(key string, change func(m *sizeMean)) {
	for {
		v, ok := b.sizes.Load(key)
		if !ok {
			v, _ = b.sizes.LoadOrStore(key, &sizeMean{})
		}
		m := v.(*sizeMean)
		m.mu.Lock()
		if m.retired {
			m.mu.Unlock()
			b.sizes.CompareAndDelete(key, m)
			continue
		}
		change(m)
		m.mu.Unlock()
		return
	}
}

// unfitted reports whether a subject's mean stands for fewer rows than the waiting
// ones the server has for it, and has not been fitted to them yet: this
// process has stored none of the topic's rows, or only some, beside a
// backlog that others stored or that it stored before it restarted.
func (b *tenantBudgets) unfitted(key string, waiting uint64) bool {
	v, ok := b.sizes.Load(key)
	if !ok {
		return waiting > 0
	}
	m := v.(*sizeMean)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.retired {
		return waiting > 0
	}
	return !m.fitted && m.covered() < int64(waiting) //nolint:gosec // G115: a subject's messages fit an int64
}

// covered is how many of the rows the last reading counted as waiting the
// mean counts: its rows less the ones noted since that reading, past its
// last sequence. Under mu.
func (m *sizeMean) covered() int64 {
	return m.n - min(m.newer, m.n)
}

// fitSize fits subj's mean to the waiting messages the server has for it,
// once: samples of them stand for every waiting row the mean does not
// already count, so the rows this process stores from here on move the mean
// by their part of the backlog, and a few small rows stored first do not
// stand for a wide backlog behind them.
//
// last is the stream's last sequence at the reading: the fitted mean stands
// for every row on subj up to it, so each of them is taken as counted, and a
// publish answered as a repeat of one adds no sample of its own.
func (b *tenantBudgets) fitSize(subj string, waiting, last uint64, samples ...int64) {
	if len(samples) == 0 || waiting == 0 {
		return
	}
	b.mark(subj, last)
	var sum int64
	for _, size := range samples {
		sum += size
	}
	b.live(subj, func(m *sizeMean) {
		// The rows noted since the reading, past its last sequence, are
		// not among the waiting ones it counted: the samples stand for
		// the waiting rows the rest of the mean does not cover, and the
		// newer rows stay on top.
		if w, old := int64(waiting), m.covered(); !m.fitted && old < w { //nolint:gosec // G115: a subject's messages fit an int64
			m.sum, m.n, m.at = m.sum+sum/int64(len(samples))*(w-old), w+m.n-old, time.Now()
			m.fitSeq = last
		}
		m.fitted = true
	})
}

// meanSize is the mean size of a subject's messages, 0 when none is known.
func (b *tenantBudgets) meanSize(key string) int64 {
	v, ok := b.sizes.Load(key)
	if !ok {
		return 0
	}
	m := v.(*sizeMean)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.n == 0 || m.retired {
		return 0
	}
	return m.sum / m.n
}

// beginReading tells the mean of every subject a stream has rows waiting on
// that the stream was read at last: from here to the fit, which follows the
// sampling of as many as budgetLearnPerReading subjects, each mean counts
// the rows it notes past last, exactly. The rows noted in the moment before
// this, after the stream answered, are found in the mean's ring.
func (b *tenantBudgets) beginReading(subjects map[string]uint64, last uint64) {
	for subj := range subjects {
		// A subject with no mean yet gets an empty one, so that a row
		// noted before the fit is told on it like any other: at or under
		// last, one of the waiting rows; past it, a newer one.
		b.live(subj, func(m *sizeMean) {
			m.readSeq, m.newer = last, 0
			for _, seq := range m.recent {
				if seq > last {
					m.newer++
				}
			}
		})
	}
}

// trimSizes fits every mean to a reading begun at began, which found waiting
// messages by subject. A mean weighs no more rows than its topic has
// waiting: its value is kept, and its weight cut to that. A topic with none
// waiting loses its mean, its next messages starting a new one, unless a row
// was stored on it since the reading began.
func (b *tenantBudgets) trimSizes(waiting map[string]uint64, began time.Time) {
	b.sizes.Range(func(k, v any) bool {
		m := v.(*sizeMean)
		w := int64(waiting[k.(string)]) //nolint:gosec // G115: a subject's messages fit an int64
		m.mu.Lock()
		// The rows noted since the reading are not among the waiting ones
		// it counted, and stay on top of them.
		if w += min(m.newer, m.n); w > 0 && m.n > w {
			m.sum, m.n = m.sum/m.n*w, w
		}
		// The next reading's answer is told from the rows noted from here.
		m.recent, m.next = m.recent[:0], 0
		// Retired under the lock a store takes: a row stored after this
		// finds the mean retired and starts a new one (live).
		m.retired = waiting[k.(string)] == 0 && m.at.Before(began)
		drop := m.retired
		m.mu.Unlock()
		if drop {
			b.sizes.CompareAndDelete(k, m)
		}
		return true
	})
}

// current is the reading to act on at now: the last one, unless there is
// none or it is older than budgetStaleAfter readings.
func (b *tenantBudgets) current(now time.Time) *budgetReading {
	r := b.reading.Load()
	if r == nil || now.Sub(r.at) > budgetStaleAfter*b.every {
		return nil
	}
	return r
}

// overBudget refuses a publish for id to the partition stream holds, on the
// current reading: id has more than budget waiting (0 is no budget), or
// holds more than its share of a partition that is nearly full. With no
// current reading nothing is refused.
func (r *budgetReading) overBudget(id tenant.ID, budget int64, stream string) error {
	if r == nil {
		return nil
	}
	if held := r.waiting[id]; budget > 0 && held > budget {
		return fmt.Errorf("%w: tenant %s has about %d bytes waiting to be written, over its mq.max_bytes_gb budget of %d", ErrQueueFull, id, held, budget)
	}
	if p := r.partitions[stream]; p.crowded(id) {
		return fmt.Errorf("%w: partition %s is at %d of its %d bytes, and tenant %s holds about %d of them, more than its share of %d",
			ErrQueueFull, stream, p.bytes, p.limit, id, p.tenants[id], p.share())
	}
	return nil
}

// shareBytes splits a partition's bytes among the tenants of its subjects.
// subjects is messages by subject; size is a subject's mean message size, 0
// when unknown, and owner its tenant, false for a subject that is no
// tenant's topic.
//
// A subject of known size is charged its messages times that size. When
// every subject's size is known, the charges are scaled so they add up to
// bytes: the server stores a little more than was published. Subjects of
// unknown size split what the known ones leave, by their messages, so a
// tenant whose rows this process knows to be small is never charged for
// another's wide ones it has yet to learn of. Only where the known charges
// already pass bytes are the unknown ones counted at the partition's mean,
// and everything scaled.
func shareBytes(bytes, msgs uint64, subjects map[string]uint64, size func(subj string) int64, owner func(subj string) (tenant.ID, bool)) map[tenant.ID]int64 {
	shares := make(map[tenant.ID]int64)
	if bytes == 0 || msgs == 0 {
		return shares
	}
	known, unknown := make(map[tenant.ID]float64), make(map[tenant.ID]float64)
	var knownBytes, unknownMsgs float64
	for subj, n := range subjects {
		id, ok := owner(subj)
		if !ok {
			continue
		}
		if each := float64(size(subj)); each > 0 {
			known[id] += float64(n) * each
			knownBytes += float64(n) * each
		} else {
			unknown[id] += float64(n)
			unknownMsgs += float64(n)
		}
	}
	total := float64(bytes)
	switch {
	case unknownMsgs == 0 && knownBytes > 0:
		for id, w := range known {
			shares[id] = int64(total * w / knownBytes)
		}
	case knownBytes < total:
		for id, w := range known {
			shares[id] = int64(w)
		}
		for id, n := range unknown {
			shares[id] += int64((total - knownBytes) * n / unknownMsgs)
		}
	default:
		mean := total / float64(msgs)
		all := knownBytes + unknownMsgs*mean
		for id, w := range known {
			shares[id] = int64(total * w / all)
		}
		for id, n := range unknown {
			shares[id] += int64(total * n * mean / all)
		}
	}
	return shares
}

// sampleBudgets reads what waits on every partition and replaces the
// reading. A partition that cannot be read leaves the last reading as it is,
// to go stale if the next ones fail too: half a reading would let a tenant
// through, or refuse one, on what the other half held.
func (e *ExternalNATS) sampleBudgets() {
	if !e.usage.publishes.Load() || !e.nc.IsConnected() {
		return
	}
	ctx, cancel := context.WithTimeout(e.stopping, budgetSampleTimeout)
	defer cancel()
	b := &e.usage
	b.mu.Lock()
	defer b.mu.Unlock()
	r, err := e.readBudgets(ctx)
	if e.stopping.Err() != nil {
		return
	}
	if err != nil {
		if !b.failing {
			slog.Warn("mq: could not read what waits on the partitions; tenant byte budgets go by the last reading for a few more, then refuse nothing until one succeeds",
				"component", "nats", "error", err)
		}
		b.failing = true
		return
	}
	if b.failing {
		slog.Info("mq: what waits on the partitions is read again; tenant byte budgets apply", "component", "nats")
	}
	b.failing = false
	b.reading.Store(r)
	e.reportBudgets(r)
}

// readBudgets is one reading of every partition. Under usage.mu.
func (e *ExternalNATS) readBudgets(ctx context.Context) (*budgetReading, error) {
	b := &e.usage
	if b.streams == nil {
		b.streams = make(map[string]jetstream.Stream)
	}
	r := &budgetReading{at: time.Now(), waiting: make(map[tenant.ID]int64), partitions: make(map[string]partitionReading)}
	waiting := make(map[string]uint64)
	// window is the longest any partition remembers a message id.
	var window time.Duration
	filter := e.topo.Prefix + ".ingest.>"
	for _, name := range slices.Compact(slices.Sorted(slices.Values(e.partitions))) {
		s := b.streams[name]
		if s == nil {
			var err error
			if s, err = e.js.Stream(ctx, name); err != nil {
				return nil, fmt.Errorf("stream %s: %w", name, e.apiError(err))
			}
			b.streams[name] = s
		}
		info, err := s.Info(ctx, jetstream.WithSubjectFilter(filter))
		if err != nil {
			delete(b.streams, name)
			return nil, fmt.Errorf("stream %s: %w", name, e.apiError(err))
		}
		maps.Copy(waiting, info.State.Subjects)
		b.beginReading(info.State.Subjects, info.State.LastSeq)
		window = max(window, info.Config.Duplicates)
		b.seen.LoadOrStore(name, info.State.LastSeq)
		e.learnSizes(ctx, name, info.State.LastSeq, info.State.Subjects)
		shares := shareBytes(info.State.Bytes, info.State.Msgs, info.State.Subjects,
			b.meanSize,
			func(subj string) (tenant.ID, bool) {
				key, ok := natsTopicKey(e.topo.Prefix, subj)
				if !ok {
					return "", false
				}
				t := parseTopicKey(key)
				return t.Tenant, t.Tenant != ""
			})
		r.partitions[name] = partitionReading{bytes: int64(info.State.Bytes), limit: info.Config.MaxBytes, tenants: shares} //nolint:gosec // G115: a stream's bytes fit an int64
		for id, n := range shares {
			r.waiting[id] += n
		}
	}
	b.trimSizes(waiting, r.at)
	b.releaseMarks(waiting, window, r.at)
	return r, nil
}

// learnSizes fits the size of subjects whose waiting messages this process
// did not store, or stored only some of, to samples of each one's stored
// messages: after a restart, or in a process that other processes' tenants
// never reach, a backlog is otherwise of unknown width. At most budgetLearnPerReading a reading; a
// message gone meanwhile, or a read that fails, leaves the subject unknown
// for now.
func (e *ExternalNATS) learnSizes(ctx context.Context, stream string, last uint64, subjects map[string]uint64) {
	b := &e.usage
	asked := 0
	for _, subj := range slices.Sorted(maps.Keys(subjects)) {
		if _, ok := natsTopicKey(e.topo.Prefix, subj); !ok || !b.unfitted(subj, subjects[subj]) {
			continue
		}
		if asked++; asked > budgetLearnPerReading {
			return
		}
		// The oldest and the newest: two samples say more of a topic
		// whose rows vary than one, and cost one more request. Where the
		// process has stored rows of the topic already, the newest is
		// likely one of them, and the rows to fit are the older ones: the
		// oldest alone.
		which := []msgGet{{Seq: 1, NextBySubject: subj}, {LastBySubject: subj}}
		if b.meanSize(subj) > 0 {
			which = which[:1]
		}
		var samples []int64
		for _, which := range which {
			if payload, on, ok := e.storedPayload(ctx, stream, which); ok && on == subj {
				samples = append(samples, messageSize(subj, payload))
			}
		}
		b.fitSize(subj, subjects[subj], last, samples...)
	}
}

// msgGet names one stored message of a stream: the one at a sequence, the
// last on a subject, or the first on it from a sequence on.
type msgGet struct {
	Seq           uint64 `json:"seq,omitempty"`
	NextBySubject string `json:"next_by_subj,omitempty"`
	LastBySubject string `json:"last_by_subj,omitempty"`
}

// storedPayload is the size of the message of stream that which names, and
// the subject it is on, false when it holds none or could not say. It asks the stream itself (the
// message-get request the wavehouse user is granted per stream), as an SSE
// replay's read of the waiting rows does.
func (e *ExternalNATS) storedPayload(ctx context.Context, stream string, which msgGet) (size int, subj string, ok bool) {
	body, err := json.Marshal(which)
	if err != nil {
		return 0, "", false
	}
	m, err := e.nc.RequestWithContext(ctx, e.apiPrefix+"STREAM.MSG.GET."+stream, body)
	if err != nil {
		return 0, "", false
	}
	var resp struct {
		Message *struct {
			Subject string `json:"subject"`
			Data    []byte `json:"data"`
		} `json:"message"`
	}
	if err := json.Unmarshal(m.Data, &resp); err != nil || resp.Message == nil {
		return 0, "", false
	}
	return len(resp.Message.Data), resp.Message.Subject, true
}

// messageSize is roughly what the server stores for a message of payload
// bytes on subj.
func messageSize(subj string, payload int) int64 {
	return int64(len(subj) + payload + budgetMessageOverhead)
}

// reportBudgets logs the tenants refused since the last reading and the ones
// no longer refused. Under usage.mu.
func (e *ExternalNATS) reportBudgets(r *budgetReading) {
	b := &e.usage
	refused := make(map[tenant.ID]string)
	for id, held := range r.waiting {
		if budget := e.MaxBytes(id); budget > 0 && held > budget {
			refused[id] = "over its mq.max_bytes_gb"
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.partitions)) {
		for id := range r.partitions[name].tenants {
			if _, over := refused[id]; !over && r.partitions[name].crowded(id) {
				refused[id] = "over its share of nearly full partition " + name
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(refused)) {
		if b.refused[id] != refused[id] {
			slog.Warn("mq: a tenant's ingest is refused until its waiting rows are written: it is "+refused[id],
				"component", "nats", "tenant", id.String(), "waiting_bytes", r.waiting[id], "budget_bytes", e.MaxBytes(id))
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.refused)) {
		if _, still := refused[id]; !still {
			slog.Info("mq: a tenant's ingest is no longer refused for its waiting rows", "component", "nats", "tenant", id.String())
		}
	}
	b.refused = refused
}
