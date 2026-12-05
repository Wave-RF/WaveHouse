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
//   - a tenant holding more than an even share of a partition that is nearly
//     full, in that partition, the shares being counted for the tenants with
//     rows waiting there and one more. This one needs no budget to be the
//     right size:
//     a budget larger than a partition would otherwise let its tenant fill
//     the partition, which refuses every tenant in it.
//
// The server reports a stream's bytes, and its messages per subject, not its
// bytes per subject. A partition's bytes are shared out among its subjects by
// each one's messages times the mean size of its messages (shareBytes): of
// what this process has published to it, or, for a subject it has published
// nothing to, of the subject's last stored message, which it reads from the
// server once (learnSizes). The shares add up to the partition's real bytes.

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
	// when it starts refusing the tenants that hold more than an even share
	// of it. What is left is the other tenants', and covers what is
	// published between two readings.
	budgetCrowdedPercent = 80
	// budgetSizeWeight is the weight, as a divisor, a publish has in a
	// topic's mean size.
	budgetSizeWeight = 8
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
// nearly full, and id holds more than an even share of what is in it. The
// shares are counted for the tenants with rows waiting there and one more:
// a partition is a work queue, so a tenant whose rows are written as they
// come has none waiting and is not among them, and the tenant that fills a
// partition is as a rule alone in it. Alone, it is refused past half.
func (p partitionReading) crowded(id tenant.ID) bool {
	if p.limit <= 0 || len(p.tenants) == 0 || p.bytes*100 < p.limit*budgetCrowdedPercent {
		return false
	}
	return p.tenants[id] > p.share()
}

// share is an even share of what is in the partition (crowded).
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
	// sizes is the mean size of this process's publishes, by topic key.
	sizes sync.Map // string → *atomic.Int64
	// streams is the partitions' handles, by stream name. Under mu, as are
	// refused and failing.
	mu      sync.Mutex
	streams map[string]jetstream.Stream
	// refused is why each tenant was last found refused, for the log.
	refused map[tenant.ID]string
	// failing is whether the last reading failed, for the log.
	failing bool
}

// noteSize counts one message of size bytes toward key's mean.
func (b *tenantBudgets) noteSize(key string, size int64) {
	v, ok := b.sizes.Load(key)
	if !ok {
		first := &atomic.Int64{}
		first.Store(size)
		if v, ok = b.sizes.LoadOrStore(key, first); !ok {
			return
		}
	}
	mean := v.(*atomic.Int64)
	old := mean.Load()
	mean.Store(old + (size-old)/budgetSizeWeight)
}

// meanSize is the mean size of this process's publishes to key, 0 for none.
func (b *tenantBudgets) meanSize(key string) int64 {
	if v, ok := b.sizes.Load(key); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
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
// holds more than an even share of a partition that is nearly full. With no
// current reading nothing is refused.
func (r *budgetReading) overBudget(id tenant.ID, budget int64, stream string) error {
	if r == nil {
		return nil
	}
	if held := r.waiting[id]; budget > 0 && held > budget {
		return fmt.Errorf("%w: tenant %s has about %d bytes waiting to be written, over its mq.max_bytes_gb budget of %d", ErrQueueFull, id, held, budget)
	}
	if p := r.partitions[stream]; p.crowded(id) {
		return fmt.Errorf("%w: partition %s is at %d of its %d bytes, and tenant %s holds about %d of them, more than an even share of %d",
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
		e.learnSizes(ctx, name, info.State.Subjects)
		shares := shareBytes(info.State.Bytes, info.State.Msgs, info.State.Subjects,
			func(subj string) int64 {
				key, _ := natsTopicKey(e.topo.Prefix, subj)
				return b.meanSize(key)
			},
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
	return r, nil
}

// learnSizes gives a size to subjects with waiting messages that this process
// has published nothing to, from each one's last stored message: after a
// restart, or in a process other processes' tenants never reach, a backlog
// is otherwise of unknown width. At most budgetLearnPerReading a reading; a
// message gone meanwhile, or a read that fails, leaves the subject unknown
// for now.
func (e *ExternalNATS) learnSizes(ctx context.Context, stream string, subjects map[string]uint64) {
	b := &e.usage
	asked := 0
	for _, subj := range slices.Sorted(maps.Keys(subjects)) {
		key, ok := natsTopicKey(e.topo.Prefix, subj)
		if !ok || b.meanSize(key) > 0 {
			continue
		}
		if asked++; asked > budgetLearnPerReading {
			return
		}
		payload, ok := e.lastPayload(ctx, stream, subj)
		if !ok {
			continue
		}
		size := &atomic.Int64{}
		size.Store(messageSize(subj, payload))
		b.sizes.LoadOrStore(key, size)
	}
}

// lastPayload is the size of the last message stream holds on subj, false
// when it holds none or could not say. It asks the stream itself (the
// message-get request the wavehouse user is granted per stream), as an SSE
// replay's read of the waiting rows does.
func (e *ExternalNATS) lastPayload(ctx context.Context, stream, subj string) (int, bool) {
	body, err := json.Marshal(struct {
		LastBySubject string `json:"last_by_subj"`
	}{subj})
	if err != nil {
		return 0, false
	}
	m, err := e.nc.RequestWithContext(ctx, e.apiPrefix+"STREAM.MSG.GET."+stream, body)
	if err != nil {
		return 0, false
	}
	var resp struct {
		Message *struct {
			Data []byte `json:"data"`
		} `json:"message"`
	}
	if err := json.Unmarshal(m.Data, &resp); err != nil || resp.Message == nil {
		return 0, false
	}
	return len(resp.Message.Data), true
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
				refused[id] = "over an even share of nearly full partition " + name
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
