package mq

import (
	"context"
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
// process that publishes samples what waits on the partitions, a tenant at a
// time, and refuses the publishes of a tenant over its mq.max_bytes_gb with
// ErrQueueFull, which is that tenant's 503 and no other's.
//
// The server reports a stream's bytes, and its messages per subject, not its
// bytes per subject. A partition's bytes are shared out among its subjects by
// each one's messages times the mean size of what this process has published
// to it; a subject it has published nothing to counts at the partition's
// mean. The shares always add up to the partition's real bytes.

const (
	// budgetSampleEvery is how often a publishing process reads what waits
	// on the partitions. A tenant can pass its budget by what is published
	// in between.
	budgetSampleEvery = 2 * time.Second
	// budgetSampleTimeout bounds one reading.
	budgetSampleTimeout = 5 * time.Second
	// budgetSizeWeight is the weight, as a divisor, a publish has in a
	// topic's mean size.
	budgetSizeWeight = 8
)

// tenantBudgets is the external broker's reading of each tenant's waiting
// bytes, and what it has said of them.
type tenantBudgets struct {
	// publishes is set by the first Publish: a process that publishes
	// nothing reads nothing.
	publishes atomic.Bool
	// waiting is the last reading, bytes by tenant, replaced whole.
	waiting atomic.Pointer[map[tenant.ID]int64]
	// sizes is the mean size of this process's publishes, by topic key.
	sizes sync.Map // string → *atomic.Int64
	// streams is the partitions' handles, by stream name. Under mu, as are
	// over and unfenced.
	mu      sync.Mutex
	streams map[string]jetstream.Stream
	// over is the tenants last found over budget, for the log.
	over map[tenant.ID]bool
	// unfenced is how many tenants' budgets were last found no smaller than
	// a partition, for the log.
	unfenced int
}

// noteSize counts one publish of size bytes toward key's mean.
func (b *tenantBudgets) noteSize(key string, size int) {
	v, ok := b.sizes.Load(key)
	if !ok {
		first := &atomic.Int64{}
		first.Store(int64(size))
		if v, ok = b.sizes.LoadOrStore(key, first); !ok {
			return
		}
	}
	mean := v.(*atomic.Int64)
	old := mean.Load()
	mean.Store(old + (int64(size)-old)/budgetSizeWeight)
}

// meanSize is the mean size of this process's publishes to key, 0 for none.
func (b *tenantBudgets) meanSize(key string) int64 {
	if v, ok := b.sizes.Load(key); ok {
		return v.(*atomic.Int64).Load()
	}
	return 0
}

// overBudget refuses a publish for id while its waiting rows are over its
// budget, as last read. A tenant with no budget recorded, and any tenant
// before the first reading, is not refused.
func (e *ExternalNATS) overBudget(id tenant.ID) error {
	budget := e.MaxBytes(id)
	waiting := e.usage.waiting.Load()
	if budget <= 0 || waiting == nil {
		return nil
	}
	if held := (*waiting)[id]; held > budget {
		return fmt.Errorf("%w: tenant %s has about %d bytes waiting to be written, over its mq.max_bytes_gb budget of %d", ErrQueueFull, id, held, budget)
	}
	return nil
}

// shareBytes splits a partition's bytes among the tenants of its subjects:
// each subject's share is its messages times its mean size, a subject of no
// known size counting at the partition's mean, scaled so the shares add up
// to bytes. subjects is messages by subject; size is a subject's mean size,
// 0 when unknown, and owner its tenant, false for a subject that is no
// tenant's topic.
func shareBytes(into map[tenant.ID]int64, bytes, msgs uint64, subjects map[string]uint64, size func(subj string) int64, owner func(subj string) (tenant.ID, bool)) {
	if bytes == 0 || msgs == 0 {
		return
	}
	mean := float64(bytes) / float64(msgs)
	weights := make(map[tenant.ID]float64)
	var total float64
	for subj, n := range subjects {
		id, ok := owner(subj)
		if !ok {
			continue
		}
		each := float64(size(subj))
		if each <= 0 {
			each = mean
		}
		w := float64(n) * each
		weights[id] += w
		total += w
	}
	if total <= 0 {
		return
	}
	for id, w := range weights {
		into[id] += int64(float64(bytes) * w / total)
	}
}

// sampleBudgets reads what waits on every partition and replaces the
// reading. A partition that cannot be read leaves the last reading as it is:
// half a reading would let a tenant through, or refuse one, on what the
// other half held.
func (e *ExternalNATS) sampleBudgets() {
	if !e.usage.publishes.Load() || !e.nc.IsConnected() {
		return
	}
	ctx, cancel := context.WithTimeout(e.stopping, budgetSampleTimeout)
	defer cancel()
	b := &e.usage
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.streams == nil {
		b.streams = make(map[string]jetstream.Stream)
	}
	waiting := make(map[tenant.ID]int64)
	smallest := int64(0)
	filter := e.topo.Prefix + ".ingest.>"
	for _, name := range slices.Compact(slices.Sorted(slices.Values(e.partitions))) {
		s := b.streams[name]
		if s == nil {
			var err error
			if s, err = e.js.Stream(ctx, name); err != nil {
				slog.Debug("mq: could not read a partition for the tenant budgets; the last reading stands", "component", "nats", "stream", name, "error", err)
				return
			}
			b.streams[name] = s
		}
		info, err := s.Info(ctx, jetstream.WithSubjectFilter(filter))
		if err != nil {
			delete(b.streams, name)
			slog.Debug("mq: could not read a partition for the tenant budgets; the last reading stands", "component", "nats", "stream", name, "error", err)
			return
		}
		if limit := info.Config.MaxBytes; limit > 0 && (smallest == 0 || limit < smallest) {
			smallest = limit
		}
		shareBytes(waiting, info.State.Bytes, info.State.Msgs, info.State.Subjects,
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
	}
	b.waiting.Store(&waiting)
	e.reportBudgets(waiting, smallest)
}

// reportBudgets logs the tenants that went over their budget or came back
// under it since the last reading, and how many budgets are no smaller than
// the smallest partition (smallest, 0 for no limit) when that has changed:
// such a tenant fills a partition before its budget refuses it. Under
// usage.mu.
func (e *ExternalNATS) reportBudgets(waiting map[tenant.ID]int64, smallest int64) {
	b := &e.usage
	over := make(map[tenant.ID]bool)
	unfenced := 0
	e.budgets.Range(func(k, v any) bool {
		id, budget := k.(tenant.ID), v.(int64)
		if budget <= 0 {
			return true
		}
		if smallest > 0 && budget >= smallest {
			unfenced++
		}
		if waiting[id] > budget {
			over[id] = true
		}
		return true
	})
	for _, id := range slices.Sorted(maps.Keys(over)) {
		if !b.over[id] {
			slog.Warn("mq: a tenant's waiting rows are over its mq.max_bytes_gb; its ingest is refused until they are under it again",
				"component", "nats", "tenant", id.String(), "waiting_bytes", waiting[id], "budget_bytes", e.MaxBytes(id))
		}
	}
	for _, id := range slices.Sorted(maps.Keys(b.over)) {
		if !over[id] {
			slog.Info("mq: a tenant's waiting rows are under its mq.max_bytes_gb again", "component", "nats", "tenant", id.String())
		}
	}
	b.over = over
	if unfenced != b.unfenced {
		if unfenced > 0 {
			slog.Warn("mq: tenants have an mq.max_bytes_gb no smaller than a partition's max_bytes; one of them can fill a partition, and so refuse its other tenants, before its own budget refuses it",
				"component", "nats", "tenants", unfenced, "smallest_partition_bytes", smallest)
		}
		b.unfenced = unfenced
	}
}
