package mq

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// The deferred queue of the external broker (Deferrer, #702). A shard durable
// caps the rows it has delivered and not yet had acked, max_ack_pending, for
// every table of the shard together, and a row handed back with a delay keeps
// its place under that cap. So the rows of a table whose ClickHouse cannot
// take them are moved instead: stored on the deferred stream, a work queue the
// operator creates beside the partitions, under <prefix>.deferred.<topic key>,
// and acked off their shard. They are read back through a consumer per table,
// which WaveHouse creates and which expires once idle: a table's consumer
// filters on that table alone, so the rows of one that is still refused hold
// back nothing but themselves.
//
// A table's consumer delivers to one process at a time: it pins its reader as
// a shard durable does (pinned_client), so two processes that both believe
// the table's shard theirs cannot each be given part of its rows. Nothing
// unpins it. The pin lapses once its holder has not fetched for the ack wait
// and a margin, and by then every row that holder was given and did not
// settle (it crashed, its hand-back was lost) is due for redelivery: the
// next reader starts from the table's oldest row.

const (
	// deferredIDPrefix leads the Nats-Msg-Id a row is deferred under, then
	// where the row was on its partition: deferring a redelivery of a row
	// already deferred is a duplicate the deferred stream drops.
	deferredIDPrefix = "deferred."
	// deferredConsumerPrefix leads the name of a table's deferred consumer,
	// then a hash of its topic key: a name cannot hold the key's dots.
	deferredConsumerPrefix = "deferred-"
	// deferredInactiveThreshold is how long the server keeps a table's
	// deferred consumer no one fetches from, which is all that removes one.
	// A table whose ClickHouse stays away is fetched once a backoff at most
	// (ingest.retry_backoff_max, 30 s in the seed), so it is long; a consumer
	// that expires anyway is created again by the next fetch, with every row
	// of the table to deliver.
	deferredInactiveThreshold = 2 * time.Hour
	// deferredMaxAckPending caps the rows of one table fetched and not yet
	// settled. Its reader fetches a batch and settles it, written or handed
	// back, before the next, so it is a backstop no reader reaches.
	deferredMaxAckPending = 10_000
	// deferredPinMargin is how much longer than the ack wait a table's
	// consumer stays its reader's after that reader's last fetch: the server
	// redelivers on a timer of its own, so a row is due again a little after
	// its ack wait, and the next reader must not come before it.
	deferredPinMargin = 5 * time.Second
	// deferredFetchWait is how long a fetch waits for rows. A pinned
	// consumer's pull names its group, which the client's no-wait fetch
	// cannot, so the fetch is a short one: a table with fewer rows ready
	// than asked for, or another reader's, costs this long. The client ends
	// the wait itself if the server does not.
	deferredFetchWait = 100 * time.Millisecond
	// deferredWindow is how many rows of one Defer are in flight at once.
	deferredWindow = 256
)

var _ Deferrer = (*ExternalNATS)(nil)

// deferredConsumerName is the durable a table's deferred rows are read through.
func deferredConsumerName(key string) string {
	sum := sha256.Sum256([]byte(key))
	return deferredConsumerPrefix + hex.EncodeToString(sum[:16])
}

// tableKey is the topic key of topic's table, its scope left out.
func tableKey(topic Topic) (string, error) {
	topic.Scope = ""
	return subject("", topic)
}

// Defer stores each of msgs on the deferred stream under its topic, in order,
// a window at a time, the whole call bounded by the topology's
// PublishTimeout. It sends no window after one with a row the stream did not
// store, and reports every row it did store, those behind a refused one of
// their window included. The rows keep the time their partition accepted them
// and the trace context they were published with. It never creates anything.
//
// The bound holds whatever the connection does, as the history's does
// (historyWriter.record): handing a row to the client can itself block on a
// socket that has stalled, so the rows are submitted on a goroutine of their
// own, and a call still held in a publish at the timeout returns without it,
// reporting no row stored. One the stream did store then comes back from its
// shard: deferred again, the stream drops it as a duplicate; written from
// there instead, because its ClickHouse is back, it is written twice, as
// after any publish whose outcome is not known.
func (e *ExternalNATS) Defer(ctx context.Context, msgs []*Message) (stored []bool, err error) {
	if len(msgs) == 0 {
		return []bool{}, nil
	}
	rows := make([]*nats.Msg, len(msgs))
	for i, m := range msgs {
		if m.origin == "" {
			return make([]bool, len(msgs)), fmt.Errorf("defer: message %d on %s did not come off the ingest queue", i, m.topicKey)
		}
		out := nats.NewMsg(e.topo.Prefix + ".deferred." + m.topicKey)
		out.Data = m.Data
		headers := Headers{}
		if m.Ctx != nil {
			observability.InjectHeaders(m.Ctx, headers)
		}
		out.Header = nats.Header(headers)
		out.Header.Set(idempotencyHeader, deferredIDPrefix+m.origin)
		if !m.accepted.IsZero() {
			out.Header.Set(acceptedHeader, m.accepted.UTC().Format(time.RFC3339Nano))
		}
		rows[i] = out
	}
	spanCtx, end := beginPublish(ctx, publishKindDeferred)
	defer func() { end(1, err) }()
	hardCtx, stop := context.WithTimeout(spanCtx, e.topo.PublishTimeout)
	defer stop()
	submitCtx, cancel := context.WithTimeout(hardCtx, e.topo.PublishTimeout-e.topo.PublishTimeout/recordSlack)
	defer cancel()

	type outcome struct {
		stored []bool
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		defer observability.Crash("mq_deferred")
		stored, err := e.submitDeferred(submitCtx, rows)
		if err != nil && !errors.Is(err, jetstream.ErrAsyncPublishTimeout) && ctx.Err() == nil {
			// Here, inside the bound: naming the failure may ask the
			// server about the stream.
			err = e.publishError(e.deferred, err)
		}
		done <- outcome{stored, err}
	}()
	select {
	case o := <-done:
		stored, err = o.stored, o.err
	case <-hardCtx.Done():
		// Still inside a publish: nothing says which rows were stored, so
		// none is reported as stored, and the submitter keeps its own slice.
		stored, err = make([]bool, len(msgs)), fmt.Errorf("%w: the deferred write did not return: %w", ErrUnavailable, hardCtx.Err())
	}
	if err == nil {
		return stored, nil
	}
	if ctx.Err() != nil {
		return stored, fmt.Errorf("defer: %w", ctx.Err())
	}
	if errors.Is(err, jetstream.ErrAsyncPublishTimeout) {
		err = fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	kept := 0
	for _, ok := range stored {
		if ok {
			kept++
		}
	}
	return stored, fmt.Errorf("defer: %d of %d rows not stored: %w", len(rows)-kept, len(rows), err)
}

// submitDeferred is Defer's work: it publishes rows in order, a window at a
// time, waits for each window's answers, and stops after a window with a row
// the stream did not store, or once ctx is done. It returns which rows were
// stored, and the first reason one was not.
func (e *ExternalNATS) submitDeferred(ctx context.Context, rows []*nats.Msg) (stored []bool, err error) {
	stored = make([]bool, len(rows))
	deadline, _ := ctx.Deadline()
	opts := []jetstream.PublishOpt{jetstream.WithExpectStream(e.deferred), jetstream.WithRetryAttempts(0)}
	for next := 0; next < len(rows) && err == nil; {
		window := rows[next:min(len(rows), next+deferredWindow)]
		futures := make([]jetstream.PubAckFuture, 0, len(window))
		for _, out := range window {
			if err = ctx.Err(); err != nil {
				break // canceled: nothing more is started
			}
			wait := time.Until(deadline)
			if wait <= 0 {
				err = context.DeadlineExceeded
				break
			}
			f, perr := e.deferredJS.PublishMsgAsync(out, append(opts, jetstream.WithStallWait(wait))...)
			if perr != nil {
				err = perr
				break
			}
			futures = append(futures, f)
		}
		// Every answer is waited for while ctx lasts, so a later Defer does
		// not find this one's rows still in flight.
		for i, f := range futures {
			var ferr error
			select {
			case <-f.Ok():
			case ferr = <-f.Err():
			case <-ctx.Done():
				ferr = ctx.Err()
			}
			if ferr == nil {
				stored[next+i] = true
			} else if err == nil {
				err = ferr
			}
		}
		next += len(window)
	}
	return stored, err
}

// deferredConsumer is the consumer table's deferred rows are read through,
// created if the server has none: explicit acks, the worker's ack wait
// (mq.ack_wait), a filter on the table's subjects alone, and one pinned
// reader. The handle is this process's own for the table, and carries its
// pin id.
func (e *ExternalNATS) deferredConsumer(ctx context.Context, key string) (jetstream.Consumer, error) {
	if c, ok := e.deferredConsumers.Load(key); ok {
		return c.(jetstream.Consumer), nil
	}
	c, err := e.js.CreateOrUpdateConsumer(ctx, e.deferred, jetstream.ConsumerConfig{
		Durable:           deferredConsumerName(key),
		Description:       "WaveHouse: deferred rows of " + key,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           e.topo.AckWait,
		MaxDeliver:        -1,
		MaxAckPending:     deferredMaxAckPending,
		FilterSubjects:    natsDeferredFilters(e.topo.Prefix, key),
		InactiveThreshold: deferredInactiveThreshold,
		PriorityPolicy:    jetstream.PriorityPolicyPinned,
		PriorityGroups:    []string{natsPriorityGroup},
		PinnedTTL:         e.topo.AckWait + deferredPinMargin,
	})
	if err != nil {
		return nil, fmt.Errorf("deferred consumer of %s: %w", key, e.apiError(err))
	}
	e.deferredConsumers.Store(key, c)
	return c, nil
}

// deferredConsumerGone reports a fetch or a read that failed because the
// table's consumer is no longer on the server: it expired, or its stream's
// leader has not got it yet.
func deferredConsumerGone(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrConsumerDeleted) ||
		errors.Is(err, nats.ErrNoResponders)
}

// FetchDeferred implements Deferrer. A table's consumer outlives its rows,
// and expires once idle (deferredInactiveThreshold).
func (e *ExternalNATS) FetchDeferred(ctx context.Context, table Topic, limit int) ([]*Message, bool, error) {
	key, err := tableKey(table)
	if err != nil {
		return nil, false, err
	}
	var msgs []*Message
	for attempt := 0; ; attempt++ {
		c, err := e.deferredConsumer(ctx, key)
		if err != nil {
			if ctx.Err() != nil {
				return nil, false, nil // the caller is out of time
			}
			return nil, false, err
		}
		read := e.deferredRead(key)
		var info *jetstream.ConsumerInfo
		if !read.reading(e.topo.AckWait + deferredPinMargin) {
			// Not the table's reader of late: rows a reader was given and
			// has not settled, and that may not be due yet, come first.
			if info, err = c.Info(ctx); err == nil && read.held(info, e.topo.AckWait+deferredPinMargin, time.Now()) {
				return nil, false, nil
			}
		}
		if err == nil {
			var lost bool
			if msgs, lost, err = e.fetchDeferred(ctx, c, limit); lost {
				read.lost()
			}
		}
		if err == nil && len(msgs) > 0 {
			read.got()
			return msgs, false, nil
		}
		if err == nil && ctx.Err() != nil {
			return nil, false, nil // the caller is out of time: not known to be drained
		}
		if err == nil {
			info, err = c.Info(ctx)
		}
		switch {
		case err == nil:
			// A drained table keeps its consumer, which expires once idle:
			// deleting it on a look that found it empty could take it from
			// under a reader given a row since.
			return nil, info.NumPending == 0 && info.NumAckPending == 0, nil
		case ctx.Err() != nil:
			return nil, false, nil
		case deferredConsumerGone(err) && attempt == 0:
			e.deferredConsumers.CompareAndDelete(key, c)
		default:
			return nil, false, fmt.Errorf("deferred rows of %s: %w", key, e.apiError(err))
		}
	}
}

// fetchDeferred takes up to limit rows c has ready for this process, waiting
// deferredFetchWait for them at most, or what ctx has left if that is less.
// It has none for a process that is not the consumer's pinned reader, and
// none for one whose pin has lapsed and gone to another: lost then says so,
// and the client forgets the pin id, so its next fetch asks afresh.
func (e *ExternalNATS) fetchDeferred(ctx context.Context, c jetstream.Consumer, limit int) (msgs []*Message, lost bool, err error) {
	wait := deferredFetchWait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline))
	}
	if ctx.Err() != nil || wait <= 0 {
		return nil, false, nil
	}
	// The server's wait is what ctx bounds, never the client's reading: a
	// row the server sent is read here even when ctx ends on its way, or it
	// would be lost until its ack wait, and the rows behind it read first.
	// The client reads until the server says the pull is over, a second past
	// its wait at most.
	batch, err := c.Fetch(limit, jetstream.FetchMaxWait(wait), jetstream.FetchPriorityGroup(natsPriorityGroup))
	if err != nil {
		return nil, false, err
	}
	base := context.WithoutCancel(ctx)
	for m := range batch.Messages() {
		key, ok := natsTopicKey(e.topo.Prefix, m.Subject())
		if !ok {
			key = m.Subject()
		}
		msg := newMessage(observability.ExtractHeaders(base, m.Headers()), key, m.Data(), time.Now(), m.DoubleAck, m.Ack, m.Nak, WithNakDelay(m.NakWithDelay))
		msg.accepted = acceptedAt(m)
		msgs = append(msgs, msg)
	}
	err = batch.Error()
	lost = errors.Is(err, jetstream.ErrPinIDMismatch)
	if err != nil && len(msgs) == 0 && !lost && !errors.Is(err, nats.ErrTimeout) {
		return nil, false, err
	}
	return msgs, lost, nil
}

// deferredRead is what this process knows of its reading of one table's
// deferred rows. The pin keeps two processes from being given rows at once,
// but the server drops a pin when the consumer's leader changes, with the
// last reader's unsettled rows not yet due. So a process that has not been
// the table's reader of late looks before it fetches (held).
type deferredRead struct {
	mu sync.Mutex
	// rows is when this process was last given rows of the table.
	rows time.Time
	// undated is when it first found rows given out with no time of the
	// last delivery to go by, zero when it last found none such (held),
	// and undatedSeen when it last found them so.
	undated, undatedSeen time.Time
}

// held reports whether a process that is not the consumer's reader of late
// must leave it alone: it has rows given out and not settled, and gave one
// out less than wait ago, so one of them may not be due again yet. Once wait
// has passed since its last delivery, every such row is due, whoever holds
// it, and is delivered ahead of the rows behind it. The server counts a row
// handed back as given out until it is delivered again, so the count alone
// would hold a table for rows that are due already. Both times are the
// server's.
//
// A server that has restarted, or a leader that caught up from a snapshot,
// knows the rows given out and not when: the process then waits wait from
// when it first saw them, at now on its own clock.
func (r *deferredRead) held(info *jetstream.ConsumerInfo, wait time.Duration, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	last := info.Delivered.Last
	switch {
	case info.NumAckPending == 0:
		r.undated = time.Time{}
		return false
	case last != nil:
		r.undated = time.Time{}
		return info.TimeStamp.Sub(*last) < wait
	case r.undated.IsZero() || now.Sub(r.undatedSeen) >= wait:
		// The first sight of them, or the first in so long that the rows
		// seen before are not these: a wait in progress looks every few
		// seconds.
		r.undated, r.undatedSeen = now, now
		return true
	case now.Sub(r.undated) < wait:
		r.undatedSeen = now
		return true
	}
	r.undated = time.Time{}
	return false
}

func (e *ExternalNATS) deferredRead(key string) *deferredRead {
	r, _ := e.deferredReads.LoadOrStore(key, &deferredRead{})
	return r.(*deferredRead)
}

// reading reports whether the process was given rows within the pin's time.
func (r *deferredRead) reading(within time.Duration) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return !r.rows.IsZero() && time.Since(r.rows) < within
}

func (r *deferredRead) got() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows, r.undated = time.Now(), time.Time{}
}

// lost is a fetch the server refused as another reader's.
func (r *deferredRead) lost() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rows = time.Time{}
}

// HasDeferred implements Deferrer: whether the stream holds a row on either
// of the table's subjects, by two reads of its state that create nothing.
func (e *ExternalNATS) HasDeferred(ctx context.Context, table Topic) (bool, error) {
	key, err := tableKey(table)
	if err != nil {
		return false, err
	}
	s, err := e.js.Stream(ctx, e.deferred)
	if err != nil {
		return false, fmt.Errorf("deferred stream %s: %w", e.deferred, e.apiError(err))
	}
	if s.CachedInfo().State.Msgs == 0 {
		return false, nil
	}
	for _, filter := range natsDeferredFilters(e.topo.Prefix, key) {
		info, err := s.Info(ctx, jetstream.WithSubjectFilter(filter))
		if err != nil {
			return false, fmt.Errorf("deferred stream %s: %w", e.deferred, e.apiError(err))
		}
		if len(info.State.Subjects) > 0 {
			return true, nil
		}
	}
	return false, nil
}

// DeferredTables implements Deferrer: the tables of the subjects the deferred
// stream has rows on, by one read of the stream's state.
func (e *ExternalNATS) DeferredTables(ctx context.Context) ([]Topic, error) {
	s, err := e.js.Stream(ctx, e.deferred)
	if err != nil {
		return nil, fmt.Errorf("deferred stream %s: %w", e.deferred, e.apiError(err))
	}
	if s.CachedInfo().State.Msgs == 0 {
		return nil, nil
	}
	info, err := s.Info(ctx, jetstream.WithSubjectFilter(natsDeferredSubjects(e.topo.Prefix)))
	if err != nil {
		return nil, fmt.Errorf("deferred stream %s: %w", e.deferred, e.apiError(err))
	}
	seen := map[Topic]struct{}{}
	for subj := range info.State.Subjects {
		key, ok := natsTopicKey(e.topo.Prefix, subj)
		if !ok {
			continue
		}
		t := parseTopicKey(key)
		if t.Tenant == "" {
			continue
		}
		t.Scope = ""
		seen[t] = struct{}{}
	}
	tables := slices.Collect(maps.Keys(seen))
	slices.SortFunc(tables, func(a, b Topic) int {
		if c := strings.Compare(string(a.Tenant), string(b.Tenant)); c != 0 {
			return c
		}
		return strings.Compare(a.Table, b.Table)
	})
	return tables, nil
}

// DeferredUnit implements Deferrer: the shard durable of the partition table
// lives in, by the name IngestUnits gives it.
func (e *ExternalNATS) DeferredUnit(table Topic) string {
	p, s := natsRoute(table, e.topo.Partitions, e.topo.Shards)
	return natsUnit{stream: e.partitions[p], durable: natsShardDurable(e.topo.IngestConsumer, s)}.id()
}
