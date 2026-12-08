package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The replay, the same on both brokers. An event the broker holds is in one of
// two places: on its ingest stream, a work queue, until the worker has written
// it, and from then on in the history stream, for as long as that keeps it.
// The worker records it in the history before it acks it off the queue, so
// one the history took is never in neither while the history keeps it. A
// replay reads the history, then the queue, then what reached the history
// while it read the queue: an event that moved meanwhile is sent twice, and
// none the history still keeps is missed. One that reaches the history after
// the first read, and that the history lets go before the last, by its age or
// its size limit, can be missed.

const (
	// replayPullWait bounds one read of a replay — a pull of history rows the
	// server has already counted, or one answer to a read of the queue — and
	// replayBatch is how many rows one read asks for: a replay is a round trip
	// per batch, not per event.
	replayPullWait = 2 * time.Second
	replayBatch    = 256
	// replayEmptyFetches is how many fetches in a row may bring nothing while
	// the history still counts rows for the replay, before the replay gives
	// up: a history slow to answer is not one that has no more.
	replayEmptyFetches = 3
	// replayInactiveThreshold is how long the server keeps the history
	// consumer of a replay whose process went away. It also has to outlast
	// sending one fetched batch to a slow SSE client, since no pull is waiting
	// meanwhile; a finished replay deletes its own.
	replayInactiveThreshold = time.Minute
	// jsErrNoMessage is the server's answer to a message get nothing matches.
	jsErrNoMessage jetstream.ErrorCode = 10037
)

// replaySource is where one topic's events are replayed from.
type replaySource struct {
	nc *nats.Conn
	js jetstream.JetStream
	// apiPrefix is the JetStream API's subject prefix, the domain's if set.
	apiPrefix string
	// history is the stream the topic's written events are in, under
	// historySubject; queues the ingest streams its waiting ones can be on.
	history, historySubject string
	queues                  []replayQueue
	// consumer is the template of the consumers the history is read through:
	// ack-less and expiring once idle.
	consumer jetstream.ConsumerConfig
	// putsBack is a broker that stores a waiting row again at the end of its
	// queue (the external one, putback.go): a replay then reads what the
	// queues stored while it read them too (movedOn).
	putsBack bool
}

// replayQueue is an ingest stream and the subject, or the wildcard, a topic's
// waiting events are under in it. An optional one is a stream its owner may
// delete once it has drained: gone, it holds nothing to replay.
type replayQueue struct {
	stream, subject string
	optional        bool
}

// replay sends the topic's events accepted at or after since: the written
// ones the history holds, in the order they were written, then the ones
// waiting on the queue, in the order they were accepted, then the ones written
// meanwhile. It ends when send returns false or everything stored when it
// began has been sent. A queue that cannot be read does not cost the history:
// the written events and the other queues' are still sent, and the error says
// whose waiting events were not.
func (r replaySource) replay(ctx context.Context, since time.Time, send func(data []byte) bool) error {
	// What the queues store from here on is not sent: the live feed carries it.
	lasts := make([]uint64, len(r.queues))
	var unread []error
	for i, q := range r.queues {
		queue, err := r.js.Stream(ctx, q.stream)
		if q.optional && errors.Is(err, jetstream.ErrStreamNotFound) {
			continue // deleted: nothing waits there, and its last stays 0
		}
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			// Its last stays 0, so its waiting events are skipped below.
			unread = append(unread, fmt.Errorf("replay: ingest stream %s: its waiting events were not read: %w", q.stream, err))
			continue
		}
		lasts[i] = queue.CachedInfo().State.LastSeq
	}
	hist, err := r.js.Stream(ctx, r.history)
	if err != nil {
		return fmt.Errorf("replay: history stream %s: %w", r.history, err)
	}
	// Everything the history stores from here on is read after the queues.
	read := hist.CachedInfo().State.LastSeq

	start := r.consumer
	if since.IsZero() {
		start.DeliverPolicy = jetstream.DeliverAllPolicy
	} else {
		start.DeliverPolicy, start.OptStartTime = jetstream.DeliverByStartTimePolicy, &since
	}
	if more, err := r.written(ctx, start, since, send); err != nil || !more {
		return err
	}
	for i, q := range r.queues {
		more, err := r.waiting(ctx, q, 0, lasts[i], since, send)
		if err == nil && more && r.putsBack && lasts[i] > 0 {
			more, err = r.movedOn(ctx, q, lasts[i], since, send)
		}
		switch {
		case err == nil && !more:
			return nil
		case err == nil:
		case ctx.Err() != nil:
			return ctx.Err()
		case q.optional && r.gone(ctx, q.stream):
			// Deleted while it was read: what it held was written first.
		default:
			unread = append(unread, fmt.Errorf("replay: ingest stream %s: its waiting events were not all read: %w", q.stream, err))
		}
	}

	info, err := hist.Info(ctx)
	if err != nil {
		return fmt.Errorf("replay: history stream %s: %w", r.history, err)
	}
	if info.State.LastSeq != read { // else nothing was written while the queue was read
		rest := r.consumer
		rest.DeliverPolicy, rest.OptStartSeq = jetstream.DeliverByStartSequencePolicy, read+1
		if more, err := r.written(ctx, rest, since, send); err != nil || !more {
			return err
		}
	}
	return errors.Join(unread...)
}

// written sends the topic's history rows cfg starts at that were accepted at
// or after since, through a consumer of its own, deleted when done. It reads
// the rows the server counted when the consumer was created, not the ones
// stored after. A fetch that brings nothing ends it only when the consumer
// has nothing left to deliver, which is the history's age limit taking the
// rest; one that brings nothing while rows remain is tried again, and after
// replayEmptyFetches of them the replay fails rather than pass for caught up.
// more is false once send has returned false.
func (r replaySource) written(ctx context.Context, cfg jetstream.ConsumerConfig, since time.Time, send func(data []byte) bool) (more bool, err error) {
	cfg.FilterSubject = r.historySubject
	cons, err := r.js.CreateConsumer(ctx, r.history, cfg)
	if err != nil {
		return false, fmt.Errorf("replay consumer: %w", err)
	}
	defer r.dropConsumer(cons.CachedInfo().Name)

	remaining := cons.CachedInfo().NumPending
	empty := 0
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		batch, err := cons.Fetch(int(min(remaining, replayBatch)), jetstream.FetchMaxWait(replayPullWait)) //nolint:gosec // capped
		if err != nil {
			return false, fmt.Errorf("replay fetch: %w", err)
		}
		got := 0
		for msg := range batch.Messages() {
			got++
			remaining--
			if !since.IsZero() && acceptedAt(msg).Before(since) {
				continue // written since, but accepted before
			}
			if !send(msg.Data()) {
				return false, nil
			}
			if err := r.usable(ctx); err != nil {
				return false, err
			}
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) {
			return false, fmt.Errorf("replay fetch: %w", err)
		}
		if got > 0 {
			empty = 0
			continue
		}
		// Nothing came. A pull that raced the connection closing ends that
		// way; so does a history that dropped what was left (its age limit),
		// which is caught up; and so does one that was slow to answer, which
		// is not. The consumer says how many rows it still has to deliver.
		if !r.nc.IsConnected() {
			return false, fmt.Errorf("replay fetch: %w", nats.ErrConnectionClosed)
		}
		left, err := cons.Info(ctx)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return false, cerr
			}
			return false, fmt.Errorf("replay consumer: %w", err)
		}
		if left.NumPending == 0 {
			return true, nil
		}
		if empty++; empty >= replayEmptyFetches {
			return false, fmt.Errorf("replay fetch: the history delivered nothing in %d fetches with %d rows left to read", empty, left.NumPending)
		}
		remaining = min(remaining, left.NumPending)
	}
	return true, nil
}

// gone reports whether stream no longer exists.
func (r replaySource) gone(ctx context.Context, stream string) bool {
	_, err := r.js.Stream(ctx, stream)
	return errors.Is(err, jetstream.ErrStreamNotFound)
}

// usable reports why a replay under way cannot go on: its context is done, or
// the connection is closing, which a read can otherwise pass for caught up.
func (r replaySource) usable(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.nc.IsClosed() || r.nc.IsDraining() {
		return fmt.Errorf("replay: %w", nats.ErrConnectionClosed)
	}
	return nil
}

// dropConsumer deletes a finished replay's consumer rather than leaving it to
// expire, best effort.
func (r replaySource) dropConsumer(name string) {
	if !r.nc.IsConnected() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = r.js.DeleteConsumer(ctx, r.history, name)
}

// msgGetRequest is a read of a stream's messages with no consumer: the next
// one on a subject at or after a sequence or a time, or with Batch, on a
// stream that allows direct gets, up to that many of them.
type msgGetRequest struct {
	Seq       uint64     `json:"seq,omitempty"`
	NextFor   string     `json:"next_by_subj,omitempty"`
	Batch     int        `json:"batch,omitempty"`
	StartTime *time.Time `json:"start_time,omitempty"`
}

// nextFrom is a read of subject starting where since says, or at the first
// message for none.
func nextFrom(subject string, since time.Time) msgGetRequest {
	if since.IsZero() {
		return msgGetRequest{Seq: 1, NextFor: subject}
	}
	return msgGetRequest{StartTime: &since, NextFor: subject}
}

// waiting sends the topic's events still on ingest stream q that the queue
// accepted at or after since, up to sequence last, its newest when the replay
// began. The stream is read from the rows it stored at or after since, and a
// row among them that was put back on its partition (putback.go), accepted
// before since and stored again after, is left out (acceptedBefore). A work queue takes no second consumer, so they are read by direct
// get, a batch a request, which any replica may answer; one that trails the
// leader has not got the newest rows yet, and they were accepted before the
// replay began, so no live event will carry them. So the leader is asked last
// for whatever follows the last row read. more is false once send has returned
// false.
//
// With from set, the read starts at that sequence instead and sends only the
// rows that were put back (movedOn).
func (r replaySource) waiting(ctx context.Context, q replayQueue, from, last uint64, since time.Time, send func(data []byte) bool) (more bool, err error) {
	if last == 0 {
		return true, nil
	}
	first := nextFrom(q.subject, since)
	skip := func(hdr nats.Header) bool { return acceptedBefore(hdr, since) }
	if from > 0 {
		first = msgGetRequest{Seq: from, NextFor: q.subject}
		skip = func(hdr nats.Header) bool { return hdr.Get(acceptedHeader) == "" || acceptedBefore(hdr, since) }
	}
	inbox := r.nc.NewInbox()
	replies, err := r.nc.SubscribeSync(inbox)
	if err != nil {
		return false, fmt.Errorf("replay: %w", err)
	}
	defer func() { _ = replies.Unsubscribe() }()

	req := first
	var cursor uint64 // the last sequence read
	for {
		req.Batch = replayBatch
		read, pending, done, err := r.directGet(ctx, q.stream, replies, inbox, req, last, skip, send)
		if err != nil {
			return false, err
		}
		if done {
			return false, nil
		}
		if read > 0 {
			cursor = read
		}
		// A replica that answered with a row past last has every row up to it.
		if pending == 0 || read == 0 || read > last {
			break
		}
		req = msgGetRequest{Seq: read + 1, NextFor: q.subject}
	}

	req = first
	if cursor > 0 {
		req = msgGetRequest{Seq: cursor + 1, NextFor: q.subject}
	}
	for {
		seq, data, hdr, found, err := r.leaderGet(ctx, q.stream, req)
		if err != nil {
			return false, err
		}
		if !found || seq > last {
			return true, nil
		}
		if !skip(hdr) && !send(data) {
			return false, nil
		}
		if err := r.usable(ctx); err != nil {
			return false, err
		}
		req = msgGetRequest{Seq: seq + 1, NextFor: q.subject}
	}
}

// replayMovedPasses is how many times a replay reads what a queue stored
// while it was being read (movedOn).
const replayMovedPasses = 3

// movedOn sends the topic's waiting events that were put back on q (the
// external broker's putback.go) after the replay began, past sequence last,
// where waiting stopped: a row stored again at the end of its partition
// before waiting reached it, and acked where it was, was not sent, and the
// live feed drops its copy. So the rows the queue stored since are read too,
// and the copies among them sent. A row waiting had already sent and that
// was put back afterwards is sent again; a replay may repeat an event, and
// must not miss one. The read is repeated over what was stored during it, up
// to replayMovedPasses times, since a copy can be put back in its turn
// before it is read: one that moved on ahead of every pass is missed.
func (r replaySource) movedOn(ctx context.Context, q replayQueue, last uint64, since time.Time, send func(data []byte) bool) (more bool, err error) {
	for range replayMovedPasses {
		queue, err := r.js.Stream(ctx, q.stream)
		if err != nil {
			return false, fmt.Errorf("replay: ingest stream %s: %w", q.stream, err)
		}
		end := queue.CachedInfo().State.LastSeq
		if end <= last {
			return true, nil
		}
		if more, err := r.waiting(ctx, q, last+1, end, since, send); err != nil || !more {
			return more, err
		}
		last = end
	}
	return true, nil
}

// directGet sends one batched direct get of the ingest stream and hands the
// rows it answers with to send, stopping at the first one past sequence last.
// read is the last sequence it took from the answer (0 for none), pending the
// rows of the subject the batch left unread, and done whether send returned
// false.
func (r replaySource) directGet(ctx context.Context, stream string, replies *nats.Subscription, inbox string, req msgGetRequest, last uint64, skip func(nats.Header) bool, send func(data []byte) bool) (read, pending uint64, done bool, err error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, 0, false, err
	}
	if err := r.nc.PublishRequest(r.apiPrefix+"DIRECT.GET."+stream, inbox, body); err != nil {
		return 0, 0, false, fmt.Errorf("replay: read the ingest stream: %w", err)
	}
	for {
		ctxWait, cancel := context.WithTimeout(ctx, replayPullWait)
		m, err := replies.NextMsgWithContext(ctxWait)
		cancel()
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return 0, 0, false, cerr
			}
			return 0, 0, false, fmt.Errorf("replay: read the ingest stream %s: %w", stream, err)
		}
		switch status := m.Header.Get("Status"); status {
		case "":
			seq, err := strconv.ParseUint(m.Header.Get(republishedSequence), 10, 64)
			if err != nil {
				return 0, 0, false, fmt.Errorf("replay: read the ingest stream %s: a row with no sequence", stream)
			}
			if seq > last {
				return seq, 0, false, nil
			}
			read = seq
			if !skip(m.Header) && !send(m.Data) {
				return read, 0, true, nil
			}
			if err := r.usable(ctx); err != nil {
				return 0, 0, false, err
			}
		case "204": // the end of the batch
			pending, _ = strconv.ParseUint(m.Header.Get("Nats-Num-Pending"), 10, 64)
			return read, pending, false, nil
		case "404": // nothing on the subject from there on
			return read, 0, false, nil
		default:
			// 503 is no stream answering direct gets: gone, or allow_direct off.
			return 0, 0, false, fmt.Errorf("replay: read the ingest stream %s: status %s %s", stream, status, m.Header.Get("Description"))
		}
	}
}

// leaderGet asks the ingest stream's leader for the one message req names:
// its sequence, data and headers, or found false when there is none.
func (r replaySource) leaderGet(ctx context.Context, stream string, req msgGetRequest) (seq uint64, data []byte, hdr nats.Header, found bool, err error) {
	body, err := json.Marshal(req)
	if err != nil {
		return 0, nil, nil, false, err
	}
	ctxWait, cancel := context.WithTimeout(ctx, replayPullWait)
	defer cancel()
	m, err := r.nc.RequestWithContext(ctxWait, r.apiPrefix+"STREAM.MSG.GET."+stream, body)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return 0, nil, nil, false, cerr
		}
		return 0, nil, nil, false, fmt.Errorf("replay: read the ingest stream %s: %w", stream, err)
	}
	var resp struct {
		Message *struct {
			Seq  uint64 `json:"seq"`
			Data []byte `json:"data"`
			Hdrs []byte `json:"hdrs"`
		} `json:"message"`
		Error *jetstream.APIError `json:"error"`
	}
	if err := json.Unmarshal(m.Data, &resp); err != nil {
		return 0, nil, nil, false, fmt.Errorf("replay: read the ingest stream %s: %w", stream, err)
	}
	switch {
	case resp.Error != nil && resp.Error.ErrorCode == jsErrNoMessage:
		return 0, nil, nil, false, nil
	case resp.Error != nil:
		return 0, nil, nil, false, fmt.Errorf("replay: read the ingest stream %s: %w", stream, resp.Error)
	case resp.Message == nil:
		return 0, nil, nil, false, fmt.Errorf("replay: read the ingest stream %s: an answer with no message", stream)
	}
	if len(resp.Message.Hdrs) > 0 {
		if hdr, err = nats.DecodeHeadersMsg(resp.Message.Hdrs); err != nil {
			return 0, nil, nil, false, fmt.Errorf("replay: read the ingest stream %s: %w", stream, err)
		}
	}
	return resp.Message.Seq, resp.Message.Data, hdr, true, nil
}

// acceptedBefore reports a row on an ingest stream that says it was accepted
// before since: one put back on its partition, which the stream stored again
// later than the queue accepted it. A row that does not say was accepted
// when it was stored, which the read already starts from.
func acceptedBefore(hdr nats.Header, since time.Time) bool {
	if since.IsZero() {
		return false
	}
	at, err := time.Parse(time.RFC3339Nano, hdr.Get(acceptedHeader))
	return err == nil && at.Before(since)
}
