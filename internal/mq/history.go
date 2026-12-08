package mq

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// The replay history, the same on both brokers: a limits-retention stream the
// ingest worker writes each row to once the row is in ClickHouse, before it
// acks the row off the ingest queue (Recorder). The stream's own age limit
// then counts from the write, so a row stays replayable for the window after
// it was written, however long it waited to be.

const (
	// acceptedHeader carries, on a history row, when the ingest queue accepted
	// it: the history's own timestamp is when it was written, and a replay
	// asks for what was accepted since a time.
	acceptedHeader = "Wh-Accepted"
	// recordWindow is how many rows of a batch are in flight to the history at
	// once.
	recordWindow = 256
	// RecordTimeout bounds one Record on either broker: the acks of a written
	// batch wait for the history that long at most, on top of the batch's
	// wait and its INSERT, so it is fixed and small rather than a setting an
	// operator could raise past the queue's redelivery timeout. The ingest
	// worker counts it in the margin its flushes stop ahead of the ack wait
	// (ingest.FlushMargin), which is why it is exported.
	RecordTimeout = 5 * time.Second
)

// historyWriter records written rows on a history stream.
type historyWriter struct {
	// js publishes the rows; its asynchronous publishes give up after timeout.
	js jetstream.JetStream
	// timeout bounds one call to record: the acks of the batch wait on it.
	timeout time.Duration
}

// newHistoryWriter is a writer over a JetStream context of its own on nc,
// under domain when set, so its publish timeout is no other publisher's.
func newHistoryWriter(nc *nats.Conn, domain string, timeout time.Duration) (historyWriter, error) {
	js, err := asyncJetStream(nc, domain, timeout)
	if err != nil {
		return historyWriter{}, err
	}
	return historyWriter{js: js, timeout: timeout}, nil
}

// asyncJetStream is a JetStream context of its own on nc, under domain when
// set, whose asynchronous publishes give up after timeout: one that got no
// answer is then let go, where the client would otherwise count it as
// awaiting one until the connection is lost.
func asyncJetStream(nc *nats.Conn, domain string, timeout time.Duration) (jetstream.JetStream, error) {
	opts := []jetstream.JetStreamOpt{jetstream.WithPublishAsyncTimeout(timeout)}
	var (
		js  jetstream.JetStream
		err error
	)
	if domain != "" {
		js, err = jetstream.NewWithDomain(nc, domain, opts...)
	} else {
		js, err = jetstream.New(nc, opts...)
	}
	if err != nil {
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	return js, nil
}

// record publishes each of msgs to the subject subjectOf gives it, in order,
// a window at a time, with the time the queue accepted it; a message
// subjectOf has no subject for is skipped (its tenant keeps no history). It
// returns once every row is stored, refused, or timed out, which is within
// the writer's timeout of the call; the error counts the rows not known to
// be stored, which is every row of the call, an upper bound, when it is cut
// off with a publish still held (below).
// The whole call is one mq.publish span of kind history, and none when there
// is no row to record.
//
// The timeout holds whatever the connection does. Handing a row to the
// client can itself block: a publish writes to the socket when the client's
// buffer is full, and a socket that has stalled holds that write for the
// client's flusher timeout, a minute by default. So the rows are submitted
// and awaited on a goroutine of their own, which gives up a little ahead of
// the timeout (recordSlack), and record returns at the timeout without it if
// it is still held in a publish: the batch's acks wait for this call, and
// the worker's flush margin counts on the bound (ingest.FlushMargin).
func (h historyWriter) record(ctx context.Context, msgs []*Message, subjectOf func(*Message) (string, bool), opts ...jetstream.PublishOpt) (err error) {
	rows := make([]*nats.Msg, 0, len(msgs))
	for _, m := range msgs {
		subj, ok := subjectOf(m)
		if !ok {
			continue
		}
		out := nats.NewMsg(subj)
		out.Data = m.Data
		if !m.accepted.IsZero() {
			out.Header.Set(acceptedHeader, m.accepted.UTC().Format(time.RFC3339Nano))
		}
		rows = append(rows, out)
	}
	if len(rows) == 0 {
		return nil
	}
	total := len(rows)
	spanCtx, end := beginPublish(ctx, publishKindHistory)
	defer func() { end(1, err) }()
	hardCtx, stop := context.WithTimeout(spanCtx, h.timeout)
	defer stop()
	spanCtx, cancel := context.WithTimeout(hardCtx, h.timeout-h.timeout/recordSlack)
	defer cancel()

	type outcome struct {
		failed int
		first  error
	}
	done := make(chan outcome, 1)
	go func() {
		defer observability.Crash("mq_history")
		failed, first := h.submit(spanCtx, rows, opts)
		done <- outcome{failed, first}
	}()
	var failed int
	var first error
	select {
	case o := <-done:
		failed, first = o.failed, o.first
	case <-hardCtx.Done():
		// Still inside a publish: nothing says which rows were stored, so
		// none is reported as recorded. An upper bound: the rows of a window
		// that was answered before this one are in the history.
		failed, first = total, fmt.Errorf("the history write did not return: %w", hardCtx.Err())
	}
	switch {
	case failed == 0:
		return nil
	case noAnswer(first) || errors.Is(first, jetstream.ErrAsyncPublishTimeout) || errors.Is(first, context.DeadlineExceeded):
		return fmt.Errorf("%w: %d of %d rows not recorded: %w", ErrUnavailable, failed, total, first)
	}
	return fmt.Errorf("%d of %d rows not recorded: %w", failed, total, first)
}

// recordSlack is the part of a record's timeout, one over it, that its
// submission gives up ahead of the timeout, so that a history that merely
// does not answer is reported by its count of rows, and only a publish held
// in the socket is cut off by the timeout itself.
const recordSlack = 10

// submit is record's work: it publishes rows in order, a window at a time,
// and waits for each window's answers, until ctx is done. It returns how
// many rows were not stored, and the first reason.
func (h historyWriter) submit(ctx context.Context, rows []*nats.Msg, opts []jetstream.PublishOpt) (failed int, first error) {
	deadline, _ := ctx.Deadline()
	lose := func(err error) {
		failed++
		if first == nil {
			first = err
		}
	}
	for len(rows) > 0 {
		window := rows[:min(len(rows), recordWindow)]
		rows = rows[len(window):]
		futures := make([]jetstream.PubAckFuture, 0, len(window))
		for _, out := range window {
			wait := time.Until(deadline)
			if wait <= 0 {
				lose(context.DeadlineExceeded)
				continue
			}
			// A window another batch still has in flight makes this publish wait
			// for room rather than fail at once. No retry: the client retries
			// each row on its own when no stream answers, which would store a
			// retried row after the ones behind it. A history that does not
			// answer costs the row its replay instead.
			f, err := h.js.PublishMsgAsync(out, append([]jetstream.PublishOpt{jetstream.WithStallWait(wait), jetstream.WithRetryAttempts(0)}, opts...)...)
			if err != nil {
				lose(err)
				continue
			}
			futures = append(futures, f)
		}
		for _, f := range futures {
			select {
			case <-f.Ok():
			case err := <-f.Err():
				lose(err)
			case <-ctx.Done():
				lose(ctx.Err())
			}
		}
	}
	return failed, first
}

// acceptedAt is when the ingest queue accepted the event a history row holds:
// what the row says, or for a row that does not say — one a partition
// republished at acceptance, before the worker wrote the history — when the
// history stored it.
func acceptedAt(m jetstream.Msg) time.Time {
	if v := m.Headers().Get(acceptedHeader); v != "" {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			return t
		}
	}
	if meta, err := m.Metadata(); err == nil {
		return meta.Timestamp
	}
	return time.Time{}
}
