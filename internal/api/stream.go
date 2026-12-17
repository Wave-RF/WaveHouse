package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/stream"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// dropWarnInterval spaces one stream's slow-consumer WARN lines: drops in
// between are summed into the next line, and the close line reports the total.
const dropWarnInterval = 10 * time.Second

// Why a stream ended, as its close log line says (the "end" field).
const (
	endClientGone   = "client_gone"   // the client disconnected, or a write to it failed
	endShutdown     = "shutdown"      // the server began shutting down
	endEvicted      = "evicted"       // its tenant is no longer served, or the live feed may have skipped events
	endTokenExpired = "token_expired" // the token it was opened with expired
)

// StreamHandler handles GET /v1/stream
type StreamHandler struct {
	Hub      *stream.Hub
	Replayer mq.Replayer // gap-fill source; nil disables replay
	// Heartbeater yields the request tenant's keepalive wheel — its own, at
	// its own stream.keepalive_* settings (#597) — or nil for a tenant no
	// longer served, whose streams are ending (Hub.Prune, Served). A nil func
	// means no keepalive is wired (tests).
	Heartbeater func(*settings.Store) *stream.Heartbeater
	// SubscriberQueue yields the request tenant's outbound queue size, in
	// frames (its stream.subscriber_queue), read as each stream opens. A nil
	// func takes the stream package's default (tests).
	SubscriberQueue func(*settings.Store) int
	Metrics         *stream.Metrics
	// Closing, when set, is closed as the server begins shutting down, and
	// every open stream ends at once — mid-replay too: a stream is a
	// connection to close, not in-flight work for the drain to wait on, and
	// the client reconnects and gap-fills via Last-Event-ID. A nil channel
	// never fires (a harness that serves the handler itself).
	Closing <-chan struct{}
	// Served, when set, reports whether a tenant is still being served. A
	// reload that stops serving one evicts its streams (Hub.Prune), but not a
	// stream TenantMW admitted just before the reload and registered with the
	// Hub just after it: this check, made after registering, ends that one.
	Served func(tenant.ID) bool
}

func NewStreamHandler(hub *stream.Hub, replayer mq.Replayer) *StreamHandler {
	return &StreamHandler{Hub: hub, Replayer: replayer}
}

func (h *StreamHandler) Handle(w http.ResponseWriter, r *http.Request) {
	// CORS (including the Last-Event-ID resumption header read below) is
	// handled by the router-level corsMiddleware, not here. See NewRouter.
	// TODO: for servers or clients that don't support SSE or are having issues, should we use this path and build in the full mechanisms for a fallback, like long-polling (probably bad idea) or just periodic fetch queries, or have them fallback to structured queries or a pipe or something? Or no fallback at all?
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming not supported")
		return
	}

	table := r.URL.Query().Get("table")
	if table == "" {
		writeJSONError(w, http.StatusBadRequest, "missing required query parameter: table")
		return
	}
	// The tenant is the request's, read once: it names the table's events on
	// the queue (mq.Topic) and the policy the Hub evaluates this stream under.
	store, ok := requestStore(w, r)
	if !ok {
		return
	}

	// A token that does not validate is refused here whatever the default_role
	// may read (#239). Every other route runs such a request as the default_role
	// and answers 401 only when that is denied, but a stream has no answer to
	// deny: it would open and stay open, short of rows, with nothing to say the
	// token is why. No token at all is the default_role's stream, as ever.
	if auth.AuthErrorFromContext(r.Context()) != nil {
		writeAuthzDenied(w, r, "", nil, slog.String("gate", "stream"), slog.String("table", table))
		return
	}

	// Resolve stream permissions for this request. The raw role from context is the
	// bucket key: the Hub serializes the column projection once per (topic, role),
	// since column visibility derives only from the role+table policy entry. Claims
	// are separate — they drive the row-level-security filter, which the Hub evaluates
	// per subscriber (see stream.Hub), so they ride on the Subscriber rather than the
	// bucket key. Evaluate maps an empty role to the policy default_role.
	role := auth.RoleFromContext(r.Context())
	claims, _ := auth.ClaimsFromContext(r.Context())
	// live is done when the client goes away or the stream's token expires.
	live, stopExpiry := untilExpiry(r.Context(), w, claims)
	defer stopExpiry()

	// TODO: impl scope
	scope := ""
	topic := mq.Topic{Tenant: store.Tenant(), Table: table, Scope: scope}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	// Tell nginx-class proxies not to buffer this response, so events reach the
	// client as they're flushed instead of being held until a buffer fills.
	// nginx strips X-Accel-Buffering before forwarding (the browser never sees
	// it); Caddy/Cloudflare ignore it harmlessly. Saves operators a per-location
	// `proxy_buffering off` — see docs: Behind a reverse proxy → Server-Sent Events.
	w.Header().Set("X-Accel-Buffering", "no")

	// Flush headers immediately so the client's EventSource.onopen fires right
	// away instead of waiting for the first data event.
	if _, err := writeFlushed(w, flusher, []byte(": connected\n\n")); err != nil {
		return
	}

	// Every measurement of this stream carries its tenant (#891).
	metrics := h.Metrics.Tenant(topic.Tenant)
	metrics.ConnOpened()
	connectedAt := time.Now()
	defer func() { metrics.ConnClosed(time.Since(connectedAt)) }()
	ctx := r.Context()
	slog.InfoContext(ctx, "SSE stream opened", "component", "stream", "table", table, "role", role)

	// Register for live events before gap-fill so events arriving during replay
	// buffer in the subscriber queue instead of being missed (an overlap with
	// replay yields duplicates — at-least-once). The TS SDK does *not* dedupe live
	// frames, and liveQuery's single seam pass does not help here: it compares
	// live frames against the REST backfill's rows, not against each other, so a
	// replayed frame and its live twin share a received_timestamp and are kept or
	// dropped together. A consumer that cares keys on timestamp plus its own row
	// identity.
	label := h.Hub.LabelTable(topic.Tenant, table)
	queue := 0
	if h.SubscriberQueue != nil {
		queue = h.SubscriberQueue(store)
	}
	sub := stream.NewTableSubscriber(label, claims, metrics, queue)
	// Deferred ahead of the Hub and wheel removals so it runs after them: by
	// then no producer can queue a frame Close would miss.
	end := endClientGone
	defer func() { h.closeStream(ctx, sub, table, role, end, time.Since(connectedAt)) }()
	// ended reports whether the stream is over, and records why. Asked before
	// every frame, not only waited on: a select picks any ready case, so a
	// queued live frame could otherwise go out after the end. After a replay cut
	// short that loses rows, since the live event's id moves the client past the
	// ones it was not sent.
	ended := func() bool {
		switch {
		case isDone(h.Closing):
			end = endShutdown
		case isDone(sub.Evicted()):
			// Its tenant is no longer served (Hub.Prune): the client reconnects
			// into that tenant's 404 or 503, and gap-fills via Last-Event-ID once
			// the tenant is served again. Or the live feed may have skipped
			// events (Hub.EvictAll): the client reconnects and gap-fills at once.
			end = endEvicted
		case live.Err() == nil:
			return false
		case expired(live):
			// The client reconnects with a new token and gap-fills via
			// Last-Event-ID; with the same one it is refused above.
			end = endTokenExpired
		}
		return true
	}
	// writeFailed records why a write failed: the client is gone, or the token
	// expired with the client not reading (untilExpiry).
	writeFailed := func() {
		if expired(live) {
			end = endTokenExpired
		}
	}
	// send writes frames in order and reports whether all of them went out. It
	// stops at the stream's end or a failed write, and counts the rest dropped.
	send := func(frames ...stream.Frame) bool {
		for i, f := range frames {
			if !ended() {
				n, err := writeFlushed(w, flusher, f.Data)
				if err == nil {
					metrics.FrameSent(f.Kind, n)
					continue
				}
				writeFailed()
			}
			for _, lost := range frames[i:] {
				metrics.FrameDropped(label, lost.Kind, dropReason(end))
			}
			return false
		}
		return true
	}

	// Announce the column list BEFORE registering for live events: rows travel
	// positionally, so a client that hasn't been told the columns can't read one.
	// Sending it here rather than after Add means a live event arriving during
	// setup finds the announcement already recorded and doesn't repeat it; if the
	// registry can't supply the columns yet, the event path announces them before
	// the first data frame instead.
	if f, ok := h.Hub.SubscribeSchemaFrame(topic.Tenant, table, role, sub); ok && !send(f) {
		return
	}

	h.Hub.Add(topic, role, sub)
	defer h.Hub.Remove(topic, role, sub)
	// The point this stream is caught up to once what follows is written:
	// taken once it is registered for live events, so every event the queue
	// accepts from here on is broadcast to the subscriber. One accepted
	// earlier may have been broadcast before the subscriber was there: it is
	// before the point, so it was never asked for or is the replay's to send
	// (resumePoint, below).
	opened := time.Now().UTC()
	// The registry stops serving a tenant before its hooks run, so a reload
	// either finds this subscriber to evict or is seen here.
	if h.Served != nil && !h.Served(topic.Tenant) {
		end = endEvicted
		return
	}

	// Gap fill from what the MQ still holds (mq.Replayer): the events
	// written within the tenant's replay window, then the ones still waiting
	// to be written. Its frames carry no id (Hub.ReplayProjector), so a
	// replayed event never moves the client's Last-Event-ID.
	// Prefer Last-Event-ID header (set automatically by EventSource on reconnect)
	// over the "since" query parameter.
	// TODO: this breaks I think if we multiplex SSE? Need to test further...
	sinceStr := r.Header.Get("Last-Event-ID")
	if sinceStr == "" {
		sinceStr = r.URL.Query().Get("since")
	}
	// A client that names no point has nothing to be sent first, so it is
	// caught up as it opens; one that names a point is once its replay has
	// been written whole.
	caughtUp := sinceStr == ""
	if sinceStr != "" {
		// One send path for both timestamp formats, projected per connection:
		// replay is low-volume and one-time, unlike the per-role live fan-out.
		// Zero frames means the event is filtered out for this role; two means
		// the column list changed and is announced before the row.
		project := h.Hub.ReplayProjector(topic.Tenant, role, sub)
		gone := false
		sendReplay := func(data []byte) bool {
			gone = !send(project(data)...)
			return !gone
		}
		replayCtx, cancelReplay := h.replayContext(live, sub)
		since, err := time.Parse(time.RFC3339Nano, sinceStr)
		if err != nil {
			// Fall back to RFC3339 without nanos.
			since, err = time.Parse(time.RFC3339, sinceStr)
		}
		if err == nil && h.Replayer != nil {
			// A point at or after this one asks for nothing older, and is the
			// client's to keep.
			caughtUp = h.replay(replayCtx, since, topic, sendReplay) && !gone && since.Before(opened)
		}
		cancelReplay()
	}
	if caughtUp && !ended() {
		if _, err := writeFlushed(w, flusher, resumePoint(opened)); err != nil {
			writeFailed()
			return
		}
	}

	// Register with the tenant's keepalive wheel so a quiet stream isn't
	// idle-closed by a proxy/tunnel between events. Removed from the wheel it
	// joined: a tenant served again later gets another.
	if h.Heartbeater != nil {
		if wheel := h.Heartbeater(store); wheel != nil {
			wheel.Add(sub)
			defer wheel.Remove(sub)
		}
	}

	var lastWarn time.Time
	var warned int64
	for {
		select {
		case <-live.Done():
			ended()
			return
		case <-h.Closing:
			ended()
			return
		case <-sub.Evicted():
			ended()
			return
		case <-sub.Dropped():
			if now := time.Now(); now.Sub(lastWarn) >= dropWarnInterval {
				dropped, depth, peak, capacity := sub.QueueStats()
				slog.WarnContext(ctx, "SSE stream dropping frames",
					"component", "stream", "table", table, "role", role,
					"frames_dropped", dropped-warned, "frames_dropped_total", dropped,
					"queue_depth", depth, "queue_peak", peak, "queue_capacity", capacity)
				lastWarn, warned = now, dropped
			}
		case f := <-sub.Frames():
			// One byte-pump for every frame kind: keepalive comments from the wheel and
			// projected event frames from the Hub, already serialized. A write error
			// means the client is gone (also a liveness probe on idle streams).
			if !send(f) {
				return
			}
		}
	}
}

// closeStream discards what sub still has queued, counted under the reason
// end implies, and logs the close: at WARN when the stream dropped frames to
// a full queue, so a slow consumer's last line says whether it then
// disconnected.
func (h *StreamHandler) closeStream(ctx context.Context, sub *stream.Subscriber, table, role, end string, lived time.Duration) {
	discarded := sub.Close(dropReason(end))
	dropped, _, peak, capacity := sub.QueueStats()
	level := slog.LevelInfo
	if dropped > 0 {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, "SSE stream closed", "component", "stream", "table", table, "role", role,
		"end", end, "duration", lived, "frames_dropped_total", dropped, "frames_discarded", discarded,
		"queue_peak", peak, "queue_capacity", capacity)
}

// writeFlushed writes p and flushes it, reporting a failure of either: a small
// write only reaches the server's buffer, so it is the flush that meets a
// client that is gone or a deadline that has passed. The router's response
// writer wrapper flushes without reporting one, so the writer that does is
// looked for beneath it; flusher is the fallback, for a writer with none (a
// test's recorder).
func writeFlushed(w http.ResponseWriter, flusher http.Flusher, p []byte) (int, error) {
	n, err := w.Write(p)
	if err != nil {
		return n, err
	}
	for rw := w; ; {
		if f, ok := rw.(interface{ FlushError() error }); ok {
			return n, f.FlushError()
		}
		u, ok := rw.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			flusher.Flush()
			return n, nil
		}
		rw = u.Unwrap()
	}
}

// dropReason is why a frame left unwritten by a stream that ended so was
// dropped.
func dropReason(end string) string {
	if end == endClientGone {
		return stream.DropClientGone
	}
	return stream.DropStreamClosed
}

// untilExpiry is ctx, done as well once the token claims came from expires. A
// write still blocked then, on a client that stopped reading, fails at the same
// moment: the server sets no write timeout, and a handler inside a write waits
// on nothing else. It costs a stream two timers and no goroutine. A token with
// no exp, the operator key and a request with no token have nothing to expire:
// ctx itself.
func untilExpiry(ctx context.Context, w http.ResponseWriter, claims jwt.MapClaims) (context.Context, context.CancelFunc) {
	exp, err := claims.GetExpirationTime()
	if err != nil || exp == nil {
		return ctx, func() {}
	}
	live, cancel := context.WithDeadline(ctx, exp.Time)
	// An error is a writer with no deadlines (a test's recorder).
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(exp.Time)
	return live, func() {
		cancel()
		// The deadline is the connection's, which may carry another request
		// after this one.
		_ = rc.SetWriteDeadline(time.Time{})
	}
}

// expired reports whether live, or a write under it that failed, ended at its
// token's expiry. The time is asked too: a write cut off by the expiry cancels
// the request, which can end live before its own deadline does.
func expired(live context.Context) bool {
	if errors.Is(live.Err(), context.DeadlineExceeded) {
		return true
	}
	exp, ok := live.Deadline()
	return ok && !time.Now().Before(exp)
}

// isDone reports whether done is closed; nil never is.
func isDone(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// replayContext is the gap-fill's context: the stream's (the request's, until
// its token expires), cancelled early when the server begins shutting down or
// sub is evicted. Neither cancels that context itself, so without this the consumer creation — an MQ
// round trip made before the replay loop's first check — could hold the
// drain, and a long gap-fill would run on for a tenant no longer served.
func (h *StreamHandler) replayContext(parent context.Context, sub *stream.Subscriber) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	go func() {
		defer observability.Crash("sse_stream")
		select {
		case <-h.Closing:
		case <-sub.Evicted():
		case <-ctx.Done():
			return
		}
		cancel()
	}()
	return ctx, cancel
}

// replay sends every message retained on topic since the given time to the
// callback until caught up or ctx is done (the client went away, its token
// expired, or the server is shutting down — a long gap-fill must not hold the drain any more
// than a live stream would), and reports whether it caught up. A replay that
// cannot start, that fails before catching up, or that could not read one of
// the queues, is not fatal to the stream — the client still gets live events
// from here on — so the error is logged rather than ending the connection. A
// done ctx is the connection ending, not a failure, and is not logged.
func (h *StreamHandler) replay(ctx context.Context, since time.Time, topic mq.Topic, send func([]byte) bool) (caughtUp bool) {
	err := h.Replayer.ReplaySince(ctx, topic, since, send)
	if err != nil && ctx.Err() == nil {
		slog.Default().WarnContext(ctx, "gap-fill replay incomplete; the client continues with live events only",
			"component", "stream", "tenant", topic.Tenant, "table", topic.Table, "scope", topic.Scope, "since", since, "error", err)
	}
	return err == nil
}

// resumePoint is the frame that gives a client its resume point when no event
// does: an id line alone, which an EventSource takes as its Last-Event-ID
// without dispatching anything. The stream writes one when the client is
// caught up to at: as it opens with no point of its own, so a client that is
// disconnected before its first live event still has one to come back with,
// and when a replay has been written whole, so the next reconnect does not
// repeat it. Every event the queue accepted before at has then been sent, or
// was never asked for, and every later one arrives live, at being a time the
// stream was already registered for live events; a replayed event's own
// timestamp can promise neither, which is why its frame has no id.
func resumePoint(at time.Time) []byte {
	return []byte("id: " + at.Format(time.RFC3339Nano) + "\n\n")
}
