package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/stream"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Per-role projection (column filtering, table denial, passthrough, the id: line)
// is exercised in internal/stream (hub_test.go, filter_test.go) now that the
// delivery hot path lives there. These tests cover the handler: request
// validation, the keepalive byte-pump, and wheel teardown.

func TestSSE_RejectsMissingOrInvalidTable(t *testing.T) {
	t.Parallel()
	h := &StreamHandler{Hub: stream.NewHub(nil, nil, nil)}

	cases := []struct {
		name    string
		table   string
		errBody string
	}{
		{"missing", "", "missing required query parameter: table"},
		{"empty after url decode", "", "missing required query parameter: table"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := "/v1/stream"
			if tc.table != "" {
				target += "?table=" + url.QueryEscape(tc.table)
			}
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, target, nil)
			w := httptest.NewRecorder()
			h.Handle(w, req)
			testutil.AssertJSONContains(t, w, http.StatusBadRequest, map[string]any{"error": tc.errBody})
			testutil.AssertJSONErrorResponse(t, w)
		})
	}
}

func TestSSE_AcceptsSafeTableName(t *testing.T) {
	t.Parallel()
	h := &StreamHandler{Hub: stream.NewHub(nil, nil, nil)}

	// Use a request context that's already cancelled so the handler exits
	// the live-stream select loop immediately instead of blocking the test.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
	w := httptest.NewRecorder()
	h.Handle(w, withTenant(req))
	// Past the validation gate — header set to text/event-stream, not the
	// 400-path application/json.
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "text/event-stream", w.Header().Get("Content-Type"))
	// X-Accel-Buffering: no disables nginx-class proxy buffering so SSE events
	// flush in real time (the client never sees it — nginx strips it).
	assert.Equal(t, "no", w.Header().Get("X-Accel-Buffering"))
}

func TestSSE_EmitsHeartbeatsWhenIdle(t *testing.T) {
	t.Parallel()
	// A short period keeps the test fast; production tuning lives in config.
	// One bucket so the (sole) idle connection is pushed on every tick.
	hb := stream.NewHeartbeater(20*time.Millisecond, 1)
	go hb.Run(t.Context())

	h := &StreamHandler{Hub: stream.NewHub(nil, nil, nil), Heartbeater: fixedWheel(hb)}

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
	w := httptest.NewRecorder()

	// Handle blocks in its select loop until the context is cancelled. Run it in
	// a goroutine, let a few heartbeat intervals elapse on an otherwise-idle
	// stream, then cancel and join before reading the buffer — so the test never
	// touches w concurrently with the handler.
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Handle(w, withTenant(req))
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done

	body := w.Body.String()
	assert.Contains(t, body, ": connected\n\n", "handshake comment should be sent on open")
	// The keepalive is the minimal SSE comment ":\n\n"; the ": connected\n\n"
	// handshake has a space after the colon, so it isn't counted here.
	assert.GreaterOrEqual(t, strings.Count(body, ":\n\n"), 1,
		"an idle stream should emit at least one keepalive comment; body=%q", body)
}

// TestSSE_WheelTickRacesHandlerTeardown drives a fast keepalive wheel while many
// handlers connect and abruptly disconnect mid-stream. Under `go test -race` this
// exercises the wheel writing keepalives to a connection whose handler is tearing
// down — the "push to a dying connection" path — and asserts every connection
// deregisters from the wheel afterward (no leaked bucket membership).
func TestSSE_WheelTickRacesHandlerTeardown(t *testing.T) {
	t.Parallel()
	hb := stream.NewHeartbeater(6*time.Millisecond, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hb.Run(ctx)

	h := &StreamHandler{Hub: stream.NewHub(nil, nil, nil), Heartbeater: fixedWheel(hb)}

	const conns = 40
	var wg sync.WaitGroup
	for range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rctx, rcancel := context.WithCancel(context.Background())
			req := httptest.NewRequestWithContext(rctx, http.MethodGet, "/v1/stream?table=clicks", nil)
			w := httptest.NewRecorder()
			hdone := make(chan struct{})
			go func() {
				defer close(hdone)
				h.Handle(w, withTenant(req))
			}()
			time.Sleep(8 * time.Millisecond) // let the wheel push at least once
			rcancel()                        // client "disconnects" mid-stream
			<-hdone
		}()
	}
	wg.Wait()

	assert.Equal(t, 0, hb.Len(),
		"every handler runs its deferred Remove on disconnect; the wheel ring drains")
}

// Two tenants stream the same table name on two topics (#583): a connection
// registers under its own tenant's, where only that tenant's events are
// broadcast.
func TestSSE_SubscribesUnderTheRequestTenant(t *testing.T) {
	t.Parallel()
	hub := stream.NewHub(nil, nil, nil)
	h := &StreamHandler{Hub: hub}
	tenants := nestedTenants(t, map[string]string{"acme": fullConfig(100), "globex": fullConfig(200)})

	// One context for both connections: cancelling it is the clients going away.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for _, id := range []tenant.ID{"acme", "globex"} {
		store, ok := tenants.For(id)
		require.True(t, ok)
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
		req = req.WithContext(WithStore(req.Context(), store))
		wg.Add(1)
		go func() {
			defer wg.Done()
			h.Handle(httptest.NewRecorder(), req)
		}()
	}
	require.Eventually(t, func() bool {
		return hub.Len(mq.Topic{Tenant: "acme", Table: "clicks"}) == 1 && hub.Len(mq.Topic{Tenant: "globex", Table: "clicks"}) == 1
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, 0, hub.Len(mq.Topic{Tenant: tenant.Default, Table: "clicks"}), "neither connection is the default tenant's")

	cancel()
	wg.Wait()
	assert.Equal(t, 0, hub.Len(mq.Topic{Tenant: "acme", Table: "clicks"}), "every subscriber is removed")
}

// A stream is kept alive by its own tenant's wheel (#597): the handler asks
// for the wheel of the request's tenant, so one tenant's interval is never
// another's cadence. A tenant with no wheel is one no longer served, whose
// stream is ending anyway: it opens, and goes without.
func TestSSE_KeptAliveByItsTenantsWheel(t *testing.T) {
	t.Parallel()
	tenants := nestedTenants(t, map[string]string{"acme": fullConfig(100), "globex": fullConfig(200), "initech": fullConfig(300)})
	// acme's wheel nudges many times within the test and globex's never does.
	wheels := map[tenant.ID]*stream.Heartbeater{
		"acme":   stream.NewHeartbeater(10*time.Millisecond, 1),
		"globex": stream.NewHeartbeater(time.Hour, 1),
	}
	for _, hb := range wheels {
		go hb.Run(t.Context())
	}
	hub := stream.NewHub(nil, nil, nil)
	h := &StreamHandler{Hub: hub, Heartbeater: func(s *settings.Store) *stream.Heartbeater { return wheels[s.Tenant()] }}

	// One context for every connection: cancelling it is the clients going away.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	bodies := map[tenant.ID]*streamRecorder{}
	for _, id := range []tenant.ID{"acme", "globex", "initech"} {
		store, ok := tenants.For(id)
		require.True(t, ok)
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
		req = req.WithContext(WithStore(req.Context(), store))
		w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
		bodies[id] = w
		wg.Go(func() { h.Handle(w, req) })
	}
	keepalives := func(id tenant.ID) int { return strings.Count(bodies[id].written(), ":\n\n") }
	require.Eventually(t, func() bool {
		return wheels["acme"].Len() == 1 && wheels["globex"].Len() == 1 && hub.Len(mq.Topic{Tenant: "initech", Table: "clicks"}) == 1
	}, 5*time.Second, 5*time.Millisecond, "each stream joins its own tenant's wheel")
	require.Eventually(t, func() bool { return keepalives("acme") >= 3 }, 5*time.Second, 5*time.Millisecond,
		"acme's stream is nudged by acme's wheel")
	cancel()
	wg.Wait()

	assert.Zero(t, keepalives("globex"), "globex's stream is not nudged at acme's interval")
	assert.Zero(t, keepalives("initech"), "a stream with no wheel is not kept alive")
	assert.Contains(t, bodies["initech"].written(), ": connected", "but it is open")
	assert.Zero(t, wheels["acme"].Len()+wheels["globex"].Len(), "each stream leaves the wheel it joined")
}

// streamRecorder is a ResponseRecorder whose body a test may read while the
// handler is still writing the stream.
type streamRecorder struct {
	*httptest.ResponseRecorder
	mu sync.Mutex
}

func (r *streamRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ResponseRecorder.Write(p)
}

func (r *streamRecorder) written() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Body.String()
}

// blockingReplayer is a gap-fill that never catches up: it signals once it
// has started, then holds until its context ends.
type blockingReplayer struct{ started chan struct{} }

func (b blockingReplayer) ReplaySince(ctx context.Context, _ mq.Topic, _ time.Time, _ func([]byte) bool) error {
	close(b.started)
	<-ctx.Done()
	return ctx.Err()
}

// scriptedReplayer answers every gap-fill with its events, in order, and
// reports the time each one was asked to replay from.
type scriptedReplayer struct {
	events []string
	since  chan time.Time
}

func (r scriptedReplayer) ReplaySince(_ context.Context, _ mq.Topic, since time.Time, send func([]byte) bool) error {
	r.since <- since
	for _, e := range r.events {
		if !send([]byte(e)) {
			return nil
		}
	}
	return nil
}

// clickEvent is a published event of the clicks table carrying n, received at
// receivedAt.
func clickEvent(receivedAt string, n int) string {
	return fmt.Sprintf(`{"table_name":"clicks","scope":"","received_timestamp":%q,"format":"JSONCompactEachRow","columns":["n"],"row":[%d]}`, receivedAt, n)
}

// rowFrames is the data frames of an SSE body, each as written, keyed by the
// row it carries.
func rowFrames(body string) map[string]string {
	frames := map[string]string{}
	for frame := range strings.SplitSeq(body, "\n\n") {
		if _, row, ok := strings.Cut(frame, `"row":`); ok && !strings.HasPrefix(frame, "event: schema") {
			frames[strings.TrimSuffix(row, "}")] = frame
		}
	}
	return frames
}

// resumePoints is the id of every frame in an SSE body that is an id line
// alone, in order.
func resumePoints(body string) []string {
	var ids []string
	for frame := range strings.SplitSeq(body, "\n\n") {
		if id, ok := strings.CutPrefix(frame, "id: "); ok && !strings.Contains(id, "\n") {
			ids = append(ids, id)
		}
	}
	return ids
}

// A replayed row never moves the client's resume point. A replay sends rows
// in the order they were written, then the ones still waiting, so a replayed
// row's timestamp says nothing about which others the client has: it is
// written with no id: line, and a client that drops mid-replay resumes from
// where the replay began. Once the replay has been written whole the stream
// says where the client is caught up to, in a frame that is an id line alone:
// the time the stream opened, which no replayed row could vouch for. A live
// row keeps its received_timestamp as its id.
func TestSSE_ReplayedRowsDoNotMoveTheResumePoint(t *testing.T) {
	t.Parallel()
	hub := stream.NewHub(nil, nil, nil)
	replayer := scriptedReplayer{
		// Written late: the newer row was inserted first.
		events: []string{clickEvent("2026-11-23T10:00:05Z", 2), clickEvent("2026-11-23T10:00:01Z", 1)},
		since:  make(chan time.Time, 1),
	}
	h := &StreamHandler{Hub: hub, Replayer: replayer}
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
	req.Header.Set("Last-Event-ID", "2026-11-23T10:00:00Z")
	w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
	before := time.Now()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Handle(w, withTenant(req))
	}()
	require.Eventually(t, func() bool { return len(resumePoints(w.written())) == 1 }, 5*time.Second, 5*time.Millisecond, "the replay was not written whole")
	assert.Equal(t, time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC), <-replayer.since)
	after := time.Now()

	hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:09Z", 3)))
	require.Eventually(t, func() bool { return len(rowFrames(w.written())) == 3 }, 5*time.Second, 5*time.Millisecond, "the live row was not written")
	cancel()
	<-done

	body := w.written()
	frames := rowFrames(body)
	for _, row := range []string{"[2]", "[1]"} {
		assert.True(t, strings.HasPrefix(frames[row], "data: "), "a replayed row is written from its data: %q", frames[row])
	}
	assert.True(t, strings.HasPrefix(frames["[3]"], "id: 2026-11-23T10:00:09Z\ndata: "), "a live row leads with its id: %q", frames["[3]"])
	assert.Equal(t, 2, strings.Count(body, "\nid:"), "two id: lines in the stream, the resume point's and the live row's: %q", body)

	points := resumePoints(body)
	require.Len(t, points, 1)
	at, err := time.Parse(time.RFC3339Nano, points[0])
	require.NoError(t, err)
	assert.False(t, at.Before(before.Truncate(0).UTC().Add(-time.Millisecond)) || at.After(after), "the resume point is when the stream opened: %s", at)
	assert.Less(t, strings.Index(body, `"row":[1]`), strings.Index(body, "id: "+points[0]), "the resume point follows the replay")
	assert.Less(t, strings.Index(body, "id: "+points[0]), strings.Index(body, `"row":[3]`), "and comes ahead of what arrived live meanwhile")
}

// failingReplayer sends its events and then fails, as a broker that stops
// answering mid-replay does.
type failingReplayer struct{ events []string }

func (r failingReplayer) ReplaySince(_ context.Context, _ mq.Topic, _ time.Time, send func([]byte) bool) error {
	for _, e := range r.events {
		if !send([]byte(e)) {
			return nil
		}
	}
	return errors.New("the history stopped answering")
}

// A stream says where its client is caught up to only when it is. One opened
// with no point of its own is, as it opens, so a client disconnected before
// its first live row has a point to come back with rather than none, which
// would skip everything accepted meanwhile. One whose replay failed is not:
// its client keeps the point it came with, and the next reconnect replays
// again. Nor is one that asked from a time still ahead, whose point is its own
// to keep.
func TestSSE_ResumePoint(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		replayer mq.Replayer
		lastID   string
		want     int
	}{
		{"a stream opened with no point is given one", nil, "", 1},
		{"a replay written whole moves it", scriptedReplayer{events: []string{clickEvent("2026-11-23T10:00:01Z", 1)}, since: make(chan time.Time, 1)}, "2026-11-23T10:00:00Z", 1},
		{"a replay that failed leaves it", failingReplayer{events: []string{clickEvent("2026-11-23T10:00:01Z", 1)}}, "2026-11-23T10:00:00Z", 0},
		{"a point still ahead is the client's to keep", scriptedReplayer{since: make(chan time.Time, 1)}, "2999-01-01T00:00:00Z", 0},
		{"a point that is no time is left alone", scriptedReplayer{since: make(chan time.Time, 1)}, "yesterday", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			hub := stream.NewHub(nil, nil, nil)
			h := &StreamHandler{Hub: hub}
			if tt.replayer != nil {
				h.Replayer = tt.replayer
			}
			topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
			if tt.lastID != "" {
				req.Header.Set("Last-Event-ID", tt.lastID)
			}
			w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
			done := make(chan struct{})
			go func() {
				defer close(done)
				h.Handle(w, withTenant(req))
			}()
			// A live row is written after whatever the stream opens with.
			require.Eventually(t, func() bool { return hub.Len(topic) == 1 }, 5*time.Second, 5*time.Millisecond)
			hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:09Z", 9)))
			require.Eventually(t, func() bool { return strings.Contains(w.written(), `"row":[9]`) }, 5*time.Second, 5*time.Millisecond, "the live row was not written")
			cancel()
			<-done

			body := w.written()
			points := resumePoints(body)
			require.Len(t, points, tt.want, "%q", body)
			if tt.want == 1 {
				assert.Less(t, strings.Index(body, "id: "+points[0]), strings.Index(body, `"row":[9]`), "ahead of the first live row")
			}
		})
	}
}

// When the MQ's live feed may have skipped rows the hub ends every stream
// (stream.Hub.EvictAll), and a row broadcast after that is not written to a
// stream on its way out: its id would move the client past the rows it was
// never sent, where the last one it holds is the point to replay from.
func TestSSE_EndsWhenTheLiveFeedIsInterrupted(t *testing.T) {
	t.Parallel()
	hub := stream.NewHub(nil, nil, nil)
	h := &StreamHandler{Hub: hub}
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}

	// The request is never cancelled: the handler returns only by ending the
	// stream itself.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w := &streamRecorder{ResponseRecorder: httptest.NewRecorder()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.Handle(w, withTenant(httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)))
	}()
	require.Eventually(t, func() bool { return hub.Len(topic) == 1 }, 5*time.Second, 5*time.Millisecond)
	hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:01Z", 1)))
	require.Eventually(t, func() bool { return len(rowFrames(w.written())) == 1 }, 5*time.Second, 5*time.Millisecond)

	hub.EvictAll()
	hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:03Z", 3))) // row 2 was skipped
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the stream outlived the feed's interruption")
	}
	assert.Zero(t, hub.Len(topic))
	frames := rowFrames(w.written())
	assert.Contains(t, frames, "[1]")
	assert.NotContains(t, frames, "[3]", "a row past the gap reached a stream that was ending")
}

// A stream ends on its own once its tenant stops being served — removed or
// rejected by a reload — whether it is idle, mid-gap-fill, or was admitted by
// TenantMW before the reload and registered with the hub after it pruned.
func TestSSE_EndsWhenItsTenantIsNoLongerServed(t *testing.T) {
	t.Parallel()
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}
	served := func(tenant.ID) bool { return true }
	unserved := func(tenant.ID) bool { return false }
	// handle runs the stream in the background; the request is never
	// cancelled, so the handler returns only by ending the stream itself.
	handle := func(t *testing.T, h *StreamHandler, lastEventID string) (<-chan struct{}, *httptest.ResponseRecorder) {
		t.Helper()
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel) // only a stream that failed to end is still open here
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}
		w := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			h.Handle(w, withTenant(req))
		}()
		return done, w
	}
	ended := func(t *testing.T, done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the stream outlived its tenant")
		}
	}

	t.Run("idle", func(t *testing.T) {
		t.Parallel()
		hub := stream.NewHub(nil, nil, nil)
		done, _ := handle(t, &StreamHandler{Hub: hub, Served: served}, "")
		require.Eventually(t, func() bool { return hub.Len(topic) == 1 }, 5*time.Second, 5*time.Millisecond)
		hub.Prune(unserved)
		ended(t, done)
		assert.Zero(t, hub.Len(topic))
	})
	t.Run("mid gap-fill", func(t *testing.T) {
		t.Parallel()
		hub := stream.NewHub(nil, nil, nil)
		replayer := blockingReplayer{started: make(chan struct{})}
		done, _ := handle(t, &StreamHandler{Hub: hub, Replayer: replayer, Served: served}, "2026-09-24T00:00:00Z")
		select {
		case <-replayer.started:
		case <-time.After(5 * time.Second):
			t.Fatal("the gap-fill never started")
		}
		hub.Prune(unserved)
		ended(t, done)
	})
	t.Run("no longer served when it registers", func(t *testing.T) {
		t.Parallel()
		hub := stream.NewHub(nil, nil, nil)
		hb := stream.NewHeartbeater(time.Hour, 1)
		done, w := handle(t, &StreamHandler{Hub: hub, Heartbeater: fixedWheel(hb), Served: unserved}, "")
		ended(t, done)
		assert.Zero(t, hub.Len(topic), "the deferred Remove ran")
		assert.Zero(t, hb.Len(), "it never reached the keepalive wheel")
		assert.Contains(t, w.Body.String(), ": connected", "admitted, then ended")
	})
}

// expiringSoon is the claims of a token that expires at the first whole second
// at least 100 ms from now, the precision jwt reads an exp at, and that time.
func expiringSoon() (jwt.MapClaims, time.Time) {
	return expiringAfter(100 * time.Millisecond)
}

// expiringAfter is expiringSoon with at least d left.
func expiringAfter(d time.Duration) (jwt.MapClaims, time.Time) {
	exp := time.Now().Add(d + time.Second).Truncate(time.Second)
	return jwt.MapClaims{"role": "viewer", "exp": float64(exp.Unix())}, exp
}

// A stream ends when the token it was opened with expires (#239), whether it is
// idle, busy or mid-gap-fill, and one whose token has no exp, or that carries
// no token, does not.
func TestSSE_EndsWhenItsTokenExpires(t *testing.T) {
	t.Parallel()
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}
	// handle runs the stream in the background; the request is not cancelled
	// before the test ends, so a stream that ends has ended itself.
	handle := func(t *testing.T, h *StreamHandler, claims jwt.MapClaims, lastEventID string) (done <-chan struct{}, cancel func()) {
		t.Helper()
		ctx, cancelReq := context.WithCancel(context.Background())
		t.Cleanup(cancelReq)
		if claims != nil {
			ctx = auth.WithRole(auth.WithClaims(ctx, claims), "viewer")
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
		if lastEventID != "" {
			req.Header.Set("Last-Event-ID", lastEventID)
		}
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			h.Handle(&streamRecorder{ResponseRecorder: httptest.NewRecorder()}, withTenant(req))
		}()
		return ended, cancelReq
	}
	endsAtExpiry := func(t *testing.T, done <-chan struct{}, exp time.Time) {
		t.Helper()
		select {
		case <-done:
			assert.False(t, time.Now().Before(exp), "ended before its token expired")
		case <-time.After(5 * time.Second):
			t.Fatal("the stream outlived its token")
		}
	}

	t.Run("idle", func(t *testing.T) {
		t.Parallel()
		hub := stream.NewHub(nil, nil, nil)
		claims, exp := expiringSoon()
		done, _ := handle(t, &StreamHandler{Hub: hub}, claims, "")
		endsAtExpiry(t, done, exp)
		assert.Zero(t, hub.Len(topic))
	})
	t.Run("with events arriving throughout", func(t *testing.T) {
		t.Parallel()
		hub := stream.NewHub(nil, nil, nil)
		claims, exp := expiringSoon()
		done, _ := handle(t, &StreamHandler{Hub: hub}, claims, "")
		stop := make(chan struct{})
		var feed sync.WaitGroup
		feed.Go(func() {
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-stop:
					return
				case <-tick.C:
					hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:01Z", 1)))
				}
			}
		})
		endsAtExpiry(t, done, exp)
		close(stop)
		feed.Wait()
	})
	t.Run("mid gap-fill", func(t *testing.T) {
		t.Parallel()
		replayer := blockingReplayer{started: make(chan struct{})}
		claims, exp := expiringSoon()
		done, _ := handle(t, &StreamHandler{Hub: stream.NewHub(nil, nil, nil), Replayer: replayer}, claims, "2026-09-24T00:00:00Z")
		endsAtExpiry(t, done, exp)
	})
	for name, claims := range map[string]jwt.MapClaims{
		"a token with no exp stays open": {"role": "viewer"},
		"no token stays open":            nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			done, cancel := handle(t, &StreamHandler{Hub: stream.NewHub(nil, nil, nil)}, claims, "")
			select {
			case <-done:
				t.Fatal("ended with nothing to expire")
			case <-time.After(200 * time.Millisecond):
			}
			cancel()
			<-done
		})
	}
}

// A token that does not validate is refused with the reason, before the stream
// opens, though the default_role could have streamed the table (#239). A
// request with no token is the default_role's, as on every other route.
func TestSSE_RefusesATokenThatDoesNotValidate(t *testing.T) {
	t.Parallel()
	hub := stream.NewHub(nil, nil, nil)
	ctx := auth.WithAuthError(context.Background(), errors.New("token expired"))
	w := httptest.NewRecorder()
	(&StreamHandler{Hub: hub}).Handle(w, withTenant(httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)))
	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.JSONEq(t, `{"error":"token expired"}`, w.Body.String())
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"), "not an event stream")
	assert.Zero(t, hub.Len(mq.Topic{Tenant: tenant.Default, Table: "clicks"}))
}

// cutReplayer is a gap-fill the stream's end cuts short: it sends one written
// row, queues a newer live one, and once its context ends offers the next
// written row, as a broker reply already on its way would be.
type cutReplayer struct {
	broadcast func()
	accepted  chan bool
}

func (r cutReplayer) ReplaySince(ctx context.Context, _ mq.Topic, _ time.Time, send func([]byte) bool) error {
	send([]byte(clickEvent("2026-11-23T10:00:01Z", 1)))
	r.broadcast()
	<-ctx.Done()
	r.accepted <- send([]byte(clickEvent("2026-11-23T10:00:02Z", 2)))
	return ctx.Err()
}

// A replay the stream's end cuts short writes nothing after it: neither the
// next replayed row nor a live one already queued, whose id would move the
// client's resume point past the rows it was never sent. A select picks any
// ready case, so each end is tried several times, at once: a token's expiry is
// up to a second away.
func TestSSE_AReplayCutShortIsFollowedByNothing(t *testing.T) {
	t.Parallel()
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}
	type try struct {
		w        *httptest.ResponseRecorder
		accepted chan bool
		done     chan struct{}
	}
	start := func(t *testing.T, end string) try {
		t.Helper()
		hub := stream.NewHub(nil, nil, nil)
		closing := make(chan struct{})
		replayer := cutReplayer{accepted: make(chan bool, 1), broadcast: func() {
			hub.Broadcast(topic, []byte(clickEvent("2026-11-23T10:00:09Z", 9)))
			switch end {
			case endShutdown:
				close(closing)
			case endEvicted:
				hub.EvictAll()
			}
		}}
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		if end == endTokenExpired {
			claims, _ := expiringSoon()
			ctx = auth.WithClaims(ctx, claims)
		}
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
		req.Header.Set("Last-Event-ID", "2026-11-23T10:00:00Z")
		r := try{w: httptest.NewRecorder(), accepted: replayer.accepted, done: make(chan struct{})}
		go func() {
			defer close(r.done)
			(&StreamHandler{Hub: hub, Replayer: replayer, Closing: closing}).Handle(r.w, withTenant(req))
		}()
		return r
	}
	for _, end := range []string{endTokenExpired, endShutdown, endEvicted} {
		t.Run(end, func(t *testing.T) {
			t.Parallel()
			var tries [8]try
			for i := range tries {
				tries[i] = start(t, end)
			}
			for i, r := range tries {
				select {
				case <-r.done:
				case <-time.After(10 * time.Second):
					t.Fatalf("stream %d did not end", i)
				}
				assert.False(t, <-r.accepted, "the replay is told to stop")
				frames := rowFrames(r.w.Body.String())
				assert.Contains(t, frames, "[1]")
				assert.NotContains(t, frames, "[2]", "a replayed row was written after the end")
				assert.NotContains(t, frames, "[9]", "a live row was written after a replay cut short")
				assert.Empty(t, resumePoints(r.w.Body.String()), "no resume point: the client keeps the one it came with")
			}
		})
	}
}

// closingOnSchema ends the stream, by a shutdown, as a column announcement is
// written.
type closingOnSchema struct {
	*httptest.ResponseRecorder
	closing chan struct{}
	once    sync.Once
}

func (w *closingOnSchema) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "event: schema") {
		w.once.Do(func() { close(w.closing) })
	}
	return w.ResponseRecorder.Write(p)
}

// A replayed event can be two frames, the column list and then the row: a
// stream that ends between them does not write the row, nor a resume point
// after a replay that was whole otherwise.
func TestSSE_EndsBetweenTheFramesOfAReplayedEvent(t *testing.T) {
	t.Parallel()
	w := &closingOnSchema{ResponseRecorder: httptest.NewRecorder(), closing: make(chan struct{})}
	replayer := scriptedReplayer{events: []string{clickEvent("2026-11-23T10:00:01Z", 1)}, since: make(chan time.Time, 1)}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/stream?table=clicks", nil)
	req.Header.Set("Last-Event-ID", "2026-11-23T10:00:00Z")
	(&StreamHandler{Hub: stream.NewHub(nil, nil, nil), Replayer: replayer, Closing: w.closing}).Handle(w, withTenant(req))
	body := w.Body.String()
	assert.Contains(t, body, "event: schema")
	assert.Empty(t, rowFrames(body), "a row was written after the end")
	assert.Empty(t, resumePoints(body))
}

// watchedWriter knows how long the write it is in has been going on, and
// unwraps as the router's response writer wrappers do.
type watchedWriter struct {
	http.ResponseWriter
	since atomic.Int64 // UnixNano; 0 outside a write
}

func (w *watchedWriter) Write(p []byte) (int, error) {
	w.since.Store(time.Now().UnixNano())
	defer w.since.Store(0)
	return w.ResponseWriter.Write(p)
}

func (w *watchedWriter) Flush()                      { w.ResponseWriter.(http.Flusher).Flush() }
func (w *watchedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// blockedFor reports whether a write has been going on for at least d.
func (w *watchedWriter) blockedFor(d time.Duration) bool {
	since := w.since.Load()
	return since != 0 && time.Since(time.Unix(0, since)) >= d
}

// expiryServer serves h over a real connection, with ctx's values on /v1/stream and
// through the response writer wrapper the router uses. writer yields the
// stream's writer as it opens, and ended is closed when its handler returns.
// /ping answers at once. Each connection's write buffer is small, so a client
// that does not read soon blocks a write.
func expiryServer(ctx context.Context, t *testing.T, h *StreamHandler) (srv *httptest.Server, writer <-chan *watchedWriter, ended <-chan struct{}) {
	t.Helper()
	opened, done := make(chan *watchedWriter, 1), make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		ww := &watchedWriter{ResponseWriter: middleware.NewWrapResponseWriter(w, r.ProtoMajor)}
		opened <- ww
		h.Handle(ww, withTenant(r))
	})
	mux.HandleFunc("/ping", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("pong")) })
	srv = httptest.NewUnstartedServer(mux)
	srv.Config.BaseContext = func(net.Listener) context.Context { return ctx }
	srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if tcp, ok := c.(*net.TCPConn); ok && state == http.StateNew {
			_ = tcp.SetWriteBuffer(4 << 10)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, opened, done
}

// A client that stopped reading leaves the handler blocked in a write, where it
// waits on nothing else: the write fails as the token expires, so the stream
// ends then too.
func TestSSE_EndsAtExpiryWithAWriteBlocked(t *testing.T) {
	t.Parallel()
	topic := mq.Topic{Tenant: tenant.Default, Table: "clicks"}
	hub := stream.NewHub(nil, nil, nil)
	claims, exp := expiringAfter(2 * time.Second)
	ctx, logs := logtest.With(auth.WithClaims(t.Context(), claims), slog.LevelInfo)
	srv, writer, ended := expiryServer(ctx, t, &StreamHandler{Hub: hub})

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.(*net.TCPConn).SetReadBuffer(4<<10))
	_, err = fmt.Fprintf(conn, "GET /v1/stream?table=clicks HTTP/1.1\r\nHost: test\r\n\r\n") // and never reads
	require.NoError(t, err)
	require.Eventually(t, func() bool { return hub.Len(topic) == 1 }, 5*time.Second, time.Millisecond)

	event := []byte(strings.Replace(clickEvent("2026-11-23T10:00:01Z", 1), "[1]", `["`+strings.Repeat("x", 256<<10)+`"]`, 1))
	require.Greater(t, len(event), 256<<10, "the row was not padded")
	w := <-writer
	require.Eventually(t, func() bool {
		hub.Broadcast(topic, event)
		return w.blockedFor(100 * time.Millisecond)
	}, 5*time.Second, 5*time.Millisecond, "no write blocked")
	require.True(t, time.Now().Before(exp), "the write blocked too late to show what its token's expiry does")
	select {
	case <-ended:
		assert.False(t, time.Now().Before(exp), "ended before its token expired")
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked write held the stream open past its token's expiry")
	}
	closed := logLines(t, logs, "SSE stream closed")
	require.Len(t, closed, 1)
	assert.Equal(t, endTokenExpired, closed[0]["end"])
}

// resumePointCutOff fails the write of a resume point at exp, as a write
// deadline does one that is blocked.
type resumePointCutOff struct {
	*httptest.ResponseRecorder
	exp time.Time
}

func (w resumePointCutOff) Write(p []byte) (int, error) {
	if strings.HasPrefix(string(p), "id: ") {
		time.Sleep(time.Until(w.exp))
		return 0, os.ErrDeadlineExceeded
	}
	return w.ResponseRecorder.Write(p)
}

// The close line names the expiry for a resume point cut off by it, which is
// no frame to count, as it does for a frame.
func TestSSE_ResumePointCutOffByExpiry(t *testing.T) {
	t.Parallel()
	claims, exp := expiringSoon()
	ctx, logs := logtest.With(auth.WithClaims(context.Background(), claims), slog.LevelInfo)
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/stream?table=clicks", nil)
	(&StreamHandler{Hub: stream.NewHub(nil, nil, nil)}).Handle(resumePointCutOff{httptest.NewRecorder(), exp}, withTenant(req))
	closed := logLines(t, logs, "SSE stream closed")
	require.Len(t, closed, 1)
	assert.Equal(t, endTokenExpired, closed[0]["end"])
}

// The write deadline a stream sets is its connection's, and goes with the
// stream: the client reconnects over the same connection, which answers past
// the old token's expiry.
func TestSSE_ExpiryLeavesTheConnectionUsable(t *testing.T) {
	t.Parallel()
	claims, exp := expiringSoon()
	srv, _, _ := expiryServer(auth.WithClaims(t.Context(), claims), t, &StreamHandler{Hub: stream.NewHub(nil, nil, nil)})
	get := func(path string) (body string, reused bool) {
		ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(i httptrace.GotConnInfo) { reused = i.Reused }})
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
		require.NoError(t, err)
		res, err := srv.Client().Do(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		b, err := io.ReadAll(res.Body)
		require.NoError(t, err, "a stream that expired ends cleanly")
		return string(b), reused
	}
	body, _ := get("/v1/stream?table=clicks")
	assert.Contains(t, body, ": connected")
	assert.False(t, time.Now().Before(exp))
	body, reused := get("/ping")
	assert.Equal(t, "pong", body)
	assert.True(t, reused, "over the stream's own connection")
}
