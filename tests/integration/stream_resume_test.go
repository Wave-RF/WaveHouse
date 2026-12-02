//go:build integration

package tests

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sseFrame is one frame of a stream: a row, with its id line when it has one
// and its data, or a resume point, which is an id line alone.
type sseFrame struct{ id, data string }

// openSSE opens GET /v1/stream?query on baseURL with headers, and returns its
// row frames and resume points as they arrive, once the stream is open; schema
// frames and comments are skipped. drop closes the connection, as a viewer
// going away does.
func openSSE(t *testing.T, baseURL, query string, headers map[string]string) (frames <-chan sseFrame, drop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/stream?"+query, nil)
	require.NoError(t, err)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req) //nolint:bodyclose // closed by the reader below, on cancel
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	out := make(chan sseFrame, 256)
	connected := make(chan struct{})
	go func() {
		defer func() { _ = resp.Body.Close() }()
		defer close(out)
		var (
			f      sseFrame
			schema bool
		)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			line := sc.Text()
			switch {
			case line == ": connected":
				close(connected)
			case strings.HasPrefix(line, "event: "):
				schema = true
			case strings.HasPrefix(line, "id: "):
				f.id = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "data: "):
				f.data += strings.TrimPrefix(line, "data: ")
			case line == "":
				if (f.data != "" || f.id != "") && !schema {
					out <- f
				}
				f, schema = sseFrame{}, false
			}
		}
	}()
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("the stream never opened")
	}
	return out, cancel
}

// awaitFrame reads frames until one's data contains want, and returns it with
// every frame read on the way.
func awaitFrame(t *testing.T, frames <-chan sseFrame, want string) (sseFrame, []sseFrame) {
	t.Helper()
	var seen []sseFrame
	deadline := time.After(30 * time.Second)
	for {
		select {
		case f, ok := <-frames:
			require.True(t, ok, "the stream ended before a row with %q; read %v", want, seen)
			seen = append(seen, f)
			if strings.Contains(f.data, want) {
				return f, seen
			}
		case <-deadline:
			t.Fatalf("no row with %q within 30s; read %v", want, seen)
		}
	}
}

// awaitFrames reads frames until each of wants is in some frame's data, in
// whatever order they arrive, and returns every frame read. A replay sends a
// row the worker wrote while it ran after the ones still waiting, so the rows
// of one replay have no order to wait on.
func awaitFrames(t *testing.T, frames <-chan sseFrame, wants ...string) []sseFrame {
	t.Helper()
	var seen []sseFrame
	missing := func() []string {
		var out []string
		for _, want := range wants {
			if !slices.ContainsFunc(seen, func(f sseFrame) bool { return strings.Contains(f.data, want) }) {
				out = append(out, want)
			}
		}
		return out
	}
	deadline := time.After(30 * time.Second)
	for len(missing()) > 0 {
		select {
		case f, ok := <-frames:
			require.True(t, ok, "the stream ended before rows with %v; read %v", missing(), seen)
			seen = append(seen, f)
		case <-deadline:
			t.Fatalf("no rows with %v within 30s; read %v", missing(), seen)
		}
	}
	return seen
}

// firstLive sends rows with send, one every half second, until one arrives on
// frames, and returns its frame. A stream says ": connected" before it is
// registered for live rows (#784), so a row sent right after may not arrive.
func firstLive(t *testing.T, frames <-chan sseFrame, send func()) sseFrame {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		send()
		tick := time.After(500 * time.Millisecond)
		for waiting := true; waiting; {
			select {
			case f, open := <-frames:
				require.True(t, open, "the stream ended before a row arrived live")
				if f.data != "" {
					return f
				}
			case <-tick:
				waiting = false
			case <-deadline:
				t.Fatal("no row arrived live")
			}
		}
	}
}

// resumePointOf waits for the stream's next resume point and returns its id.
func resumePointOf(t *testing.T, frames <-chan sseFrame) string {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case f, open := <-frames:
			require.True(t, open, "the stream ended before it gave a resume point")
			if f.data == "" {
				return f.id
			}
		case <-deadline:
			t.Fatal("the stream gave no resume point")
		}
	}
}

// TestStream_ADroppedViewerResumesWithoutAHole drives a viewer through the
// real HTTP stack on the embedded broker. One that opens with no point of its
// own and drops before any row arrives comes back with the resume point the
// stream gave it. One that reads a row live and drops comes back with that
// row's id. Either is sent every row accepted while it was away, first while
// they still wait in the queue for their batch and again after the worker has
// written them, and none of the replayed frames moves its resume point, so a
// drop in the middle of a replay starts that replay over rather than skipping
// its tail.
func TestStream_ADroppedViewerResumesWithoutAHole(t *testing.T) {
	e := env(t)
	ctx := context.Background()
	table := createTable(t, "id String", "ORDER BY id")
	query := "table=" + url.QueryEscape(table)
	post := func(id string) {
		t.Helper()
		resp, err := httpPost(ctx, e.baseURL+"/v1/ingest?"+query, "application/json", strings.NewReader(fmt.Sprintf(`{"id":%q}`, id)))
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}
	written := func(id string) bool {
		var n uint64
		err := e.chConn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s WHERE id = '%s'", table, id)).Scan(&n)
		return err == nil && n == 1
	}

	ids := func(frames []sseFrame) string {
		var b strings.Builder
		for _, f := range frames {
			b.WriteString(f.data)
		}
		return b.String()
	}

	// Opened with no point, and gone before its first row: the stream said
	// where it was caught up to, so nothing accepted since is skipped.
	quiet, drop := openSSE(t, e.baseURL, query, nil)
	opened := resumePointOf(t, quiet)
	drop()
	for _, id := range []string{"early-1", "early-2"} {
		post(id)
	}
	early, drop := openSSE(t, e.baseURL, query, map[string]string{"Last-Event-ID": opened})
	got := awaitFrames(t, early, "early-1", "early-2")
	assert.Contains(t, ids(got), "early-1")
	drop()

	live, drop := openSSE(t, e.baseURL, query, nil)
	last := firstLive(t, live, func() { post("seen") })
	require.NotEmpty(t, last.id, "a live row carries the id a viewer resumes from")
	drop()

	// Accepted while the viewer is away.
	for _, id := range []string{"missed-1", "missed-2", "missed-3"} {
		post(id)
	}
	resume := map[string]string{"Last-Event-ID": last.id}

	// It comes back at once: the rows are in the queue, waiting for their
	// batch, or already written. It drops again after the first of them.
	back, drop := openSSE(t, e.baseURL, query, resume)
	first, _ := awaitFrame(t, back, "missed-1")
	assert.Empty(t, first.id, "a replayed row moves no resume point")
	drop()

	// So it resumes from the same id, and is sent all three.
	back, drop = openSSE(t, e.baseURL, query, resume)
	got = awaitFrames(t, back, "missed-1", "missed-2", "missed-3")
	for _, id := range []string{"missed-1", "missed-2", "missed-3"} {
		assert.Contains(t, ids(got), id)
	}
	drop()

	// And again once the worker has written them: they are replayed from the
	// history now, for the tenant's window from the write.
	require.Eventually(t, func() bool { return written("missed-3") }, 30*time.Second, 250*time.Millisecond, "the rows never reached ClickHouse")
	back, _ = openSSE(t, e.baseURL, query, resume)
	got = awaitFrames(t, back, "missed-1", "missed-2", "missed-3")
	for _, id := range []string{"missed-1", "missed-2", "missed-3"} {
		assert.Contains(t, ids(got), id)
	}
	for _, f := range got {
		if f.data != "" {
			assert.Empty(t, f.id, "a replayed row moves no resume point: %s", f.data)
		}
	}
	// Written whole, the replay is followed by where the viewer is caught up
	// to: later than the row it came back with.
	caughtUp, err := time.Parse(time.RFC3339Nano, resumePointOf(t, back))
	require.NoError(t, err)
	cameBackWith, err := time.Parse(time.RFC3339Nano, last.id)
	require.NoError(t, err)
	assert.True(t, caughtUp.After(cameBackWith), "caught up to %s, came back with %s", caughtUp, cameBackWith)

	// The stream then carries on live, and a live row moves the resume point.
	deadline := time.After(30 * time.Second)
	for arrived := false; !arrived; {
		post("after")
		tick := time.After(500 * time.Millisecond)
		for waiting := true; waiting && !arrived; {
			select {
			case f, open := <-back:
				require.True(t, open, "the stream ended before a live row arrived")
				arrived = strings.Contains(f.data, "after") && f.id != ""
			case <-tick:
				waiting = false
			case <-deadline:
				t.Fatal("no live row after the replay")
			}
		}
	}
}
