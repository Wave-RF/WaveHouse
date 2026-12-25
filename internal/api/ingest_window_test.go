package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventLines is n NDJSON clicks records with ids e1..en.
func eventLines(t *testing.T, n int) []string {
	t.Helper()
	lines := make([]string, n)
	for i := range n {
		lines[i] = jsonLine(t, map[string]any{"page": "/p", "event_id": fmt.Sprintf("e%d", i+1)})
	}
	return lines
}

// A dedupe stage publish failing at record k stops the batch there, in
// whichever window k falls: the records before k stay on the stage, in order,
// no publish is tried after the k-th, and the answer follows the error's class
// (a client that went away mid-publish is the 499, #947).
func TestIngest_Windows_PublishFailureAtK(t *testing.T) {
	t.Parallel()
	// Three windows of 8: the same cuts as the default window, at unit scale.
	runPublishFailureAtK(t, 8, 22, publishFailureKs{midFirst: 4, midSecond: 12, midLast: 21})
}

// publishFailureKs places the failing publish within the windows of a run.
type publishFailureKs struct{ midFirst, midSecond, midLast int }

func runPublishFailureAtK(t *testing.T, window, n int, ks publishFailureKs) {
	t.Helper()
	refused := fmt.Errorf("%w: maximum bytes exceeded", mq.ErrQueueFull)
	unavailable := fmt.Errorf("%w: no answer", mq.ErrUnavailable)
	tests := []struct {
		name       string
		k          int
		err        error
		status     int
		retryAfter string
		clientGone bool // the request context canceled during the failing publish
	}{
		{"refused first record", 1, refused, http.StatusServiceUnavailable, "30", false},
		{"refused mid first window", ks.midFirst, refused, http.StatusServiceUnavailable, "30", false},
		{"refused last of first window", window, refused, http.StatusServiceUnavailable, "30", false},
		{"refused first of second window", window + 1, refused, http.StatusServiceUnavailable, "30", false},
		{"refused mid last window", ks.midLast, refused, http.StatusServiceUnavailable, "30", false},
		{"unavailable mid first window", ks.midFirst, unavailable, http.StatusServiceUnavailable, "5", false},
		{"unavailable mid second window", ks.midSecond, unavailable, http.StatusServiceUnavailable, "5", false},
		{"uncertain mid first window", ks.midFirst, context.DeadlineExceeded, http.StatusInternalServerError, "", false},
		{"uncertain mid second window", ks.midSecond, context.DeadlineExceeded, http.StatusInternalServerError, "", false},
		{"client gone mid first window", ks.midFirst, errors.New("publish: context canceled"), statusClientClosedRequest, "", true},
		{"client gone mid second window", ks.midSecond, errors.New("publish: context canceled"), statusClientClosedRequest, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pub := &testutil.MockPublisher{}
			stage := &testutil.MockPublisher{Err: tt.err, ErrAfter: tt.k - 1}
			h := dedupHandler(t, pub, stage, false)
			h.window = window

			req := ndjsonRequest(t, "clicks", eventLines(t, n)...)
			if tt.clientGone {
				// Live for the k-1 publishes that land, canceled in the k-th.
				ctx, cancel := context.WithCancel(req.Context())
				t.Cleanup(cancel)
				stage.BeforeErr = cancel
				req = req.WithContext(ctx)
			}
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(req))
			require.Equal(t, tt.status, w.Code)
			assert.Equal(t, tt.retryAfter, w.Header().Get("Retry-After"))

			want := make([]string, tt.k-1)
			for i := range want {
				want[i] = fmt.Sprintf("e%d", i+1)
			}
			assert.Equal(t, want, stagedIDs(stage))
			assert.Equal(t, tt.k, stage.Calls(), "the refused publish is the last one tried")
			assert.Zero(t, pub.Calls(), "a keyed record never goes to the ingest queue")
		})
	}
}

// Rejects, repeated ids and id-less records keep their places in the results
// across windows, over both batch formats: a repeat is accepted like any
// other record, and each queue gets its records in the order they were sent.
func TestIngest_Windows_OutcomesStayInOrder(t *testing.T) {
	t.Parallel()
	org := "o1"
	checkedPolicy := staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
		"clicks": {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"org_id": {Eq: &org}}}}},
	}})
	records := []map[string]any{
		{"page": "/a", "event_id": "e1"},
		{"page": "/b", "event_id": "e1"}, // repeat inside one window
		{"page": "/c", "org_id": "o2"},   // reject: the role's insert check
		{"page": "/d", "event_id": "e2"},
		{"page": "/e", "event_id": "e1"}, // repeat across windows
		{"page": "/f"},                   // no id: straight to the ingest queue
	}
	requests := map[string]func() *http.Request{
		"ndjson": func() *http.Request {
			lines := make([]string, len(records))
			for i, r := range records {
				lines[i] = jsonLine(t, r)
			}
			return ndjsonRequest(t, "clicks", lines...)
		},
		"json array": func() *http.Request { return ingestRequest(t, "clicks", records) },
	}
	for name, req := range requests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pub := &testutil.MockPublisher{}
			stage := &testutil.MockPublisher{}
			h := dedupHandler(t, pub, stage, false)
			h.PolicySource = checkedPolicy
			h.window = 3

			r := req()
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(r.WithContext(auth.WithRole(r.Context(), "writer"))))
			require.Equal(t, http.StatusOK, w.Code)
			resp := decodeBatchResult(t, w)
			require.Len(t, resp.Results, 6)
			assert.Equal(t, []recordResult{
				{Index: 1, Ok: true},
				{Index: 2, Ok: true},
				{Index: 3, Error: `check failed for column "org_id"`},
				{Index: 4, Ok: true},
				{Index: 5, Ok: true},
				{Index: 6, Ok: true},
			}, resp.Results)
			assert.Equal(t, 6, resp.Total)
			assert.Equal(t, 5, resp.Succeeded)
			assert.Equal(t, []string{"e1", "e1", "e2", "e1"}, stagedIDs(stage))
			assert.Equal(t, []string{"/a", "/b", "/d", "/e"}, publishedPages(t, stage))
			assert.Equal(t, []string{"/f"}, publishedPages(t, pub))
		})
	}
}
