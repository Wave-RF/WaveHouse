package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// TestIngestRecords_EveryResult: each record POST /v1/ingest reads is counted
// once under its result, in single and batch bodies, and a refusal before any
// record is read counts nothing (#896). A body the parser refuses counts its
// records up to the one refused as invalid_body, and none of it is published. Not parallel: it swaps the counter,
// which binds to the first global provider.
func TestIngestRecords_EveryResult(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	counter, err := newIngestRecordsCounter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test"))
	require.NoError(t, err)
	saved := ingestRecords
	ingestRecords = counter
	t.Cleanup(func() { ingestRecords = saved })
	// The counter is cumulative, so each case reads what it added.
	totals := func() map[string]int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		out := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, md := range sm.Metrics {
				for _, dp := range md.Data.(metricdata.Sum[int64]).DataPoints {
					table, _ := dp.Attributes.Value(attribute.Key("table"))
					assert.Equal(t, "clicks", table.AsString())
					result, _ := dp.Attributes.Value(attribute.Key("result"))
					out[result.AsString()] += dp.Value
				}
			}
		}
		return out
	}

	plain := func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
		return newTestIngestHandler(t, testRegistry(t), pub)
	}
	// deduped has dedupe on, with pub as the dedupe stage: a case's pubErr
	// then fails the stage, and an id-less record goes to an ingest queue
	// that takes it.
	deduped := func(requireID bool) func(*testing.T, *testutil.MockPublisher) *IngestHandler {
		return func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
			return dedupHandler(t, &testutil.MockPublisher{}, pub, requireID)
		}
	}
	writer := func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
		h := plain(t, pub)
		h.PolicySource = staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
			"clicks": {"writer": {Insert: &policy.InsertPermissions{AllowColumns: []string{"page"}}}},
		}})
		return h
	}
	asWriter := func(r *http.Request) *http.Request { return r.WithContext(auth.WithRole(r.Context(), "writer")) }
	org := "o1"
	checkedPolicy := staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
		"clicks": {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"org_id": {Eq: &org}}}}},
	}})
	checked := func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
		h := plain(t, pub)
		h.PolicySource = checkedPolicy
		return h
	}
	// undecidable has a check chtypes will not compile: a DateTime64 against
	// a string it cannot read.
	undecidable := func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
		h := newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{Name: "clicks", Columns: []discovery.Column{
			{Name: "page", Type: "String", Position: 1}, {Name: "at", Type: "DateTime64(3)", Position: 2},
		}}}), pub)
		h.PolicySource = staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
			"clicks": {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"at": {Eq: new("")}}}}},
		}})
		return h
	}
	checkedDeduped := func(t *testing.T, pub *testutil.MockPublisher) *IngestHandler {
		h := dedupHandler(t, &testutil.MockPublisher{}, pub, false)
		h.PolicySource = checkedPolicy
		return h
	}

	tests := []struct {
		name    string
		handler func(*testing.T, *testutil.MockPublisher) *IngestHandler
		pubErr  error
		after   int // publishes that succeed before pubErr
		req     func(*testing.T) *http.Request
		want    map[string]int64
		// clientGone cancels the request's context in the failing publish,
		// as a client that goes away mid-batch does.
		clientGone bool
	}{
		{"queued", plain, nil, 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultQueued: 1}, false},
		{"unparsable single", plain, nil, 0, func(t *testing.T) *http.Request {
			return rawIngestRequest(t, "clicks", "application/json", `{"page":`)
		}, map[string]int64{resultInvalidBody: 1}, false},
		{"unknown column", plain, nil, 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a", "nope": 1})
		}, map[string]int64{resultInvalidBody: 1}, false},
		{"denied column", writer, nil, 0, func(t *testing.T) *http.Request {
			return asWriter(ingestRequest(t, "clicks", map[string]any{"page": "/a", "button": "b"}))
		}, map[string]int64{resultInvalidBody: 1}, false},
		{"check failed", checked, nil, 0, func(t *testing.T) *http.Request {
			return asWriter(ingestRequest(t, "clicks", map[string]any{"page": "/a", "org_id": "o2"}))
		}, map[string]int64{resultForbidden: 1}, false},
		{"no verdict", undecidable, nil, 0, func(t *testing.T) *http.Request {
			return asWriter(ingestRequest(t, "clicks", map[string]any{"page": "/a"}))
		}, map[string]int64{resultDeclined: 1}, false},
		{"no record", plain, nil, 0, func(t *testing.T) *http.Request {
			return rawIngestRequest(t, "clicks", "application/json", ";")
		}, map[string]int64{}, false},
		{"missing id", deduped(true), nil, 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultMissingID: 1}, false},
		{"queued on the dedupe stage", deduped(false), nil, 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a", "event_id": "e1"})
		}, map[string]int64{resultQueued: 1}, false},
		{"dedupe stage full", deduped(false), fmt.Errorf("%w: maximum bytes exceeded", mq.ErrQueueFull), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a", "event_id": "e1"})
		}, map[string]int64{resultQueueFull: 1}, false},
		{"dedupe stage unavailable", deduped(false), fmt.Errorf("%w: no answer", mq.ErrUnavailable), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a", "event_id": "e1"})
		}, map[string]int64{resultQueueUnavailable: 1}, false},
		{"dedupe stage publish failed mid-batch", deduped(false), errors.New("nats: bad subject"), 1, func(t *testing.T) *http.Request {
			return ndjsonRequest(t, "clicks", eventLines(t, 3)...)
		}, map[string]int64{resultQueued: 1, resultPublishFailed: 2}, false},
		{"queue full", plain, fmt.Errorf("%w: maximum bytes exceeded", mq.ErrQueueFull), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultQueueFull: 1}, false},
		{"queue unavailable", plain, fmt.Errorf("%w: no answer", mq.ErrUnavailable), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultQueueUnavailable: 1}, false},
		{"publish failed", plain, errors.New("nats: bad subject"), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultPublishFailed: 1}, false},
		{"mixed batch", checkedDeduped, nil, 0, func(t *testing.T) *http.Request {
			return asWriter(ndjsonRequest(t, "clicks",
				jsonLine(t, map[string]any{"page": "/a", "event_id": "b1", "org_id": "o1"}),
				jsonLine(t, map[string]any{"page": "/a", "event_id": "b1", "org_id": "o1"}),
				jsonLine(t, map[string]any{"page": "/a", "org_id": "o2"}),
				jsonLine(t, map[string]any{"page": "/b", "org_id": "o1"}),
			))
		}, map[string]int64{resultQueued: 3, resultForbidden: 1}, false},
		{"batch refused at its third record", plain, nil, 0, func(t *testing.T) *http.Request {
			return ndjsonRequest(t, "clicks",
				jsonLine(t, map[string]any{"page": "/a"}),
				jsonLine(t, map[string]any{"page": "/b"}),
				jsonLine(t, map[string]any{"page": "/c", "nope": 1}),
				jsonLine(t, map[string]any{"page": "/d"}),
			)
		}, map[string]int64{resultInvalidBody: 3}, false},
		{"batch cut short by a full queue", plain, fmt.Errorf("%w: maximum bytes exceeded", mq.ErrQueueFull), 1, func(t *testing.T) *http.Request {
			return ndjsonRequest(t, "clicks",
				jsonLine(t, map[string]any{"page": "/a"}),
				jsonLine(t, map[string]any{"page": "/b"}),
				jsonLine(t, map[string]any{"page": "/c"}),
			)
		}, map[string]int64{resultQueued: 1, resultQueueFull: 2}, false},
		{"array that breaks off", plain, nil, 0, func(t *testing.T) *http.Request {
			return rawIngestRequest(t, "clicks", "application/json", `[{"page":"/a"}, {bad]`)
		}, map[string]int64{resultInvalidBody: 2}, false},
		{"array whose first element breaks it", plain, nil, 0, func(t *testing.T) *http.Request {
			return rawIngestRequest(t, "clicks", "application/json", `[{bad]`)
		}, map[string]int64{resultInvalidBody: 1}, false},
		{"array cut off before its end", plain, nil, 0, func(t *testing.T) *http.Request {
			return rawIngestRequest(t, "clicks", "application/json", `[{"page":"/a"}`)
		}, map[string]int64{resultInvalidBody: 1}, false},
		{"client gone before the publish failed", plain, errors.New("nats: connection closed"), 0, func(t *testing.T) *http.Request {
			c, cancel := context.WithCancel(context.Background())
			cancel()
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"}).WithContext(c)
		}, map[string]int64{resultRecordsCanceled: 1}, false},
		{"deadline passed before the publish failed", plain, errors.New("nats: timeout"), 0, func(t *testing.T) *http.Request {
			c, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			t.Cleanup(cancel)
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"}).WithContext(c)
		}, map[string]int64{resultPublishFailed: 1}, false},
		{"unknown table counts nothing", plain, nil, 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "nope", map[string]any{"page": "/a"})
		}, map[string]int64{}, false},
		{"client gone mid-batch", plain, errors.New("nats: context canceled"), 1, func(t *testing.T) *http.Request {
			return ndjsonRequest(t, "clicks",
				jsonLine(t, map[string]any{"page": "/a"}),
				jsonLine(t, map[string]any{"page": "/b"}),
				jsonLine(t, map[string]any{"page": "/c"}),
				jsonLine(t, map[string]any{"page": "/d"}),
			)
		}, map[string]int64{resultQueued: 1, resultRecordsCanceled: 3}, true},
		{"client gone as the queue refused", plain, fmt.Errorf("%w: maximum bytes exceeded", mq.ErrQueueFull), 0, func(t *testing.T) *http.Request {
			return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, map[string]int64{resultRecordsCanceled: 1}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := totals()
			pub := &testutil.MockPublisher{Err: tt.pubErr, ErrAfter: tt.after}
			req := tt.req(t)
			if tt.clientGone {
				ctx, cancel := context.WithCancel(req.Context())
				t.Cleanup(cancel)
				pub.BeforeErr = cancel
				req = req.WithContext(ctx)
			}
			tt.handler(t, pub).Handle(httptest.NewRecorder(), withTenant(req))
			added := map[string]int64{}
			for result, n := range totals() {
				if d := n - before[result]; d != 0 {
					added[result] = d
				}
			}
			assert.Equal(t, tt.want, added)
		})
	}
}
