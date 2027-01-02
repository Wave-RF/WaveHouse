package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/internal/typelayer/typelayertest"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// snowRegistry has one table, clicks, that declines any body with a record
// omitting sid: its DEFAULT is one chtypes does not evaluate.
func snowRegistry(t *testing.T) *discovery.SchemaRegistry {
	return testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{
		Name: "clicks",
		Columns: []discovery.Column{
			{Name: "page", Type: "String", Position: 1},
			{Name: "sid", Type: "UInt64", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateSnowflakeID()", Position: 2},
		},
	}})
}

// takeSlots takes every parse slot of h's engine until the test ends, or until
// the slot's own release. A canceled context gets a free slot and, once none is
// left, its error at once instead of after the wait.
func takeSlots(t *testing.T, h *IngestHandler) (releases []func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for {
		release, err := h.Types.TakeParseSlot(ctx)
		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
			require.NotEmpty(t, releases)
			return releases
		}
		release = sync.OnceFunc(release)
		t.Cleanup(release)
		releases = append(releases, release)
	}
}

// TestIngestRefusals_EveryReason: a request refused whole before any of its
// records is counted is counted once, under its reason, and one whose records
// are counted is not. Not parallel: it swaps the counters, which bind to the
// first global provider.
func TestIngestRefusals_EveryReason(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	refusals, err := newIngestRefusalsCounter(meter)
	require.NoError(t, err)
	records, err := newIngestRecordsCounter(meter)
	require.NoError(t, err)
	savedRefusals, savedRecords := ingestRefusals, ingestRecords
	ingestRefusals, ingestRecords = refusals, records
	t.Cleanup(func() { ingestRefusals, ingestRecords = savedRefusals, savedRecords })
	// Each is cumulative, so each case reads what it added.
	totals := func() (byReason map[string]int64, recorded int64) {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		byReason = map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, md := range sm.Metrics {
				for _, dp := range md.Data.(metricdata.Sum[int64]).DataPoints {
					if md.Name == "wavehouse_ingest_records_total" {
						recorded += dp.Value
						continue
					}
					table, _ := dp.Attributes.Value(attribute.Key("table"))
					assert.Equal(t, "clicks", table.AsString())
					reason, _ := dp.Attributes.Value(attribute.Key("reason"))
					byReason[reason.AsString()] += dp.Value
				}
			}
		}
		return byReason, recorded
	}

	one := func(t *testing.T) *http.Request {
		return ingestRequest(t, "clicks", map[string]any{"page": "/a"})
	}
	send := func(contentType, body string) func(*testing.T) *http.Request {
		return func(t *testing.T) *http.Request { return rawIngestRequest(t, "clicks", contentType, body) }
	}
	canceled := func(t *testing.T) *http.Request {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return one(t).WithContext(ctx)
	}
	expired := func(t *testing.T) *http.Request {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		t.Cleanup(cancel)
		return one(t).WithContext(ctx)
	}
	busy := func(t *testing.T, h *IngestHandler) { takeSlots(t, h) }
	tests := []struct {
		name   string
		setup  func(*testing.T, *IngestHandler)
		req    func(*testing.T) *http.Request
		status int
		reason string // "" when the records are counted instead
	}{
		{"a role that may not insert", func(_ *testing.T, h *IngestHandler) {
			h.PolicySource = staticPolicy(&policy.Policy{})
		}, one, 403, refusalForbidden},
		{"a view", func(t *testing.T, h *IngestHandler) {
			h.Registry = fixedRegistry(testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{Name: "clicks", Columns: []discovery.Column{{Name: "page", Type: "String"}}, DDL: "CREATE VIEW d.clicks AS SELECT page FROM d.pages"}}))
		}, one, 400, refusalReadOnly},
		{"no supported content type", nil, send("text/plain", "x"), 415, refusalContentType},
		{"a body over the cap", func(_ *testing.T, h *IngestHandler) { h.maxRequestBytes = 4 }, one, 413, refusalTooLarge},
		{"a body that breaks off", nil, func(t *testing.T) *http.Request {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ingest?table=clicks", iotest.ErrReader(errors.New("reset")))
			req.Header.Set("Content-Type", "application/json")
			return req
		}, 400, refusalUnreadable},
		{"no bytes", nil, send("application/json", " \n"), 400, refusalEmpty},
		{"no record", nil, send("application/json", ";"), 400, refusalEmpty},
		{"every parse slot taken", busy, one, 503, refusalBusy},
		{"past the time limit", func(t *testing.T, h *IngestHandler) {
			reg := wideRegistry(t)
			h.Registry, h.Types = fixedRegistry(reg), typelayertest.TestEngine(t, reg.List()...)
			h.ParseTimeout = func(*settings.Store) time.Duration { return time.Nanosecond }
		}, send("application/x-ndjson", manyClicks(twoWindows, 0, "")), 422, refusalTimeLimit},
		{"a body the engine cannot judge", func(t *testing.T, h *IngestHandler) {
			reg := snowRegistry(t)
			h.Registry, h.Types = fixedRegistry(reg), typelayertest.TestEngine(t, reg.List()...)
		}, one, 422, refusalDeclined},
		{"a table the type layer does not have", func(t *testing.T, h *IngestHandler) { h.Types = typelayertest.TestEngine(t) }, one, 503, refusalUnavailable},
		{"no type layer", func(_ *testing.T, h *IngestHandler) { h.Types = nil }, one, 503, refusalUnavailable},
		{"a role that cannot be enforced", func(_ *testing.T, h *IngestHandler) {
			h.PolicySource = viewerInsertPolicy(&policy.InsertPermissions{DenyColumns: []string{"page", "button", "count", "event_id", "org_id"}})
		}, func(t *testing.T) *http.Request {
			return viewerIngestRequest(t, "clicks", map[string]any{"page": "/a"})
		}, 500, refusalRoleRefused},
		{"the deadline passed while waiting", busy, expired, 500, refusalFailed},
		{"the client left while waiting", busy, canceled, statusClientClosedRequest, refusalCanceled},
		{"accepted", nil, one, 200, ""},
		{"refused by the parser", nil, send("application/json", `{"nope":1}`), 400, ""},
	}
	covered := map[string]bool{}
	for _, tt := range tests {
		covered[tt.reason] = true
		t.Run(tt.name, func(t *testing.T) {
			before, recorded := totals()
			h := newTestIngestHandler(t, testRegistry(t), &testutil.MockPublisher{})
			if tt.setup != nil {
				tt.setup(t, h)
			}
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(tt.req(t)))
			require.Equal(t, tt.status, w.Code, w.Body.String())

			after, nowRecorded := totals()
			added := map[string]int64{}
			for reason, n := range after {
				if d := n - before[reason]; d != 0 {
					added[reason] = d
				}
			}
			if tt.reason == "" {
				assert.Empty(t, added)
				assert.Equal(t, recorded+1, nowRecorded)
				return
			}
			assert.Equal(t, map[string]int64{tt.reason: 1}, added)
			assert.Equal(t, recorded, nowRecorded, "no record is counted too")
		})
	}
	for _, reason := range refusalReasons {
		assert.True(t, covered[reason], "no case for %q", reason)
	}
}

// TestEngineAbort: what each failure of the type layer answers. One a retry
// cannot help says so, one that clears by itself says when, and a second
// request in the same minute logs nothing. Not parallel: it captures the
// process-wide default logger.
func TestEngineAbort(t *testing.T) {
	const unavailable, failed = "ingest validation is unavailable", "validation failed"
	final := new(false)
	tests := []struct {
		name       string
		err        error
		status     int
		message    string
		retryAfter string
		retryable  *bool
		refusal    string
		level      string // of the one line logged
	}{
		{"not bound yet", &typelayer.Unavailable{Cause: "c"}, 503, unavailable, "5", nil, refusalUnavailable, "ERROR"},
		{"an operator's to end", &typelayer.Unavailable{Cause: "c", Standing: true}, 503, unavailable, "", final, refusalUnavailable, "ERROR"},
		{"recompiled between windows", typelayer.ErrRecompiled, 503, unavailable, "5", nil, refusalUnavailable, "WARN"},
		{"no slot", typelayer.ErrBusy, 503, "ingest validation is busy", "1", nil, refusalBusy, "WARN"},
		{"no long body's place", typelayer.ErrLongBusy, 503, "ingest validation is busy", "5", nil, refusalBusy, "WARN"},
		{"time limit", typelayer.ErrTimeLimit, 422, "ingest validation took longer than the time limit (90s), set by ingest.parse_timeout", "", nil, refusalTimeLimit, "WARN"},
		{"a role that cannot be enforced", &typelayer.RoleRefused{Cause: "c"}, 500, "this role's insert permissions cannot be enforced on this table", "", final, refusalRoleRefused, "ERROR"},
		{"a call chtypes refuses", fmt.Errorf("%w: no such setting", typelayer.ErrCallRefused), 500, failed, "", final, refusalFailed, "ERROR"},
		{"a library fault", errors.New("chtypes: internal error"), 500, failed, "", nil, refusalFailed, "ERROR"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := logtest.Capture(t, slog.LevelDebug)
			h := &IngestHandler{}
			for range 2 {
				got := h.engineAbort(context.Background(), tenant.Default, "clicks", 90*time.Second, tt.err)
				assert.Equal(t, tt.status, got.Status)
				assert.Equal(t, tt.message, got.Message)
				assert.Equal(t, tt.retryAfter, got.RetryAfter)
				assert.Equal(t, tt.retryable, got.Retryable)
				assert.Equal(t, tt.refusal, got.Refusal)
			}
			lines := allLogLines(t, buf)
			require.Len(t, lines, 1)
			assert.Equal(t, tt.level, lines[0]["level"])
			assert.Equal(t, "clicks", lines[0]["table"])
			assert.EqualValues(t, tenant.Default, lines[0]["tenant"])
			if tt.refusal == refusalTimeLimit {
				assert.Equal(t, "1m30s", lines[0]["limit"])
			}
		})
	}

	t.Run("a recompile does not hide an outage", func(t *testing.T) {
		buf := logtest.Capture(t, slog.LevelDebug)
		h := &IngestHandler{}
		h.engineAbort(context.Background(), tenant.Default, "clicks", 0, typelayer.ErrRecompiled)
		h.engineAbort(context.Background(), tenant.Default, "clicks", 0, &typelayer.Unavailable{Cause: "c"})
		assert.Len(t, allLogLines(t, buf), 2)
	})
}

// TestIngest_StandingOutageIsNotRetryable: a table only an operator can bring
// back answers 503 with retryable:false and no Retry-After, before the body is
// read, and never says why.
func TestIngest_StandingOutageIsNotRetryable(t *testing.T) {
	t.Parallel()
	reg := testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{
		Name: "clicks",
		Columns: []discovery.Column{
			{Name: "page", Type: "String", Position: 1},
			{Name: "sig", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "hex(HMAC('SHA256', page, '[HIDDEN]'))", Position: 2},
		},
	}})
	pub := &testutil.MockPublisher{}
	h := newTestIngestHandler(t, reg, pub)
	w := httptest.NewRecorder()
	h.Handle(w, withTenant(ingestRequest(t, "clicks", map[string]any{"page": "/a"})))
	assertStandingOutage(t, w, pub)
}

// TestIngest_SemicolonEndsTheData: ClickHouse's JSON reader takes `;` as the
// end of the data, so a body of nothing else holds no record: the empty body's
// 400 for a single object, a batch of none for a batch.
func TestIngest_SemicolonEndsTheData(t *testing.T) {
	t.Parallel()
	noRecords := map[string]any{"total": 0.0, "succeeded": 0.0, "failed": 0.0, "results": []any{}}
	tests := []struct {
		contentType, body string
		status            int
		want              map[string]any
		published         int
	}{
		{"application/json", ";", 400, map[string]any{"error": "empty body"}, 0},
		{"application/json", " ;\n", 400, map[string]any{"error": "empty body"}, 0},
		{"application/json", `{"page":"/a"};`, 200, map[string]any{"ok": true}, 1},
		{"application/x-ndjson", ";", 200, noRecords, 0},
		{"application/json", "[];", 200, noRecords, 0},
	}
	for _, tt := range tests {
		t.Run(tt.contentType+" "+tt.body, func(t *testing.T) {
			t.Parallel()
			pub := &testutil.MockPublisher{}
			h := newTestIngestHandler(t, testRegistry(t), pub)
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(rawIngestRequest(t, "clicks", tt.contentType, tt.body)))
			testutil.AssertJSONResponse(t, w, tt.status, tt.want)
			assert.Len(t, pub.Messages, tt.published)
		})
	}
}

// TestIngest_DeclinesAreWarnings: a body the engine cannot judge is the
// client's to send again at will, so it writes one WARN a minute per table and
// no ERROR. Not parallel: it captures the process-wide default logger.
func TestIngest_DeclinesAreWarnings(t *testing.T) {
	buf := logtest.Capture(t, slog.LevelWarn)
	h := newTestIngestHandler(t, snowRegistry(t), &testutil.MockPublisher{})
	for range 3 {
		w := httptest.NewRecorder()
		h.Handle(w, withTenant(ingestRequest(t, "clicks", map[string]any{"page": "/a"})))
		require.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
	}
	lines := allLogLines(t, buf)
	require.Len(t, lines, 1)
	assert.Equal(t, "WARN", lines[0]["level"])
	assert.Equal(t, "validation engine declined the body", lines[0]["msg"])
	assert.Contains(t, lines[0]["reason"], "non-reproducible-expression")
}

// TestIngest_LinesQuoteNoRecord: a refusal's answer can quote the record to its sender, but
// no log line and no span holds a value of it, an EPHEMERAL column's least of all, which is
// never stored. Not parallel: it captures the default logger and the tracer provider.
func TestIngest_LinesQuoteNoRecord(t *testing.T) {
	const mark = "xmarkedx"
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		_ = tp.Shutdown(context.Background())
	})
	column := func(name, typ, kind, expr string) discovery.Column {
		return discovery.Column{Name: name, Type: typ, HasDefault: kind != "", DefaultKind: kind, DefaultExpression: expr}
	}
	tables := []*discovery.TableSchema{
		{Name: "users", Columns: []discovery.Column{
			column("id", "UInt32", "", ""), column("a", "UInt32", "", ""), column("at", "DateTime64(3)", "", ""), column("owner", "String", "", ""),
			column("ep", "String", "EPHEMERAL", ""), column("h", "String", "DEFAULT", "upper(ep)"),
		}},
		{Name: "unread", Columns: []discovery.Column{
			column("ep", "String", "EPHEMERAL", ""), column("h", "String", "DEFAULT", "upper(ep)"), column("sid", "UInt64", "DEFAULT", "generateSnowflakeID()"),
		}},
	}
	for _, c := range tables {
		for i := range c.Columns {
			c.Columns[i].Position = uint64(i + 1)
		}
	}
	h := newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, tables), &testutil.MockPublisher{})
	owner := "someone else"
	h.PolicySource = staticPolicy(&policy.Policy{DefaultRole: "writer", Tables: map[string]policy.TablePolicy{
		"users":  {"writer": {Insert: &policy.InsertPermissions{}}, "owner": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"owner": {Eq: &owner}}}}},
		"unread": {"writer": {Insert: &policy.InsertPermissions{}}},
	}})
	refused := map[string]any{"msg": "ingest body refused by the parser", "level": "WARN", "tenant": "0", "table": "users"}
	for _, tt := range []struct {
		name, role, table, contentType, body string
		status                               int
		quoted                               bool
		line                                 map[string]any
	}{
		{"CSV", "writer", "users", "text/csv; header=present", "id,a,ep\n1,2,x\n1,zz," + mark + "\n", 400, true, refused},
		{"TSV", "writer", "users", "text/tab-separated-values; header=present", "id\ta\tep\n1\tzz\t" + mark + "\n", 400, true, refused},
		{"JSON", "writer", "users", "application/json", `{"id":"zz","ep":"` + mark + `"}`, 400, true, refused},
		{"NDJSON", "writer", "users", "application/x-ndjson", `{"id":1,"ep":"x"}` + "\n" + `{"id":zz,"ep":"` + mark + `"}`, 400, true, refused},
		{"body declined", "writer", "unread", "application/json", `{"ep":"` + mark + `"}`, 422, false, map[string]any{"msg": "validation engine declined the body", "table": "unread"}},
		{"record declined", "writer", "users", "application/json", `{"at":"0001-01-01T00:00:00+09:00","owner":"` + mark + `","ep":"` + mark + `"}`, 422, false, map[string]any{"msg": "validation engine declined a record"}},
		{"check failed", "owner", "users", "application/json", `{"owner":"` + mark + `","ep":"` + mark + `"}`, 403, false, map[string]any{"msg": "check clause failed"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec.Reset()
			buf := logtest.Capture(t, slog.LevelDebug)
			req := rawIngestRequest(t, tt.table, tt.contentType, tt.body)
			w := httptest.NewRecorder()
			h.Handle(w, withTenant(req.WithContext(auth.WithRole(req.Context(), tt.role))))
			require.Equal(t, tt.status, w.Code, w.Body.String())
			assert.Equal(t, tt.quoted, strings.Contains(w.Body.String(), mark), w.Body.String())

			assert.NotContains(t, buf.String(), mark)
			assert.NotContains(t, buf.String(), "zz")
			lines := allLogLines(t, buf)
			require.Len(t, lines, 1)
			for key, want := range tt.line {
				assert.Equal(t, want, lines[0][key], "%s in %v", key, lines[0])
			}
			if tt.quoted {
				assert.Contains(t, lines[0], "exception_code")
				assert.Contains(t, lines[0], "record")
			}
			spans := spansNamed(rec, "IngestHandler.Handle")
			require.Len(t, spans, 1)
			assert.NotContains(t, fmt.Sprintf("%+v", tracetest.SpanStubsFromReadOnlySpans(rec.Ended())), mark)
		})
	}
}
