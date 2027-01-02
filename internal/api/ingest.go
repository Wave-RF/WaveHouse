package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// maxReportedResults caps how many per-record entries are echoed back in a batch
// response. The three counts (total/succeeded/failed) stay
// authoritative; the results array is truncated so a very large batch can't
// produce an unbounded response body. (The 16 MiB inbound body cap already
// bounds input, but full per-record fidelity amplifies even a capped body, so
// keep an explicit ceiling.) The body cap itself, maxRequestBodyBytes, is shared
// with the admin query handler — see internal/api/query.go.
const maxReportedResults = 10000

// ingestWindow is how many records a batch prepares before publishing them
// together: one mq.publish span per window rather than per record, and at
// most one window of encoded envelopes held. The exported rows they are built
// from are held for the whole request, gathered from every parse window, and
// are bounded by the body cap.
const ingestWindow = 256

// IngestHandler handles POST /v1/ingest?table={table}
type IngestHandler struct {
	// Registry yields the request tenant's schema registry.
	Registry RegistrySource
	// Types is the process's type layer: ClickHouse's own parser, which judges
	// every record against the request tenant's compiled schema. Nil is never
	// "skip validation" — nothing else on this path looks at a value — so a
	// handler without one refuses every request it would have judged with a 503.
	Types *typelayer.Engine
	// Dedupe is the dedupe stage (mq.Broker.Dedupe in production): where a
	// record with a dedupe id is published, for the dedupe worker to check
	// against the store and pass on to the ingest queue if it is new (#968).
	// The handler never asks the store itself, so nothing in its answer says
	// whether a record was a duplicate. nil when no stage is wired (tests):
	// every record then goes to Publisher.
	Dedupe DedupePublisher
	// DedupeSettings resolves the effective dedupe settings for a table of the
	// request's tenant ((*settings.Store).DedupeFor in production). Called
	// once per request, so a settings reload lands between requests: the column
	// a record is keyed on is the one its parse was asked about (unsentID).
	// Dedupe is skipped when nil.
	DedupeSettings func(store *settings.Store, table string) settings.Dedupe
	Publisher      mq.Publisher
	PolicySource   PolicySource
	// ParseTimeout resolves how long validating the body of a request of the
	// store's tenant may take (typelayer.IngestOptions.TimeLimit): the
	// tenant's own ingest.parse_timeout within boot config's ceiling, else
	// boot config's default. nil is no limit (tests).
	ParseTimeout func(store *settings.Store) time.Duration

	// maxRequestBytes optionally overrides the default inbound request body cap
	// (maxRequestBodyBytes). When 0, the default applies. Exists so same-package
	// tests can pin the cap-overflow path without allocating 16 MiB per run; not
	// a production tuning knob, hence unexported. Mirrors QueryHandler.
	maxRequestBytes int64
	// window overrides ingestWindow when > 0, for tests and benchmarks.
	window int

	// notices rate-limits the lines a standing condition (a table the type
	// layer cannot serve, a policy it cannot enforce) or a client repeating one
	// body would otherwise write per request.
	notices observability.Notices
}

// DedupePublisher is the part of the dedupe stage the handler uses.
type DedupePublisher interface {
	Publish(ctx context.Context, topic mq.Topic, data []byte, opts ...mq.PublishOpt) error
}

func NewIngestHandler(registry RegistrySource, pub mq.Publisher) *IngestHandler {
	zeroIngestCounters()
	return &IngestHandler{Registry: registry, Publisher: pub}
}

// zeroIngestCounters exports the handler's counters at 0 for every closed
// label set, so the first refused or failed record is an increase a rate()
// or increase() alert sees (#905). They carry table and tenant, so
// observability.ZeroCounter does this only where both labels are dropped.
func zeroIngestCounters() {
	const carries = observability.CarriesTable | observability.CarriesTenant
	observability.ZeroCounter(ingestRecords, carries, observability.LabelSets(observability.Values("result",
		resultQueued, resultInvalidBody, resultDeclined, resultTooLarge, resultForbidden,
		resultMissingID, resultQueueFull, resultQueueUnavailable,
		resultPublishFailed, resultRecordsCanceled))...)
	observability.ZeroCounter(ingestRefusals, carries, observability.LabelSets(observability.Values("reason", refusalReasons...))...)
	observability.ZeroCounter(dedupeMissingIDCounter, carries)
}

var dedupeMissingIDCounter, _ = otel.Meter("wavehouse-ingest").Int64Counter(
	"wavehouse_ingest_dedupe_missing_id_total",
	metric.WithDescription("Ingested records missing the configured dedupe id_field (idempotency skipped)"),
)

// batchResult is the response body for any multi-record ingest: a JSON array,
// an NDJSON batch, a CSV or a TSV body. The status is 200 whenever the body
// parsed and the records were processed; per-record rejections (a failed check
// clause, a missing dedupe id, a record the engine could not judge) are
// reported in Results without failing the whole request (issue #195). A body
// ClickHouse's parser refuses — an unparseable value, an unknown column —
// is refused whole, as ClickHouse's INSERT refuses it; that and every other
// whole-request condition is in requestAbort's list, which lives there and only
// there, because stating it in three places is how two of them went stale.
type batchResult struct {
	Total     int            `json:"total"`     // records read from the body
	Succeeded int            `json:"succeeded"` // records validated + published
	Failed    int            `json:"failed"`    // records rejected (see Results)
	Results   []recordResult `json:"results"`   // per-record outcomes (may be truncated; counts stay authoritative)
}

// recordResult is the outcome of a single record in a batch. It mirrors the
// single-object response shape (ok / error) plus a 1-based index pinning it
// to its position in the submitted batch. Exactly one of Ok / Error is
// meaningful per entry. Ok is accepted: a record of a tenant with dedupe on
// is checked against the dedupe store after the request has answered, and
// one that turns out a duplicate is dropped then, unreported.
type recordResult struct {
	Index int    `json:"index"`
	Ok    bool   `json:"ok,omitempty"`
	Error string `json:"error,omitempty"`
}

// recordReject is a per-record rejection: a policy check clause refused this
// record, or it lacks its dedupe id, or the engine could not judge it, but the
// rest of the batch can still proceed. The single-object path maps Status to
// the HTTP code; the batch path records Message against the index and keeps
// going.
type recordReject struct {
	Status  int
	Message string
	Result  string // its result on wavehouse_ingest_records_total
}

// requestAbort is a whole-request failure: this record and every one that
// follows is refused. Both paths stop and return the status; the batch path
// abandons the remaining records rather than silently losing the tail. What
// earlier windows published stays published, so a whole-batch retry sends
// those records again: with dedupe on the dedupe worker drops the repeats.
//
// Most causes are TRANSIENT system conditions, where abandoning the tail is what
// makes the batch safe to retry: publish backpressure (503), an unreachable
// broker (503, mq.ErrUnavailable), a publish/marshal failure (500), a type
// layer that cannot judge the tenant's table (503).
//
// Four are not, and retrying any of them unchanged cannot help:
//   - An insert grant that resolved for the other operation is a 403 and a
//     caller/config bug. It aborts rather than rejecting per record because the
//     grant is resolved ONCE per request, so it is true for every record or
//     none; as a per-record reject a 10k batch would report 10k independent
//     permission failures for a single mis-wired grant.
//   - A body ClickHouse's parser refuses is a 400 with the clickhouse.rejected
//     class and ClickHouse's own code, as its INSERT refuses one: a value a
//     column cannot read, a field the table or the role lacks (117), framing
//     the format does not allow, a header-format header naming a column the
//     table or the role lacks or one twice. The message names the record the
//     reader failed on. Nothing is published, records before it included.
//   - A role whose insert shape cannot be enforced on the table, or a parse
//     call chtypes refuses, is a 500 marked not retryable (see
//     roleRefusedAbort).
//   - A type layer outage only an operator can end is a 503 marked not
//     retryable (see unavailableAbort).
//
// A body the type layer declined as a whole — a shape chtypes does not
// support — is a 422: no verdict on the data, and retrying it unchanged gets
// the same answer. So is a body whose validation ran past its tenant's time
// limit: the limit is elapsed time, so a retry passes only on a machine much
// less busy.
type requestAbort struct {
	Status        int
	Message       string
	Code          string // the error class, when one applies (codeCHRejected)
	ExceptionCode int    // ClickHouse's code, when its parser refused the body as a whole
	RetryAfter    string // non-empty → emit a Retry-After header
	// Retryable, when set, overrides what a client reads off the status: the
	// SDK retries every 5xx unless the body says otherwise.
	Retryable *bool
	Result    string // the result on wavehouse_ingest_records_total of each record it refuses
	Refusal   string // the reason on wavehouse_ingest_refusals_total, when no record is counted
	// Final marks a Result already decided with the client's state when the
	// call failed, which countRecords keeps rather than reading the context
	// again (#947).
	Final bool
}

// ingestRun is one request after its body has been ruled on: chtypes' verdict
// per record, its check answer included, and the wire columns the accepted rows
// were exported with. Both response shapes read their records out of it, so
// the single-object and batch paths cannot disagree about what a record's
// outcome is — only about how it is rendered.
type ingestRun struct {
	store        *settings.Store
	table, scope string
	now          time.Time
	batch        typelayer.Batch
	// wire is the column list the rows were exported with (Batch.Columns):
	// the envelope's Columns, and where the dedupe id sits in a row.
	wire []string
	// writable is the columns the role may write (RoleShape.Columns), nil
	// when it may write every one.
	writable []string
	// records is how many records the request contains: len(batch.Rows) once
	// chtypes has answered.
	records int
	// checkColumns names the check clauses a record's check answer came from,
	// for the rejection message. The filter is AND-joined over all of them, so
	// a false verdict does not say which one failed — with one clause it does.
	checkColumns []string
	// checkGuard is the rejection every otherwise-acceptable record gets when
	// the role's check clauses name columns no record can carry.
	checkGuard *recordReject
	// dedupe is the table's dedupe settings, off where no stage is wired.
	// idNeeded is whether its id column has nothing to store for "no id": it
	// holds no NULL and has no DEFAULT, only its type's zero.
	// idUntold is whether no record can be told to have sent its id.
	dedupe   settings.Dedupe
	idNeeded bool
	idUntold bool
}

func (h *IngestHandler) Handle(w http.ResponseWriter, r *http.Request) {
	store, ok := requestStore(w, r)
	if !ok {
		return
	}
	now := time.Now().UTC()
	table := r.URL.Query().Get("table")

	// Force the use of the GLOBAL provider. The scope is wavehouse-api, as
	// the package's meter and the other components' wavehouse-<component>
	// tracers are named (#899).
	tracer := otel.GetTracerProvider().Tracer("wavehouse-api")

	ctx, span := tracer.Start(r.Context(), "IngestHandler.Handle",
		trace.WithAttributes(attribute.String("table", table)),
	)
	defer span.End()

	r = r.WithContext(ctx)

	if table == "" {
		slog.WarnContext(ctx, "missing table parameter in request")
		writeJSONError(w, http.StatusBadRequest, "missing table")
		return
	}

	// TODO: prevent table-enumeration...
	// Only whether the table exists and is one: what the request decides from its columns,
	// it decides from the schema its body is parsed with (compiledSchema).
	addressed, err := lookupSchema(w, h.Registry, store, table, "unknown table: "+table)
	if err != nil {
		switch {
		case errors.Is(err, discovery.ErrUnknownTable):
			slog.WarnContext(ctx, "unknown table requested", "table", table)
		case errors.Is(err, discovery.ErrNotLoaded):
			failSpan(ctx, schemaNotLoadedMessage)
		}
		return
	}

	// FAST AUTH: Table-level policy check (before spending CPU parsing the body).
	// The insert grant depends only on role+table+action, not on record
	// contents, so it is evaluated once for the whole request — including every
	// record of a batch.
	var perms *policy.ResolvedPermissions
	var role string
	mayInsert := func(string) bool { return true }

	if h.PolicySource != nil {
		p := h.PolicySource(store)
		role = policy.ResolveRole(p, auth.RoleFromContext(ctx))
		claims, _ := auth.ClaimsFromContext(ctx)
		mayInsert = func(table string) bool { return policy.Evaluate(p, role, table, "insert", claims).Allowed }
		perms = policy.Evaluate(p, role, table, "insert", claims)
		if !perms.Allowed {
			countRefusal(ctx, table, refusalForbidden)
			writeAuthzDenied(w, r, role, nil,
				slog.String("gate", "policy"),
				slog.String("table", table),
				slog.String("action", "insert"),
			)
			return
		}
	}

	readOnly, engine := "", addressed.RefusesInserts()
	switch {
	case addressed.IsView():
		readOnly = " is a view, which takes no records: write to the table it reads from"
		if from := addressed.ReadsFrom; from != "" && mayInsert(from) {
			readOnly += ", " + strconv.Quote(from)
		}
	case engine != "":
		readOnly = " is a table of the engine " + engine + ", into which ClickHouse takes no INSERT"
		if engine == "Merge" {
			readOnly += ": write to the table that holds the rows"
		}
	}
	if readOnly != "" {
		countRefusal(ctx, table, refusalReadOnly)
		slog.WarnContext(ctx, "ingest into a view or a table that takes no INSERT refused", "table", table)
		writeJSONError(w, http.StatusBadRequest, strconv.Quote(table)+readOnly)
		return
	}

	// TODO: set a scope (e.g., "org_id:123") – but scope requires us to know if a table is globally shared or scoped fully by roles/org/tenant. Currently we have no real way to set this, so scopes will be empty.
	scope := ""

	// Resolve the DECLARED format before touching the body: an undeclared or
	// unreadable Content-Type is a 415, and there is no reason to read (let
	// alone buffer) bytes for a request already known to be unreadable.
	//
	// Resolving every header line and requiring agreement is what stops a request
	// declaring both application/json and application/x-ndjson from silently
	// taking the JSON path — an NDJSON body read as one object ingests record one
	// and drops the rest behind a 200. See resolveContentType for when a
	// comma-bearing value is refused rather than split.
	values := r.Header.Values("Content-Type")
	format, pin, err := resolveContentType(values)
	if err != nil {
		conflicting := errors.Is(err, errConflictingContentType)
		// ONE bounded set, read by both the log and the response — pin comes from
		// resolveContentType, so neither the declaration named nor the set it sits
		// in can differ between them. Two call sites passing matching arguments is
		// what let them diverge before.
		decls := echoSafe(values, pin)
		if conflicting {
			// Logged with the same bounded set the response shows, not just the
			// first line: this is the one refusal whose cause is usually NOT the
			// caller's own doing, and a proxy that starts duplicating the header
			// would otherwise produce a wall of client-side 415s whose
			// server-side record named only one of the declarations involved.
			slog.WarnContext(ctx, "conflicting ingest content-type declarations",
				"content_types", decls, "table", table)
		} else {
			// Logs the same bounded set the response shows, like the conflicting
			// branch: logging only Header.Get would make the server-side record
			// disagree with what the caller was told — for
			// ["", "text/csv"] the client sees `Content-Type "", "text/csv"`
			// while Header.Get would have logged only content_type="".
			slog.WarnContext(ctx, "ingest content-type not declared or not supported",
				"content_types", decls, "table", table)
		}
		countRefusal(ctx, table, refusalContentType)
		writeJSONError(w, http.StatusUnsupportedMediaType, contentTypeMessage(decls, conflicting))
		return
	}

	// A tenant or table the type layer cannot judge is refused before the body
	// is read, like a schema not discovered yet: nothing in the body can change
	// the answer, so there is no reason to buffer up to 16 MiB of it. The handle
	// is not held across the read — a slow upload must not hold off a rebind.
	if _, abort := h.compiledSchema(ctx, store.Tenant(), table); abort != nil {
		refuse(ctx, w, table, abort)
		return
	}

	// Bound the inbound body (parity with /v1/ops/query). See query.go for
	// maxRequestBodyBytes.
	reqCap := int64(maxRequestBodyBytes)
	if h.maxRequestBytes > 0 {
		reqCap = h.maxRequestBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, reqCap)

	// Read the whole (already-capped) body up front and hand those bytes to
	// ClickHouse's own parser. The buffer comes from a pool and goes back on the
	// way out; what is published is the type layer's own export of the records,
	// a separate buffer, so nothing downstream points into this one.
	body := getBodyBuffer()
	defer putBodyBuffer(body)
	if _, err := body.ReadFrom(r.Body); err != nil {
		if writeMaxBytesError(w, err, reqCap) {
			countRefusal(ctx, table, refusalTooLarge)
			return
		}
		countRefusal(ctx, table, refusalUnreadable)
		slog.WarnContext(ctx, "ingest body read failed", "error", err, "table", table)
		writeJSONError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// Framing: the declared format says how the body frames its records, and the
	// first non-whitespace byte answers the one question left inside the JSON
	// family — array or single object. That byte is the ONLY thing the body gets
	// to decide, and it decides the response shape, never the format.
	first, ok := firstNonSpace(body.Bytes())
	if !ok {
		writeEmptyBody(ctx, w, table, format)
		return
	}
	// A JSON array goes to ClickHouse's reader as sent: it reads the array
	// itself and refuses a malformed one (an empty element, an unterminated
	// array, anything after the closing ']'). Concatenated objects after a
	// single object are neither answered nor published, as they always have
	// been (declare NDJSON to batch them, #561), but chtypes still parses
	// them, so a malformed one refuses the request. The record count is
	// chtypes' own.
	batchShape := format.alwaysBatch() || first == '['

	// Read after the body, whose upload may have outlasted a schema change. One
	// still to come refuses the request (typelayer.IngestOptions.Schema).
	schema, abort := h.compiledSchema(ctx, store.Tenant(), table)
	if abort != nil {
		refuse(ctx, w, table, abort)
		return
	}
	guard := h.policyCheckGuard(ctx, table, role, schema, perms)
	shape, preds, checkColumns, abort := h.insertShape(ctx, table, role, schema, perms, guard)
	if abort != nil {
		refuse(ctx, w, table, abort)
		return
	}

	run := &ingestRun{
		store: store, table: table, scope: scope, now: now, writable: shape.Columns,
		checkColumns: checkColumns, checkGuard: guard,
	}
	if abort := h.judge(ctx, run, schema, shape, format, body.Bytes(), preds); abort != nil {
		refuse(ctx, w, table, abort)
		return
	}

	if batchShape {
		h.writeBatch(ctx, w, run)
		return
	}
	if run.records == 0 {
		// `;`, which ClickHouse's reader takes as the end of the data: an
		// INSERT of no rows, which is no record to answer for either.
		writeEmptyBody(ctx, w, table, format)
		return
	}
	h.writeSingle(ctx, w, run)
}

// writeEmptyBody answers a request whose body holds no record.
func writeEmptyBody(ctx context.Context, w http.ResponseWriter, table string, format IngestFormat) {
	slog.WarnContext(ctx, "empty ingest body", "table", table, "format", format.String())
	countRefusal(ctx, table, refusalEmpty)
	writeJSONError(w, http.StatusBadRequest, emptyBodyMessage(format))
}

// refuse answers a request refused before any of its records was published,
// counting it on wavehouse_ingest_refusals_total unless its records were
// counted (abort.Refusal).
func refuse(ctx context.Context, w http.ResponseWriter, table string, abort *requestAbort) {
	if abort.Refusal != "" {
		countRefusal(ctx, table, abort.Refusal)
	}
	writeAbort(ctx, w, abort)
}

// compiledSchema is the schema the type layer judges table for tenant id with
// now, or the 503 every record of the request would get when it cannot.
func (h *IngestHandler) compiledSchema(ctx context.Context, id tenant.ID, table string) (*discovery.TableSchema, *requestAbort) {
	if h.Types == nil {
		// Nothing else on this path inspects a value, so an unwired type layer
		// cannot mean "accept anything" — the same fail-closed direction the
		// stream's row evaluator takes.
		h.logUnavailable(ctx, id, table, "no type layer is wired")
		return nil, unavailableAbort(true)
	}
	schema, err := h.Types.Schema(id, table)
	if err != nil {
		return nil, h.typesFailed(ctx, id, table, err)
	}
	return schema, nil
}

// judge asks ClickHouse's own parser for a verdict per record, with the
// role's insert check clauses, if any, compiled to ONE filter and answered by
// the same parse. The type layer reads the body a window at a time
// (typelayer.Engine.IngestRole), every window under the request's one clock,
// and answers as one call over the body would: a refusal in any window
// refuses the body, numbered from its first record. A body that cannot start
// within a short wait, for want of a parse slot or of a long body's place, is
// a 503, as other backpressure is.
//
// The role's view of the table answers column policy and the injected check
// values inside the parser, so no Go code walks the record's keys. It is held
// for one window at a time: the verdicts and exported rows are the run's own
// once the call returns, so publish latency never holds off a rebind.
//
// A check value that cannot be its column's default (`count UInt64` = "abc",
// which the column cannot read) is refused before any record is read. That
// must not refuse every insert for a policy that is simply unsatisfiable, so
// the body is parsed again without the defaults, and the check filter judges
// each record as sent, which fails closed (an absent column takes the table
// default and the filter refuses it); one rate-limited line says so. Any other
// refusal of the role's shape is a standing condition of its policy and the
// table's schema, not an outage (roleRefusedAbort).
//
// A Go-level failure is not the caller's record to fix (engineAbort). A body
// ClickHouse refused is, and is a 400 with its code and the record it failed
// on; a body chtypes declined is a 422.
func (h *IngestHandler) judge(ctx context.Context, run *ingestRun, schema *discovery.TableSchema, shape typelayer.RoleShape, format IngestFormat, body []byte, preds []policy.Predicate) *requestAbort {
	id := run.store.Tenant()
	if h.Types == nil {
		h.logUnavailable(ctx, id, run.table, "no type layer is wired")
		return unavailableAbort(true)
	}
	opts := format.options()
	opts.Now, opts.Schema = run.now, schema
	if h.ParseTimeout != nil {
		opts.TimeLimit = h.ParseTimeout(run.store)
	}
	if h.Dedupe != nil && h.DedupeSettings != nil {
		run.dedupe = h.DedupeSettings(run.store, run.table)
	}
	opts.Unsent = run.unsentID(schema, shape)
	batch, err := h.ingestAs(ctx, id, run.table, shape, format, opts, body, preds)
	if _, refused := errors.AsType[*typelayer.RoleRefused](err); refused && len(shape.Defaults) > 0 {
		cause := err
		batch, err = h.ingestAs(ctx, id, run.table, typelayer.RoleShape{Columns: shape.Columns}, format, opts, body, preds)
		// A bare shape refused too was never the defaults' fault; that refusal stands.
		if _, still := errors.AsType[*typelayer.RoleRefused](err); !still && h.notices.Due("inject:"+id.String()+"/"+run.table) {
			slog.WarnContext(ctx, "the role's insert check values cannot be used as column defaults; "+
				"serving it without them, so records omitting those columns fail the check",
				"tenant", id, "table", run.table, "columns", slices.Sorted(maps.Keys(shape.Defaults)), "cause", cause.Error())
		}
	}
	if err != nil {
		return h.engineAbort(ctx, id, run.table, opts.TimeLimit, err)
	}
	if r := batch.Refused; r != nil {
		// Without the message: it quotes the record, and that is for its sender alone.
		slog.WarnContext(ctx, "ingest body refused by the parser",
			"exception_code", r.Code, "record", r.Record, "tenant", id, "table", run.table)
		msg := r.Message
		if r.Record > 0 {
			msg = fmt.Sprintf("record %d: %s", r.Record, r.Message)
		}
		// The records up to the one refused were read, and none is published.
		countRecords(ctx, run.table, rejected(max(r.Record, 1), resultInvalidBody), nil)
		return &requestAbort{Status: http.StatusBadRequest, Message: msg, Code: codeCHRejected, ExceptionCode: r.Code}
	}
	if batch.Declined != "" {
		// Not a verdict on the data, so not a 400; nothing is published. The
		// client's body is why, so a WARN.
		if h.notices.Due("declined body:" + id.String() + "/" + run.table) {
			slog.WarnContext(ctx, "validation engine declined the body", "tenant", id, "table", run.table, "reason", batch.Declined)
		}
		return &requestAbort{
			Status: http.StatusUnprocessableEntity, Message: "validation engine declined: " + batch.Declined,
			Refusal: refusalDeclined,
		}
	}
	run.batch = batch
	run.wire = batch.Columns
	// The record count is chtypes' own: a blank NDJSON line is nothing.
	run.records = len(batch.Rows)
	return nil
}

// engineAbort is the answer for a body the type layer returned err for: no
// verdict on the data, whatever the cause. Each line is rate-limited, since a
// client can send the same body again at once. ERROR is for the engine's or the
// policy's own fault; what a client or load brings about is a WARN.
func (h *IngestHandler) engineAbort(ctx context.Context, id tenant.ID, table string, limit time.Duration, err error) *requestAbort {
	key := id.String() + "/" + table
	if refused, ok := errors.AsType[*typelayer.RoleRefused](err); ok {
		if h.notices.Due("refused:" + key) {
			slog.ErrorContext(ctx, "ingest refused: the role's insert permissions cannot be enforced on this table",
				"tenant", id, "table", table, "cause", refused.Cause)
		}
		return roleRefusedAbort()
	}
	switch {
	case typelayer.IsUnavailable(err):
		return h.typesFailed(ctx, id, table, err)
	case errors.Is(err, typelayer.ErrRecompiled):
		// A schema change, not an outage: the retry reads the new schema.
		if h.notices.Due("recompiled:" + key) {
			slog.WarnContext(ctx, "ingest refused: the table was recompiled while the body was being read", "tenant", id, "table", table)
		}
		return unavailableAbort(false)
	case errors.Is(err, typelayer.ErrBusy):
		if h.notices.Due("busy:" + id.String()) {
			slog.WarnContext(ctx, "ingest refused: validation is busy", "tenant", id, "table", table, "error", err)
		}
		return busyAbort(err)
	case errors.Is(err, typelayer.ErrTimeLimit):
		if h.notices.Due("time limit:" + key) {
			slog.WarnContext(ctx, "ingest refused: validating the body took longer than its time limit",
				"tenant", id, "table", table, "limit", limit.String())
		}
		return timeLimitAbort(limit)
	case clientGone(ctx):
		return clientClosedAbort()
	case ctx.Err() != nil:
		// The request's deadline passed, waiting for a parse slot or between
		// windows. The deadline is the server's, so the request counts as its
		// failure, but not as the engine's: no ERROR.
		slog.DebugContext(ctx, "record validation stopped: request context ended", "error", err, "table", table)
		return validationFailedAbort()
	}
	if h.notices.Due("failed:" + key) {
		slog.ErrorContext(ctx, "record validation failed", "tenant", id, "table", table, "error", err)
	}
	abort := validationFailedAbort()
	if errors.Is(err, typelayer.ErrCallRefused) {
		// Refused for the policy, the schema or the build, none of which a
		// retry changes.
		abort.Retryable = new(false)
	}
	return abort
}

func validationFailedAbort() *requestAbort {
	return &requestAbort{Status: http.StatusInternalServerError, Message: "validation failed", Refusal: refusalFailed}
}

// ingestAs parses body as the role, holding its view of the table one window
// at a time.
func (h *IngestHandler) ingestAs(ctx context.Context, id tenant.ID, table string, shape typelayer.RoleShape, format IngestFormat, opts typelayer.IngestOptions, body []byte, preds []policy.Predicate) (typelayer.Batch, error) {
	return h.Types.IngestRole(ctx, id, table, shape, format.wire(), opts, body, preds...)
}

// timeLimitAbort is the answer for a body still being read past limit: a 422
// carrying no Retry-After, since the limit is elapsed time: the same body may
// pass on a less busy machine, but nothing says when.
func timeLimitAbort(limit time.Duration) *requestAbort {
	return &requestAbort{
		Status:  http.StatusUnprocessableEntity,
		Message: "ingest validation took longer than the time limit (" + strconv.FormatFloat(limit.Seconds(), 'f', -1, 64) + "s), set by ingest.parse_timeout",
		Refusal: refusalTimeLimit,
	}
}

// retryAfterBusy is the Retry-After for a body that waited for a parse slot
// and found none: a slot is held for one window, tens of milliseconds, so one
// frees up soon. retryAfterLongBusy is the one for a body of more than one
// window that found as many others being read as may be: each keeps its place
// to its end, measured at about 2.5 s for a 16 MiB body with eight at once.
const (
	retryAfterBusy     = "1"
	retryAfterLongBusy = "5"
)

// busyAbort is the 503 for a body err (typelayer.ErrBusy) refused. None of it
// is published.
func busyAbort(err error) *requestAbort {
	abort := &requestAbort{
		Status: http.StatusServiceUnavailable, Message: "ingest validation is busy",
		RetryAfter: retryAfterBusy, Refusal: refusalBusy,
	}
	if errors.Is(err, typelayer.ErrLongBusy) {
		abort.RetryAfter = retryAfterLongBusy
	}
	return abort
}

// writeSingle answers a lone flat JSON object and preserves the GA response
// contract: 200 {"ok":true}, or the matching non-200 on refusal / permission /
// whole-request failure.
func (h *IngestHandler) writeSingle(ctx context.Context, w http.ResponseWriter, run *ingestRun) {
	rec, abort := h.prepareVerdict(ctx, run, 0)
	if abort == nil && rec.reject == nil {
		window := []pendingRecord{rec}
		abort = h.ingestWindow(ctx, run.store, run.table, run.scope, window)
		rec = window[0]
	}
	countRecords(ctx, run.table, []pendingRecord{rec}, abort)
	if abort != nil {
		writeAbort(ctx, w, abort)
		return
	}
	if rec.reject != nil {
		writeJSONError(w, rec.reject.Status, rec.reject.Message)
		return
	}
	slog.DebugContext(ctx, "event successfully ingested", "table", run.table)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

// writeBatch answers a multi-record body (JSON array, NDJSON, CSV or TSV),
// running each verdict through the same prepare → publish pipeline as a single
// insert, a window at a time. A record a check clause denied is recorded
// against its index and the batch continues; a whole-request condition aborts
// it (see requestAbort). Returns 200 with a per-record summary.
func (h *IngestHandler) writeBatch(ctx context.Context, w http.ResponseWriter, run *ingestRun) {
	result := batchResult{Total: run.records, Results: []recordResult{}}
	size := h.window
	if size <= 0 {
		size = ingestWindow
	}
	window := make([]pendingRecord, 0, min(size, 16))
	// flush publishes the window's records and reports them in order; false
	// when it aborted the request.
	flush := func() bool {
		abort := h.ingestWindow(ctx, run.store, run.table, run.scope, window)
		countRecords(ctx, run.table, window, abort)
		if abort != nil {
			writeAbort(ctx, w, abort)
			return false
		}
		for i := range window {
			result.add(&window[i])
		}
		window = window[:0]
		return true
	}

	for i := range run.records {
		rec, abort := h.prepareVerdict(ctx, run, i)
		if abort != nil {
			// Whole-request failure: surface the status rather than recording a
			// request-scoped condition as per-record loss (see requestAbort).
			// Nothing in the open window has been published.
			countRecords(ctx, run.table, append(window, rec), abort)
			writeAbort(ctx, w, abort)
			return
		}
		rec.index = i + 1
		window = append(window, rec)
		if len(window) == size && !flush() {
			return
		}
	}
	if len(window) > 0 && !flush() {
		return
	}

	slog.DebugContext(ctx, "batch ingested", "table", run.table,
		"total", result.Total, "succeeded", result.Succeeded,
		"failed", result.Failed)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(result)
}

// add counts rec's outcome and records it up to maxReportedResults; the counts
// stay authoritative when Results is truncated. Total is the run's record
// count.
func (r *batchResult) add(rec *pendingRecord) {
	entry := recordResult{Index: rec.index}
	switch {
	case rec.reject != nil:
		r.Failed++
		entry.Error = rec.reject.Message
	default:
		r.Succeeded++
		entry.Ok = true
	}
	if len(r.Results) < maxReportedResults {
		r.Results = append(r.Results, entry)
	}
}

// insertShape turns the role's resolved insert grant into the shape of the
// INSERT ClickHouse itself will enforce, plus the predicates the check clauses
// become.
//
// Columns is the allow/deny decision, answered by chtypes: a column the role
// may not write is one its INSERT does not list, so a record naming it is
// refused per row with ClickHouse's own code 117 rather than by a Go walk over
// the record's keys. nil means the role may write every column, which needs
// no per-call options at all.
//
// Defaults is the `_eq` auto-inject: the required value becomes the column's
// default for the call, so a record that omits it is filled and a record that
// supplies one still wins, and is then tested by the filter. An `_in` check
// has no single value to inject, so the column keeps the TABLE's own default
// and the filter tests that.
//
// An `_eq` column joins Columns even when the role may not otherwise write
// it: the check is what makes a value there legitimate — an absent one takes
// the claim, a supplied one passes only if it equals the claim — and a default
// fills only a column the INSERT lists, so without it the column would hold
// its own default instead of the value the policy requires.
func (h *IngestHandler) insertShape(
	ctx context.Context,
	table, role string,
	schema *discovery.TableSchema,
	perms *policy.ResolvedPermissions,
	guard *recordReject,
) (typelayer.RoleShape, []policy.Predicate, []string, *requestAbort) {
	if perms == nil {
		return typelayer.RoleShape{}, nil, nil, nil
	}

	// Through the accessor, not a bare read: a bare read presents an empty map
	// on an unresolved side and every check then passes vacuously. ok=false
	// ABORTS the request; it must never be read as "no checks to run".
	//
	// Reachable for every table: nothing rejects an empty record before this
	// point, because ClickHouse reads `{}` as every column taking its default.
	checks, resolved := perms.CheckClauses()
	if !resolved {
		// ABORT, not a per-record reject: perms is resolved once per request, so
		// this is true for every record or none. As a reject, a 10k-record batch
		// would emit 10k ERROR lines and report 10k independent permission
		// failures for one mis-wired grant.
		slog.ErrorContext(ctx, "insert checks consulted on a grant resolved for another operation",
			"table", table, "role", role)
		return typelayer.RoleShape{}, nil, nil, &requestAbort{
			Status:  http.StatusForbidden,
			Message: "insert permissions were not resolved for this request",
			Refusal: refusalForbidden,
		}
	}

	shape := typelayer.RoleShape{Columns: allowedInsertColumns(schema, perms)}
	if guard != nil {
		// The guard's own columns cannot be injected into or filtered on — that
		// is what it refuses — so the shape stays bare and every record that
		// parses gets the guard's rejection instead.
		return shape, nil, nil, nil
	}

	cols := slices.Sorted(maps.Keys(checks))
	preds := make([]policy.Predicate, 0, len(cols))
	for _, col := range cols {
		switch v := checks[col].(type) {
		case []any:
			// An _in set. A nil/empty set is an unresolvable claim and matches
			// nothing — Ingest fails every record's check without compiling
			// anything (#224).
			vals := make([]string, 0, len(v))
			for _, e := range v {
				s, ok := scalarString(e)
				if !ok {
					vals = nil
					break
				}
				vals = append(vals, s)
			}
			preds = append(preds, policy.Predicate{Column: col, Op: "in", Values: vals})
		default:
			s, ok := scalarString(checks[col])
			if !ok {
				// A required value with no string form cannot be expressed as a
				// filter constant, and admitting the record would drop the check
				// entirely. An empty Values list matches nothing.
				preds = append(preds, policy.Predicate{Column: col, Op: "="})
				continue
			}
			if shape.Defaults == nil {
				shape.Defaults = make(map[string]string, len(cols))
			}
			shape.Defaults[col] = s
			if shape.Columns != nil && !slices.Contains(shape.Columns, col) {
				shape.Columns = append(shape.Columns, col)
			}
			preds = append(preds, policy.Predicate{Column: col, Op: "=", Values: []string{s}})
		}
	}
	return shape, preds, cols, nil
}

// allowedInsertColumns is the role's writable column set, or nil when its
// grant lets it write every column (RestrictsInsertColumns). nil is the
// identity shape, which is the table itself.
//
// nil is decided from the grant, not by the list covering schema, so that a
// restricted role's list never means "every column".
//
// Every column is asked through IsColumnAllowed so the allow/deny precedence
// stays in the one place that owns it, the computed kinds included. typelayer
// reads the list for which columns a record may supply; every other column
// holds what the server stores when an INSERT omits it.
func allowedInsertColumns(schema *discovery.TableSchema, perms *policy.ResolvedPermissions) []string {
	if !perms.RestrictsInsertColumns() {
		return nil
	}
	allowed := make([]string, 0, len(schema.Columns))
	for _, c := range schema.Columns {
		if perms.IsColumnAllowed(c.Name, true) {
			allowed = append(allowed, c.Name)
		}
	}
	return allowed
}

// scalarString renders a check clause's required value as the string the filter
// binds. Every filter parameter binds as {pN:String} whatever the column's
// declared type, so this is the only conversion the check path needs.
func scalarString(v any) (string, bool) {
	s, ok := v.(string)
	return s, ok
}

// roleRefusedAbort is the answer for a role whose insert shape cannot be
// enforced on the table. It is a 500 marked not retryable rather than the 503
// an outage gets, and carries no Retry-After: the refusal follows from the
// role's policy and the table's schema, so the same request fails the same way
// until an operator changes one of them, and a retry hint would only invite a
// client to hammer it. The body stays generic like the 503's — the cause names
// columns and ClickHouse internals, and is the operator's to read in the log.
func roleRefusedAbort() *requestAbort {
	return &requestAbort{
		Status:    http.StatusInternalServerError,
		Message:   "this role's insert permissions cannot be enforced on this table",
		Retryable: new(false),
		Refusal:   refusalRoleRefused,
	}
}

// typesFailed maps a type layer failure to the request's 503, logging its
// cause at most once a minute per tenant and table.
func (h *IngestHandler) typesFailed(ctx context.Context, id tenant.ID, table string, err error) *requestAbort {
	cause, standing := err.Error(), false
	if un, ok := errors.AsType[*typelayer.Unavailable](err); ok {
		cause, standing = un.Cause, un.Standing
	}
	h.logUnavailable(ctx, id, table, cause)
	return unavailableAbort(standing)
}

// unavailableAbort is the 503 for a type layer that cannot judge the tenant's
// table: a tenant not bound yet, a missing artifact for its ClickHouse line, a
// server zone chtypes cannot load, or a table that did not compile (or, a
// wiring fault, no type layer at all). The body stays generic — the cause can
// name server paths and zones, and is the operator's to read in the log.
//
// An outage that clears by itself carries the schema hint's Retry-After, since
// the tenant's next schema refresh is what binds it again. A standing one
// (typelayer.Unavailable.Standing) carries none and is marked not retryable,
// or every client would resend each request for as long as the operator takes.
func unavailableAbort(standing bool) *requestAbort {
	abort := &requestAbort{
		Status:  http.StatusServiceUnavailable,
		Message: "ingest validation is unavailable",
		Refusal: refusalUnavailable,
	}
	if standing {
		abort.Retryable = new(false)
	} else {
		abort.RetryAfter = retryAfterSchema
	}
	return abort
}

// logUnavailable emits at most one line per tenant and table per minute. A
// missing artifact, a zone chtypes cannot load or a table that does not compile
// persists until an operator acts, so the per-request line says nothing the
// first one didn't.
func (h *IngestHandler) logUnavailable(ctx context.Context, id tenant.ID, table, cause string) {
	if h.notices.Due("unavailable:" + id.String() + "/" + table) {
		slog.ErrorContext(ctx, "ingest type layer unavailable", "tenant", id, "table", table, "cause", cause)
	}
}

// writeAbort emits a whole-request failure response: the status, message and
// any error class and ClickHouse code, plus a Retry-After header when one is
// set (503 backpressure). Shared by the single-object and batch paths. A 5xx
// is the engine's failure, so it marks the handler's span, the one whose
// context rides into the queue headers, as failed; a 4xx is the client's, and
// the span stays unset, as the server span's does (#899).
func writeAbort(ctx context.Context, w http.ResponseWriter, abort *requestAbort) {
	if abort.Status >= http.StatusInternalServerError {
		failSpan(ctx, abort.Message)
	}
	if abort.RetryAfter != "" {
		w.Header().Set("Retry-After", abort.RetryAfter)
	}
	writeJSONErrorBody(w, abort.Status, errorBody{
		Error: abort.Message, Code: abort.Code, ExceptionCode: abort.ExceptionCode, Retryable: abort.Retryable,
	})
}

// failSpan marks the span in ctx as failed, described by msg.
func failSpan(ctx context.Context, msg string) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, msg)
}

// writeMaxBytesError writes a 413 if err is the inbound body-cap overflow and
// reports whether it did. Mirrors the mapping in query.go.
func writeMaxBytesError(w http.ResponseWriter, err error, limit int64) bool {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		writeJSONError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeded %d bytes", limit))
		return true
	}
	return false
}

// policyCheckGuard evaluates, ONCE per request, whether the role's insert
// `check` clauses name only columns a published row can actually carry, and
// returns the rejection every record should get when they do not.
//
// A check the row cannot carry can never be enforced: the row holds one slot
// per WIRE column, by position, so an injected value for anything outside that
// set is dropped on the way out and the record inserts WITHOUT the value the
// policy requires — answering 200. Policy validation cannot catch this; it never
// sees the ClickHouse schema. Three ways in, all refused.
//
// It is not redundant now that chtypes answers column policy: a Defaults
// entry for a column the shape cannot carry is a typelayer refusal, so without
// this guard a mis-wired policy would not get a 403 saying what the operator
// has to fix.
//
// Evaluated here rather than per record because the condition is a property of
// (table, role, policy) and is identical for every record in the request. Doing
// it per record would emit one ERROR line per record for a single mis-wired
// policy, which on a 16 MiB body of small records is ~1.2M lines. The reject is
// still returned per record, so a batch reports each record's own cause: one
// that SUPPLIES the column is refused by ClickHouse first, with its own code.
func (h *IngestHandler) policyCheckGuard(
	ctx context.Context,
	table, role string,
	schema *discovery.TableSchema,
	perms *policy.ResolvedPermissions,
) *recordReject {
	checks, resolved := perms.CheckClauses()
	if !resolved {
		return nil // the !resolved abort in insertShape owns this case
	}

	// Sorted, and every offender — not the first one a map range happens to
	// yield. This message is the diagnostic an operator fixes their policy from:
	// reporting one of two broken columns, and a different one between
	// otherwise-identical requests, hides the second until the first is fixed.
	cols := make([]string, 0, len(checks))
	for col := range checks {
		cols = append(cols, col)
	}
	sort.Strings(cols)

	var reasons []string
	for _, col := range cols {
		schemaCol, known := schema.Lookup(col)
		switch {
		case !known:
			slog.ErrorContext(ctx, "policy check references a column the table does not have",
				"column", col, "table", table, "role", role)
			reasons = append(reasons, fmt.Sprintf("%q, which table %q does not have", col, table))
		case !schemaCol.IsInsertable():
			slog.ErrorContext(ctx, "policy check references a column no record may write",
				"column", col, "table", table, "role", role, "default_kind", schemaCol.DefaultKind)
			reasons = append(reasons, fmt.Sprintf("%q of table %q, which is %s and cannot be inserted",
				col, table, strings.ToLower(schemaCol.DefaultKind)))
		case schemaCol.DefaultKind == "EPHEMERAL":
			// A record may supply it — its value feeds the DEFAULT columns over
			// it — but ClickHouse never stores it, the published row carries no
			// slot for it, and no query can read it back, so the constraint is
			// unverifiable the moment the insert returns. Accepting a check that
			// provably does nothing is worse than refusing it. An operator
			// wanting this should check the DEFAULT column derived from the
			// ephemeral one, which is stored and therefore enforceable.
			slog.ErrorContext(ctx, "policy check references an ephemeral column, which is never stored",
				"column", col, "table", table, "role", role)
			reasons = append(reasons, fmt.Sprintf("%q of table %q, which is ephemeral and is never stored",
				col, table))
		}
	}
	if len(reasons) == 0 {
		return nil
	}
	return &recordReject{
		Status:  http.StatusForbidden,
		Message: "policy check references column " + strings.Join(reasons, "; and column "),
		Result:  resultForbidden,
	}
}

// pendingRecord is one record between prepareVerdict and its outcome.
type pendingRecord struct {
	index   int           // 1-based position in a batch
	reject  *recordReject // non-nil: the record is bad and is not published
	payload []byte        // the encoded envelope to publish
	// key is the record's dedupe identity, nil when it is published
	// straight to the ingest queue, un-deduped; retention is how long its id
	// stays a duplicate once the dedupe worker has committed it.
	key       *dedupe.Key
	retention time.Duration
	queued    bool // published
}

// prepareVerdict turns the i-th record's verdict into its pending outcome:
// the engine's decline, the check guard, the check answer, then the dedupe id
// and the encoded envelope of the row ClickHouse's own writer produced.
// Publishing happens per window, in ingestWindow. A record ClickHouse refuses
// never gets here: it refuses the request (judge).
//
// The dedupe id is read AFTER validation deliberately — only a record that is
// published may carry one to the dedupe stage, or a record a check refuses
// would burn its id and a corrected retry would be dropped as a duplicate.
//
// A record the rest of a batch may proceed past comes back with reject set;
// abort non-nil is a whole-request failure the caller stops and returns.
func (h *IngestHandler) prepareVerdict(ctx context.Context, run *ingestRun, i int) (rec pendingRecord, abort *requestAbort) {
	verdict := verdictAt(run.batch, i)
	if !verdict.Accepted {
		if id := run.store.Tenant(); h.notices.Due("declined record:" + id.String() + "/" + run.table) {
			slog.WarnContext(ctx, "validation engine declined a record", "tenant", id, "table", run.table, "reason", verdict.Message)
		}
		return pendingRecord{reject: declineReject(verdict)}, nil
	}
	if run.checkGuard != nil {
		return pendingRecord{reject: run.checkGuard}, nil
	}
	if verdict.CheckReason != "" {
		if id := run.store.Tenant(); h.notices.Due("check failed:" + id.String() + "/" + run.table + "/" + verdict.CheckReason) {
			slog.WarnContext(ctx, "check clause failed", "columns", run.checkColumns,
				"reason", verdict.CheckReason, "cause", verdict.Message, "tenant", id, "table", run.table)
		}
		return pendingRecord{reject: checkReject(verdict.CheckReason, run.checkColumns)}, nil
	}

	// Optional deduplication: the id rides the record onto the dedupe stage,
	// where the dedupe worker claims it.
	if dd := run.dedupe; dd.Enabled {
		idx := run.idIndex(dd.IDField)
		if id, ok := eventIDAt(verdict.Line, idx); ok && !verdict.Unsent && !run.idUntold {
			rec.key = &dedupe.Key{Table: run.table, ID: id}
			rec.retention = dd.Retention
		} else {
			dedupeMissingIDCounter.Add(ctx, 1, observability.MetricAttrs(ctx, attribute.String("table", run.table)))
			notSent := verdict.Unsent || idx < 0 || run.idUntold // and not an empty string
			if dd.RequireID || notSent && run.idNeeded {
				slog.WarnContext(ctx, "dedupe id_field missing or null; rejecting", "id_field", dd.IDField, "table", run.table)
				return pendingRecord{reject: &recordReject{
					Status:  http.StatusBadRequest,
					Message: fmt.Sprintf("missing dedupe id field %q", dd.IDField),
					Result:  resultMissingID,
				}}, nil
			}
			slog.WarnContext(ctx, "dedupe id_field missing or null; publishing without idempotency", "id_field", dd.IDField, "table", run.table)
		}
	}

	// The row travels POSITIONALLY as the bytes ClickHouse's own writer
	// produced, with the column names alongside rather than in the row. Each
	// message is one record and stands alone, so it carries its own columns,
	// which let the reader tell a schema change mid-stream from a reordering.
	// They are the export's columns, the table's whole wire list whatever the
	// role: a column the role may not write carries what the server would store
	// for it.
	evt := ingest.EventMessage{
		TableName:         run.table,
		Scope:             run.scope,
		ReceivedTimestamp: run.now.Format(receivedLayout),
		Format:            ingest.FormatJSONCompactEachRow,
		Columns:           run.wire,
		Row:               json.RawMessage(verdict.Line),
		Source:            verdict.Source,
	}
	var err error
	rec.payload, err = evt.Encode()
	if err != nil {
		slog.ErrorContext(ctx, "failed to marshal event message", "error", err)
		return pendingRecord{}, &requestAbort{Status: http.StatusInternalServerError, Message: "marshal failed", Result: resultPublishFailed}
	}
	return rec, nil
}

// receivedLayout is RFC 3339 with every digit of the nanoseconds, so that an event is as
// large on a retry.
const receivedLayout = "2006-01-02T15:04:05.000000000Z07:00"

// unsentID sets idNeeded and asks the type layer which records did not send
// their dedupe id, where the stored id cannot say: the column stores its
// DEFAULT, or its type's zero, for them. nil when the row says it (a NULL), and
// when the role cannot write the column or its check fills it. It sets idUntold
// for a column it cannot ask about (an aggregate state, which is no id): no
// record there counts as sending one, since a stored value taken for an id would
// drop other records as its duplicates.
func (r *ingestRun) unsentID(schema *discovery.TableSchema, shape typelayer.RoleShape) *typelayer.UnsentColumn {
	col, known := schema.Lookup(r.dedupe.IDField)
	if !r.dedupe.Enabled || !known {
		return nil
	}
	hasDefault := col.DefaultKind == "DEFAULT"
	r.idNeeded = col.DefaultKind == "" && !holdsNull(col.Type)
	_, filled := shape.Defaults[col.Name]
	if !hasDefault && !r.idNeeded || filled || r.writable != nil && !slices.Contains(r.writable, col.Name) {
		return nil
	}
	if r.idUntold = !typelayer.CanAskUnsent(col.Type); r.idUntold {
		return nil
	}
	// The usual id types store a zero that zeroID knows, so a record with any
	// other id is not read again. Another type, or a DEFAULT, stores any value.
	typ, _, _ := strings.Cut(chsql.BaseType(col.Type), "(")
	_, integer := chsql.IntegerType(typ)
	usual := !hasDefault && (integer || slices.Contains([]string{"String", "FixedString", "UUID"}, typ))
	return &typelayer.UnsentColumn{Name: col.Name, Type: col.Type, Read: func(columns []string, line []byte) (string, bool) {
		cell, _ := cellAt(line, slices.Index(columns, col.Name))
		return string(cell), !usual || zeroID(cell)
	}}
}

// idIndex is where idField sits in an exported row, or -1 when the role may
// not write it: the row then holds what the table stores for it, not the
// record's value, so it identifies no event. Keying on a constant would make
// every record after the first a duplicate, and on a per-record DEFAULT (a
// generated UUID) would silently turn dedupe off.
func (r *ingestRun) idIndex(idField string) int {
	if r.writable != nil && !slices.Contains(r.writable, idField) {
		return -1
	}
	return slices.Index(r.wire, idField)
}

// verdictAt reads the verdict for the i-th record of a batch. A verdict the
// type layer did not return is a decline, never an acceptance: a missing answer
// must not publish a row nobody ruled on.
func verdictAt(batch typelayer.Batch, i int) typelayer.RowVerdict {
	if i < len(batch.Rows) {
		return batch.Rows[i]
	}
	return typelayer.RowVerdict{Declined: true, Message: "no verdict was returned for this record"}
}

// declineReject maps a verdict that is not an acceptance — the type layer
// returns no other kind — to the record's rejection. A decline is the
// validation engine failing to answer at all, which must never be dressed as
// a 400: 422 says "we could not judge this", so a client cannot learn from it
// that its payload was wrong. It is final all the same, as the docs and the
// SDKs treat it: the same record gets the same answer until the table or the
// build changes.
func declineReject(v typelayer.RowVerdict) *recordReject {
	return &recordReject{
		Status:  http.StatusUnprocessableEntity,
		Message: "validation engine declined: " + v.Message,
		Result:  resultDeclined,
	}
}

// checkReject maps one check verdict that is not a definite true. "The data says
// no" is a 403; "we could not tell" is a 422, fail closed either way.
//
// The filter is AND-joined over every check clause, so a false verdict does not
// name which clause failed — with a single clause the column is unambiguous, and
// with several the message names the set that was tested rather than inventing
// an attribution.
func checkReject(reason string, cols []string) *recordReject {
	if reason == typelayer.ReasonFilter {
		return &recordReject{Status: http.StatusForbidden, Message: "check failed for " + columnList(cols), Result: resultForbidden}
	}
	return &recordReject{
		Status:  http.StatusUnprocessableEntity,
		Message: "validation engine declined: the insert check for " + columnList(cols) + " could not be evaluated",
		Result:  resultDeclined,
	}
}

// columnList renders a check's column set for a rejection message.
func columnList(cols []string) string {
	quoted := make([]string, len(cols))
	for i, c := range cols {
		quoted[i] = fmt.Sprintf("%q", c)
	}
	if len(cols) == 1 {
		return "column " + quoted[0]
	}
	return "columns " + strings.Join(quoted, ", ")
}

// ingestWindow publishes one window of prepared records in record order: a
// record with a dedupe id to the dedupe stage, carrying the id, and any
// other to the ingest queue. Rejected records are skipped. It sets each
// record's outcome and returns an abort when the request must stop. The
// window's publishes are one mq.publish span.
func (h *IngestHandler) ingestWindow(ctx context.Context, store *settings.Store, table, scope string, recs []pendingRecord) *requestAbort {
	topic := mq.Topic{Tenant: store.Tenant(), Table: table, Scope: scope}
	publishing := 0
	for i := range recs {
		if recs[i].reject == nil {
			publishing++
		}
	}
	// One span for the window's publishes, not one per row.
	pubCtx, endPublish := ctx, func(int, error) {}
	if publishing > 0 {
		pubCtx, endPublish = mq.StartPublishBatch(ctx)
	}
	sent := 0
	for i := range recs {
		rec := &recs[i]
		if rec.reject != nil {
			continue
		}
		sent++
		publish := func(payload []byte) error {
			if rec.key != nil {
				return h.Dedupe.Publish(pubCtx, topic, payload, ingest.DedupeOpts(*rec.key, rec.retention)...)
			}
			return h.Publisher.Publish(pubCtx, topic, payload)
		}
		err := publish(rec.payload)
		if errors.Is(err, mq.ErrTooLarge) {
			if smaller, ok := ingest.Smaller(rec.payload); ok {
				rec.payload = smaller
				err = publish(smaller)
			}
		}
		if errors.Is(err, mq.ErrTooLarge) {
			sent--
			rec.reject = &recordReject{
				Status:  http.StatusRequestEntityTooLarge,
				Message: fmt.Sprintf("the record is too large: it takes %d bytes in the message queue, more than the queue takes", len(rec.payload)),
				Result:  resultTooLarge,
			}
			continue
		}
		if err != nil {
			endPublish(sent, err)
			queue := "ingest queue"
			if rec.key != nil {
				queue = "dedupe stage"
			}
			return h.publishFailed(ctx, topic, queue, err)
		}
		rec.queued = true
	}
	endPublish(sent, nil)
	return nil
}

// publishFailed is the abort for a window whose publish failed. The records
// before the failed one are queued and stay so; the failed one and the rest
// are not answered for, and the client's retry sends them again. A record a
// failure of unknown outcome did store is then on its queue twice: with a
// dedupe id the dedupe worker drops the repeat, and without one both are
// written, as before.
func (h *IngestHandler) publishFailed(ctx context.Context, topic mq.Topic, queue string, err error) *requestAbort {
	abort := h.publishFailure(ctx, topic, queue, err, errors.Is(err, mq.ErrQueueFull), clientGone(ctx))
	abort.Final = true
	return abort
}

// publishFailure classifies a failed publish by its error and by gone, the
// client's state when it failed. queue names which of the two the record was
// for, the ingest queue itself or the dedupe stage ahead of it: the log
// line's queue attribute, its message naming neither.
func (h *IngestHandler) publishFailure(ctx context.Context, topic mq.Topic, queue string, err error, definite, gone bool) *requestAbort {
	switch {
	case definite:
		slog.WarnContext(ctx, "queue is full", "queue", queue, "tenant", topic.Tenant, "error", err, "table", topic.Table, "scope", topic.Scope)
		result := resultQueueFull
		if gone {
			result = resultRecordsCanceled
		}
		return &requestAbort{Status: http.StatusServiceUnavailable, Message: "service unavailable", RetryAfter: "30", Result: result}
	case gone:
		// The client went away while the publish was in flight, which is
		// likely why it failed, however the broker reports it: nobody
		// reads the answer, and the queue is not the one that failed
		// (#947).
		slog.DebugContext(ctx, "publish failed: client closed the request", "queue", queue, "tenant", topic.Tenant, "error", err, "table", topic.Table, "scope", topic.Scope)
		return clientClosedAbort()
	case errors.Is(err, mq.ErrUnavailable):
		slog.WarnContext(ctx, "queue unavailable", "queue", queue, "tenant", topic.Tenant, "error", err, "table", topic.Table, "scope", topic.Scope)
		return &requestAbort{Status: http.StatusServiceUnavailable, Message: "service unavailable", RetryAfter: "5", Result: resultQueueUnavailable}
	}
	slog.ErrorContext(ctx, "publish failed", "queue", queue, "tenant", topic.Tenant, "error", err, "table", topic.Table, "scope", topic.Scope)
	return &requestAbort{Status: http.StatusInternalServerError, Message: "publish failed", Result: resultPublishFailed}
}

// statusClientClosedRequest is the status recorded for a request whose
// client went away before it was answered, nginx's 499 by convention. It
// is a 4xx, so the request counts as the client's doing rather than the
// engine's failure; nothing reads the response written with it.
const statusClientClosedRequest = 499

// clientGone reports whether the request's context was canceled: the client
// disconnected, timed out on its side, or was stopped. A deadline the server
// set is not that, and stays the server's failure.
func clientGone(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}

// clientClosedAbort is the abort for a request its client abandoned while its
// body waited for a parse slot or between windows, or while a publish was in
// flight (#947).
func clientClosedAbort() *requestAbort {
	return &requestAbort{
		Status: statusClientClosedRequest, Message: "client closed request",
		Result: resultRecordsCanceled, Refusal: refusalCanceled,
	}
}
