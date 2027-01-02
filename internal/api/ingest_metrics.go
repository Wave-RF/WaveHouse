package api

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Wave-RF/WaveHouse/internal/observability"
)

// Results on wavehouse_ingest_records_total: what became of a record the
// ingest handler read (#896).
const (
	resultQueued           = "queued"
	resultInvalidBody      = "invalid_body"
	resultDeclined         = "declined"
	resultTooLarge         = "too_large"
	resultForbidden        = "forbidden"
	resultMissingID        = "missing_id"
	resultQueueFull        = "queue_full"
	resultQueueUnavailable = "queue_unavailable"
	resultPublishFailed    = "publish_failed"
	resultRecordsCanceled  = "canceled"
)

// ingestRecords counts every record the ingest handler read, by table and
// result, in single and batch bodies alike. A request refused before that
// counts nothing here: ingestRefusals has it, or for a table the tenant does
// not have (or whose schema is not loaded) only the HTTP histogram.
var ingestRecords, _ = newIngestRecordsCounter(otel.Meter("wavehouse-ingest"))

// newIngestRecordsCounter builds the counter on m (a test builds it on its
// own meter).
func newIngestRecordsCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_ingest_records_total",
		metric.WithDescription("Records POST /v1/ingest read, by result: queued (on the ingest queue, or on the dedupe stage for a record with a dedupe id), a rejection (invalid_body, forbidden, missing_id, too_large), declined when the validation engine reached no verdict, a failure (queue_full, queue_unavailable, publish_failed), or canceled when the client went away first"),
	)
}

// Reasons on wavehouse_ingest_refusals_total: why a request was refused whole
// with none of its records on wavehouse_ingest_records_total.
const (
	refusalForbidden   = "forbidden"    // 401 or 403: the role may not insert into the table
	refusalReadOnly    = "read_only"    // 400: its table is a view, or of an engine that takes no INSERT
	refusalContentType = "content_type" // 415
	refusalTooLarge    = "too_large"    // 413
	refusalUnreadable  = "unreadable"   // 400: the body did not arrive whole
	refusalEmpty       = "empty"        // 400: it holds no record
	refusalBusy        = "busy"         // 503: no parse slot, or no long body's place
	refusalTimeLimit   = "time_limit"   // 422
	refusalDeclined    = "declined"     // 422: the engine reached no verdict on the body
	refusalUnavailable = "unavailable"  // 503: the type layer cannot serve the table
	refusalRoleRefused = "role_refused" // 500: the role's insert shape cannot be enforced
	refusalFailed      = "failed"       // 500: the engine's own fault, or its deadline
	refusalCanceled    = "canceled"     // 499: the client went away first
)

// refusalReasons is the closed set of reasons above.
var refusalReasons = []string{
	refusalForbidden, refusalReadOnly, refusalContentType, refusalTooLarge, refusalUnreadable, refusalEmpty, refusalBusy, refusalTimeLimit,
	refusalDeclined, refusalUnavailable, refusalRoleRefused, refusalFailed, refusalCanceled,
}

// ingestRefusals counts the requests ingestRecords cannot see. The HTTP
// histogram has only their status class, so without it an engine that is busy,
// one that is down and a role it cannot enforce all read as a 5xx.
var ingestRefusals, _ = newIngestRefusalsCounter(otel.Meter("wavehouse-ingest"))

// newIngestRefusalsCounter builds the counter on m (a test builds it on its
// own meter).
func newIngestRefusalsCounter(m metric.Meter) (metric.Int64Counter, error) {
	return m.Int64Counter(
		"wavehouse_ingest_refusals_total",
		metric.WithDescription("POST /v1/ingest requests refused whole before any record was counted, by reason: the role (forbidden), the table (read_only), the body (content_type, too_large, unreadable, empty), validation (busy, time_limit, declined, unavailable, role_refused, failed), or canceled when the client went away first"),
	)
}

// countRefusal counts one request refused whole for reason.
func countRefusal(ctx context.Context, table, reason string) {
	ingestRefusals.Add(ctx, 1, observability.MetricAttrs(ctx,
		attribute.String("table", table),
		attribute.String("reason", reason),
	))
}

// countRecords counts recs under their results. A record that was neither
// rejected nor published takes the result of abort, the
// whole-request failure that stopped it, or canceled when the client went
// away first (its request context canceled, not a deadline the server set):
// that is not the queue's failure. A Final abort was
// classified when its call failed, so a client that left only after that
// leaves its Result. With no abort, every such record was published.
func countRecords(ctx context.Context, table string, recs []pendingRecord, abort *requestAbort) {
	stopped := ""
	if abort != nil {
		stopped = abort.Result
		if !abort.Final && clientGone(ctx) {
			stopped = resultRecordsCanceled
		}
	}
	counts := map[string]int64{}
	for i := range recs {
		rec := &recs[i]
		switch {
		case rec.reject != nil:
			counts[rec.reject.Result]++
		case rec.queued || abort == nil:
			counts[resultQueued]++
		default:
			counts[stopped]++
		}
	}
	for result, n := range counts {
		ingestRecords.Add(ctx, n, observability.MetricAttrs(ctx,
			attribute.String("table", table),
			attribute.String("result", result),
		))
	}
}

// rejected is n records refused under result, for a body refused whole.
func rejected(n int, result string) []pendingRecord {
	recs := make([]pendingRecord, n)
	reject := &recordReject{Result: result}
	for i := range recs {
		recs[i].reject = reject
	}
	return recs
}
