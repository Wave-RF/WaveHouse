package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/cache"
	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/query"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"go.opentelemetry.io/otel"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	"golang.org/x/sync/singleflight"
)

// StructuredQueryHandler handles POST /v1/query?table={table}
type StructuredQueryHandler struct {
	// Target yields the request tenant's ClickHouse HTTP wiring
	// (chconn.Pools.Target in production); the zero Target is a tenant on no
	// pool, a 503.
	Target func(*settings.Store) chconn.Target
	// MaxConns caps the concurrent reads on the tenant's pool (its native
	// pool's size in production); nil or non-positive is defaultReadConns.
	MaxConns     func(*settings.Store) int
	Cache        cache.Cache
	Registry     RegistrySource
	PolicySource PolicySource
	sf           singleflight.Group
	ch           *chReader
	// queryTimeout bounds each query, read per request off the tenant's
	// settings ((*settings.Store).ClickHouse().QueryTimeout in production)
	// so a settings reload applies without a restart.
	queryTimeout func(*settings.Store) time.Duration

	// bucketSecs returns the request tenant's current time-range bucket
	// ((*settings.Store).TimestampBucketSeconds in production) and
	// defaultMaxRows its current fallback result LIMIT
	// ((*settings.Store).DefaultMaxRows) — funcs, not ints, so a settings
	// reload takes effect on the next query without a restart. A nil
	// bucketSecs means no bucketing; a nil defaultMaxRows or a non-positive
	// return means the builder's compiled constant.
	bucketSecs     func(*settings.Store) int
	defaultMaxRows func(*settings.Store) int

	// maxRequestBytes optionally overrides the default inbound request body
	// cap (maxControlBodyBytes). When 0, the default applies. Exists so
	// same-package tests can pin the cap-overflow path without allocating
	// 1 MiB per run; not a production tuning knob, hence unexported. Mirrors
	// QueryHandler.
	maxRequestBytes int64

	// metrics records each ClickHouse call; nil records nothing.
	metrics *queryMetrics
}

func NewStructuredQueryHandler(
	target func(*settings.Store) chconn.Target,
	c cache.Cache,
	registry RegistrySource,
	policyStore PolicySource,
	bucketSecs func(*settings.Store) int,
	queryTimeout func(*settings.Store) time.Duration,
	defaultMaxRows func(*settings.Store) int,
) *StructuredQueryHandler {
	return &StructuredQueryHandler{
		Target:         target,
		ch:             NewCHReader(),
		Cache:          c,
		Registry:       registry,
		PolicySource:   policyStore,
		bucketSecs:     bucketSecs,
		queryTimeout:   queryTimeout,
		defaultMaxRows: defaultMaxRows,
		metrics:        newQueryMetrics(),
	}
}

// SetReader replaces the handler's private reader with a shared one. Call it
// before serving.
func (h *StructuredQueryHandler) SetReader(r *CHReader) { h.ch = r }

func (h *StructuredQueryHandler) Handle(w http.ResponseWriter, r *http.Request) {
	store, ok := requestStore(w, r)
	if !ok {
		return
	}
	table := r.URL.Query().Get("table")
	if table == "" {
		writeJSONError(w, http.StatusBadRequest, "missing table")
		return
	}

	schema, err := lookupSchema(w, h.Registry, store, table, "unknown table: "+table)
	if err != nil {
		return
	}

	// Bound the inbound body before decoding it. The query AST is a small,
	// bounded description, but a JSON array of many tiny elements (e.g. a huge
	// `in`-list value) amplifies ~13× bytes→live-heap when decoded, so an
	// uncapped decoder on this public endpoint is a single-request OOM vector
	// (#315). 413 (not 400) tells a caller "too much", distinct from "garbage".
	reqCap := int64(maxControlBodyBytes)
	if h.maxRequestBytes > 0 {
		reqCap = h.maxRequestBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, reqCap)

	// A key the query does not have is refused, at every level of it: dropped
	// instead, a misspelled "filter" or "limits" runs the rest of the query
	// and answers 200 with rows the caller asked to leave out (#1048). So is
	// anything after the query, as on /v1/ops/query: a second value would
	// otherwise be dropped the same silent way.
	var sq query.StructuredQuery
	// UseNumber so a filter value keeps the digits the caller wrote: every
	// value binds as a ClickHouse String parameter, so "12.50" and an integer
	// past 2^53 reach the server intact instead of through a float64.
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	err = dec.Decode(&sq)
	if err == nil {
		var rest json.RawMessage
		if err = dec.Decode(&rest); errors.Is(err, io.EOF) {
			err = nil
		} else {
			if err == nil {
				err = errors.New("trailing json value")
			}
			// The decoder stops at the first byte it cannot read, so read
			// what is left: a body over the cap is a 413 whatever follows
			// the query, as it is when the query itself runs past the cap.
			if _, tooLarge := io.Copy(io.Discard, r.Body); tooLarge != nil {
				err = tooLarge
			}
		}
	}
	if err != nil {
		if writeMaxBytesError(w, err, reqCap) {
			return
		}
		writeJSONError(w, http.StatusBadRequest, queryDecodeError(err))
		return
	}

	// Resolve permissions.
	p := h.PolicySource(store)
	role := policy.ResolveRole(p, auth.RoleFromContext(r.Context()))
	claims, _ := auth.ClaimsFromContext(r.Context())
	perms := policy.Evaluate(p, role, table, "select", claims)
	if !perms.Allowed {
		writeAuthzDenied(w, r, role, nil,
			slog.String("gate", "policy"),
			slog.String("table", table),
			slog.String("action", "select"),
		)
		return
	}

	// Build SQL. The builder is the single chokepoint that validates every column
	// reference against the schema AND authorizes it against perms — per-column
	// allow/deny, aggregation policy, and the SELECT * → allowed-columns expansion
	// that closes the omitted/"*" column bypass (#223) all live there, so no
	// clause (columns, aggregations, filters, group_by, order_by, time_range) can
	// skip the check. The role's row-filter predicate and max_rows cap are emitted
	// by Build too, structurally (#322). A policy denial returns a typed error we
	// map to 403; a malformed query maps to 400.
	maxRows := 0 // non-positive → the builder's compiled constant
	if h.defaultMaxRows != nil {
		maxRows = h.defaultMaxRows(store)
	}
	bucketSecs := 0
	if h.bucketSecs != nil {
		bucketSecs = h.bucketSecs(store)
	}
	result, err := query.Build(table, &sq, schema, perms, bucketSecs, maxRows)
	if err != nil {
		// A query that selects nothing — no columns, no aggregations, no
		// select_all — is a request for no data, not an error: return an empty
		// result. Authorization already passed above, so this leaks nothing.
		if errors.Is(err, query.ErrEmptyProjection) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("[]"))
			return
		}
		var forbiddenCol *query.ForbiddenColumnError
		var forbiddenAgg *query.ForbiddenAggregationError
		switch {
		case errors.As(err, &forbiddenCol), errors.As(err, &forbiddenAgg), errors.Is(err, query.ErrNoReadableColumns):
			writeJSONError(w, http.StatusForbidden, err.Error())
		default:
			// Malformed query — unknown column, bad operator, columns+select_all,
			// '?' in an identifier, etc.
			writeJSONError(w, http.StatusBadRequest, err.Error())
		}
		return
	}

	// Bind the built SQL for ClickHouse's HTTP interface: positional `?`
	// placeholders become {pN:String} query parameters, and `in` lists
	// external tables, each value the text ClickHouse reads it back from. A
	// value with no text form (a JSON null, an object), or a query too large
	// for the HTTP interface to take, is a malformed query, not a server
	// fault.
	bound, err := result.Bind()
	if err == nil {
		err = checkRequestSize(bound)
	}
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Cache key, led by the tenant the store was resolved for (#583 story 8);
	// the singleflight key too. Keyed on what reaches ClickHouse, so two
	// requests that differ only in a spelling the binding erases share an
	// entry and two that differ in the bytes sent never do.
	cacheKey := queryCacheKey(store.Tenant(), bound.SQL, cacheValues(bound))

	// TODO: impl scope
	scope := ""
	// A structured query reads one table, so it depends on a single namespace:
	// the request's tenant, the table, the scope — raw names, as the ingest
	// worker's invalidation passes them; the cache escapes both sides alike.
	deps := []cache.Namespace{{Tenant: store.Tenant(), Table: table, Scope: scope}}

	// The snapshot is of the versions before anything the query reads is
	// chosen, so a bump landing after — an insert mid-query (#382), or a
	// reload moving the tenant to another address or database once its pool
	// below is taken — orphans the fill.
	var entry cache.Entry
	var snap cache.Snapshot
	if h.Cache != nil {
		entry, snap, _ = h.Cache.Lookup(r.Context(), store.Tenant(), cacheKey, deps)
	}

	// The tenant's pool, ahead of serving a hit: a tenant on none — its
	// tuple could not be opened, such as by the connection ceiling — fails
	// closed rather than serve what it cached before (#583 story 6).
	target := targetOf(h.Target, store)
	if target.URL == "" {
		writeUnavailable(w, noConnectionMessage, retryAfterPool)
		return
	}
	if entry.Value != nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Cache", "HIT")
		_, _ = w.Write(entry.Value)
		return
	}

	// Bare Select reads: this handler resolved the grant for "select" (above),
	// so Select is non-nil, and query.Build has already rejected a mis-resolved
	// grant by now. If that changed, these would panic rather than silently
	// apply no caps — do not add a nil guard, which would drop the limits
	// instead.
	timeout := timeoutOf(h.queryTimeout, store)
	timeCap := perms.Select.MaxExecutionTime.Duration()
	caps := queryCaps{
		// An overrun is the role's cap only when the cap is the tighter
		// budget; under a shorter query_timeout it reads as it does for a
		// role with no cap (#620).
		time:     timeCap > 0 && timeCap <= timeout,
		memory:   perms.Select.MaxMemoryUsage > 0,
		readonly: true,
	}
	if timeCap > 0 {
		timeout = min(timeCap, timeout)
	}
	// Enforce the budget server-side, not just via the request's deadline
	// (#316): the settings ride on this query's URL, so they reach ClickHouse
	// for this query only. The time bound goes on every read — the tighter of
	// the role's cap and query_timeout — so ClickHouse stops a query nobody
	// is waiting for and says which limit stopped it; the role's other caps
	// only when it set them.
	// The role's scan cap is on the table: an `in` list's elements, which
	// ClickHouse counts as rows read from its external table, go on top.
	maxRowsToRead := perms.Select.MaxRowsToRead
	if maxRowsToRead > 0 {
		maxRowsToRead += bound.TableRows()
	}
	chSettings := chReadSettings(chQueryLimits{
		ExecutionTime:  timeout,
		MaxResultRows:  perms.Select.MaxRows,
		MaxRowsToRead:  maxRowsToRead,
		MaxMemoryBytes: perms.Select.MaxMemoryUsage.Bytes(),
	})
	conns := connsOf(h.MaxConns, store)

	// Execute with singleflight.
	v, err, _ := h.sf.Do(cacheKey, func() (interface{}, error) {
		// The deadline outlasts max_execution_time by capBackstop, so an
		// overrun comes back as ClickHouse's TIMEOUT_EXCEEDED, naming the
		// limit, rather than as a dropped connection.
		queryCtx, cancel := context.WithTimeout(r.Context(), timeout+capBackstop)
		defer cancel()

		spanCtx, span := otel.Tracer(chTracerName).Start(queryCtx, chQuerySpanName,
			chQuerySpanOptions(target, opStructuredQuery, bound.SQL, semconv.DBSQLTable(table))...)
		start := time.Now()
		// ClickHouse's own JSON rendering of the rows, stored and served
		// verbatim — no per-row scan, no re-marshal.
		data, err := h.ch.do(spanCtx, target, conns, chRequest{sql: bound.SQL, params: bound.Params, tables: bound.Tables, settings: chSettings})
		setCHQueryResult(span, h.metrics.observe(r.Context(), opStructuredQuery, time.Since(start), err, caps))
		span.End()
		if err != nil {
			return nil, err
		}
		if h.Cache != nil {
			_ = h.Cache.Set(r.Context(), snap, data, cache.QueryTimeToTTL(time.Since(start)))
		}
		return data, nil
	})
	if err != nil {
		writeCHError(w, r, err, chErrorMessage(err), http.StatusInternalServerError, caps)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", "MISS")
	_, _ = w.Write(v.([]byte)) //nolint:gosec,nolintlint // G705 (reported on darwin and linux-amd64, not on linux-arm64, hence nolintlint): the tenant id on the key only selects the entry; the bytes are ClickHouse's JSONEachRow rows framed as an array
}

// queryDecodeError is the 400 body for a /v1/query body that did not decode:
// the unknown key by name, which encoding/json reports only as text, and
// "invalid json" for everything else.
func queryDecodeError(err error) string {
	if field, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		return "unknown field " + field
	}
	return "invalid json"
}
