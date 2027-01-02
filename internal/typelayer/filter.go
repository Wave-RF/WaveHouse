package typelayer

import (
	"container/list"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// filterCacheSize bounds the compiled filters a table holds. A filter handle
// is identified by (expression, bound values), and the values come from tenant
// claims, so an unbounded cache is a memory/CPU denial of service. A
// one-clause filter costs ~10 KiB resident and a two-clause one with a
// three-value IN ~27 KiB (each measured as 4096 compiled on one handle of the
// 26.8 artifact, darwin arm64): ~43 MiB for a table full of one-clause
// filters, reached only with 4096 distinct pairs live on it.
const filterCacheSize = 4096

// filterCacheBytes bounds the text of those filters, values included: a long
// _in list makes its filter large, 200,000 values taking 25 to 35 MiB and
// about a tenth of that as text.
const filterCacheBytes = 32 << 20

// Predicate is one resolved row-filter clause. Values are the canonical strings
// policy already resolved for the SQL path, so the stream and the query answer
// off one resolution; len(Values)==0 means "matches nothing" and never widens.
type Predicate = policy.Predicate

// Reason names why a row was not visible, for the withheld-reason metric.
const (
	ReasonFilter  = "filter"  // the predicate answered false
	ReasonError   = "error"   // the predicate threw on this row's values
	ReasonDecline = "decline" // chtypes would not answer
)

// Row is one parsed event, reusable across every subscriber's filter. Parsing
// is the expensive half, so the hub parses once per event and evaluates K
// filters against the result.
//
// The Table it came from must stay held (not Released) until Close, and Close
// is required: it frees the parsed block.
type Row struct {
	table *Table
	block *chtypes.Block
	// verdicts memoizes each distinct filter's answer on this row, so
	// subscribers whose claims render the same filter share one Eval. mu
	// guards it, never an Eval: subscribers may be judged concurrently, and a
	// hit must not wait behind one.
	mu       sync.Mutex
	verdicts map[string]filterVerdict
}

type filterVerdict struct {
	visible bool
	reason  string
}

// ParseRow parses one JSONCompactEachRow line, with or without its trailing
// newline, whose k-th field belongs to the k-th name in columns: the column
// list the ingest worker's INSERT names for the same line.
//
// columns is the generation's wire columns, which every row Ingest exports
// carries, or any duplicate-free subset of them in any order, which the
// worker's INSERT can name as well. The parse names that list
// (chtypes.WithColumns, the INSERT column list), so an unlisted column holds
// what the server stores for it: its DEFAULT, computed with the listed values
// in scope. A name the generation does not export (a column dropped since, a
// computed column, a typo), a repeated name or an empty list is
// ErrColumnsDrift: no INSERT could store that row in this table.
func (t *Table) ParseRow(columns []string, row []byte) (*Row, error) {
	if t.c == nil {
		return nil, t.unavailable()
	}
	opts := []chtypes.BlockOption{chtypes.WithSettings(t.withInference(tableSettings(), true))}
	if !slices.Equal(columns, t.WireColumns) {
		if err := t.insertableList(columns); err != nil {
			return nil, err
		}
		opts = append(opts, chtypes.WithColumns(columns))
	}
	body := row
	if n := len(body); n == 0 || body[n-1] != '\n' {
		body = append(append(make([]byte, 0, n+1), body...), '\n')
	}
	block, err := t.c.schema.ParseBlock(chtypes.JSONCompactEachRow, body, opts...)
	if err != nil {
		return nil, err
	}
	return &Row{table: t, block: block}, nil
}

// insertableList reports why columns cannot be an INSERT column list over
// this generation's wire columns, nil when it can. Checked here rather than
// left to the server's own refusal (codes 16 and 15) so a caller can tell
// drift from a row that does not parse.
func (t *Table) insertableList(columns []string) error {
	drift := func(why string) error {
		return fmt.Errorf("%w: event carries %v (%s), generation %d exports %v",
			ErrColumnsDrift, columns, why, t.Generation, t.WireColumns)
	}
	if len(columns) == 0 {
		return drift("no columns")
	}
	listed := make(map[string]bool, len(t.WireColumns))
	for _, c := range t.WireColumns {
		listed[c] = false
	}
	for _, c := range columns {
		seen, known := listed[c]
		switch {
		case !known:
			return drift(fmt.Sprintf("%q is not one of them", c))
		case seen:
			return drift(fmt.Sprintf("%q is repeated", c))
		}
		listed[c] = true
	}
	return nil
}

// Close frees the parsed block. A second Close is a no-op.
func (r *Row) Close() {
	if r.block != nil {
		_ = r.block.Close()
		r.block = nil
	}
}

// Visible reports whether the row satisfies every predicate. Only a definite
// true is visible — false, a predicate that threw, and a decline all withhold.
func (r *Row) Visible(preds []Predicate) bool {
	ok, _ := r.VisibleWithReason(preds)
	return ok
}

// VisibleWithReason is Visible plus the label the withheld-reason metric wants.
// The reason is "" when the row is visible.
func (r *Row) VisibleWithReason(preds []Predicate) (bool, string) {
	if len(preds) == 0 {
		return true, ""
	}
	if r.block == nil || r.table.comparesWhole(preds) {
		return false, ReasonDecline
	}
	expr, params, ok := r.table.render(preds)
	if !ok {
		// An unresolvable predicate matches nothing, exactly as the SQL path's
		// `1 = 0` does — the two surfaces must not disagree (#457).
		return false, ReasonFilter
	}

	key := cacheKey(r.table.Generation, expr, params)
	r.mu.Lock()
	v, ok := r.verdicts[key]
	r.mu.Unlock()
	if ok {
		return v.visible, v.reason
	}
	visible, reason := r.eval(expr, params)
	r.mu.Lock()
	if r.verdicts == nil {
		r.verdicts = make(map[string]filterVerdict)
	}
	r.verdicts[key] = filterVerdict{visible, reason}
	r.mu.Unlock()
	return visible, reason
}

func (r *Row) eval(expr string, params map[string]string) (bool, string) {
	filter, _ := r.table.filterFor(expr, params)
	if filter == nil {
		return false, ReasonDecline
	}
	// Another call on this table can evict and close the filter between the
	// lookup and this Eval. A Close waits for an Eval already inside the
	// filter, and an Eval after it is a *UsageError, which withholds the row
	// like any decline: fail closed.
	res, err := filter.Eval(r.block)
	if err != nil || res.Outcome != chtypes.FilterOK || len(res.Verdicts) == 0 {
		return false, ReasonDecline
	}
	return verdictBool(res.Verdicts[0])
}

// verdictBool maps one chtypes verdict onto (visible, reason) — for a stored
// row's visibility and for an ingested record's insert check alike. Only
// VerdictTrue is true, and the zero value is Decline, so an answer nobody set
// withholds.
func verdictBool(v chtypes.Verdict) (bool, string) {
	switch v {
	case chtypes.VerdictTrue:
		return true, ""
	case chtypes.VerdictFalse:
		return false, ReasonFilter
	case chtypes.VerdictError:
		return false, ReasonError
	case chtypes.VerdictDecline:
		return false, ReasonDecline
	default:
		return false, ReasonDecline
	}
}

// listItem names one value of an `_in` list inside the lambda that casts it.
const listItem = "wavehouse_list_item"

// render builds the AND-joined expression and the parameter map.
//
// Every value binds as text, a {pN:String} parameter, whatever the column's
// declared type — the same binding the SQL path uses, so both surfaces read a
// claim with ClickHouse's own comparison-time coercion (a typed parameter
// disagreed with the server on UInt8, Int64 and Float32 columns; the String
// binding matched it on every column family measured): a spelling the column
// cannot read (`abc` on a Float32 column, the server's own code 72) errors at
// evaluation, which withholds the row. That coercion can also land on another
// value, so chsql.ClaimType decides first what the claim compares as, the same
// on both paths (policy.ResolvedSelect.WhereSQL): it places a claim on a
// Decimal's, a date's or a time's range, and on an integer or a DateTime column,
// where a bare String wraps a value at or past 2^64 and moves a time that
// daylight saving skips, it compares through a cast that is NULL, and matches
// nothing, when it does not read back as the claim.
//
// An `in` list binds as one {pN:Array(String)} on the types chsql.ListType
// accepts, each element through the same cast. A parameter per value put about
// 128 bytes of text in the filter for each integer, and the artifact compiles
// at most 256 KiB, whatever max_query_size it is given: a claim of 2,200
// withheld every row.
//
// A single value is encoded with chsql.EscapeStringParam and a list with
// chsql.ArrayParam, the SAME encodings the SQL path uses. The artifact reads a
// filter parameter with ClickHouse's escaped-text reader, exactly as the server
// reads one off the HTTP interface: measured on the 26.6 artifact, a stored
// `a\b` compared false against the raw value (the `\b` read as a backspace),
// and a stored tab, newline or trailing backslash would not compile at all (a
// decline — every row withheld). With the encoding applied all of them compare
// equal, on `=` and on `in` alike.
//
// Identifiers are the library's own QuoteIdentifier spelling (see
// declaredColumns). Values are never interpolated, so a hostile claim is inert
// by construction. Reports false when a predicate cannot be expressed, which
// fails closed without compiling anything.
func (t *Table) render(preds []Predicate) (string, map[string]string, bool) {
	var b strings.Builder
	params := make(map[string]string, len(preds))
	n := 0
	bind := func(col filterColumn, v string, element bool) {
		name := fmt.Sprintf("p%d", n)
		n++
		params[name] = chsql.EscapeStringParam(v)
		b.WriteString(col.claims.Cast("{"+name+":String}", element))
	}
	for i, p := range preds {
		col, known := t.cols[p.Column]
		op, values := col.claims.Compare(p.Op, p.Values)
		if !known || len(values) == 0 {
			return "", nil, false
		}
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteString(col.ident)
		switch op {
		case "=", "!=", ">", "<", ">=", "<=":
			if len(values) != 1 {
				return "", nil, false
			}
			fmt.Fprintf(&b, " %s ", op)
			bind(col, values[0], false)
		case "in":
			if col.list {
				name := fmt.Sprintf("p%d", n)
				n++
				params[name] = chsql.ArrayParam(values)
				arg := "{" + name + ":Array(String)}"
				if cast := col.claims.Cast(listItem, true); cast != listItem {
					arg = "arrayMap(" + listItem + " -> " + cast + ", " + arg + ")"
				}
				b.WriteString(" IN " + arg)
				continue
			}
			b.WriteString(" IN (")
			for j, v := range values {
				if j > 0 {
					b.WriteString(", ")
				}
				bind(col, v, true)
			}
			b.WriteByte(')')
		default:
			return "", nil, false
		}
	}
	return b.String(), params, true
}

// comparesWhole reports whether a predicate compares a column that holds JSON.
// The stream and the insert checks answer no such predicate, whatever its
// operator: a filter names a column, so it could only compare the whole value.
func (t *Table) comparesWhole(preds []Predicate) bool {
	return slices.ContainsFunc(preds, func(p Predicate) bool { return t.cols[p.Column].json })
}

// filterFor returns the compiled handle for this expression and parameter set,
// or nil and why there is none, compiling it at most once per generation. A compile failure is cached as a
// negative entry so a broken policy costs one compile and one log line, not
// one per event.
//
// A miss compiles outside the cache lock, which every evaluation on the table
// needs: a compile takes ~100 µs, and a hit must not wait behind one.
// Concurrent misses on one key wait for the first one's compile rather than
// repeat it; misses on different keys compile in parallel.
func (t *Table) filterFor(expr string, params map[string]string) (*chtypes.Filter, string) {
	key := cacheKey(t.Generation, expr, params)
	c := t.c.filters

	c.mu.Lock()
	for {
		if el, hit := c.index[key]; hit {
			c.order.MoveToFront(el)
			e := el.Value.(*filterEntry)
			c.mu.Unlock()
			return e.filter, e.cause
		}
		done := c.inflight[key]
		if done == nil {
			break
		}
		c.mu.Unlock()
		<-done // landed, or withdrawn by a panic: look again
		c.mu.Lock()
	}
	done := make(chan struct{})
	c.inflight[key] = done
	c.mu.Unlock()

	landed := false
	defer func() {
		if !landed {
			c.mu.Lock()
			delete(c.inflight, key)
			close(done)
			c.mu.Unlock()
		}
	}()
	f, cause := c.compile(t, expr, params)
	landed = true

	c.mu.Lock()
	evicted := c.addLocked(&filterEntry{key: key, filter: f, cause: cause})
	delete(c.inflight, key)
	close(done)
	c.mu.Unlock()
	// Outside the lock: Close waits for the evaluations inside that filter.
	for _, f := range evicted {
		_ = f.Close()
	}
	return f, cause
}

// compileFilter compiles one filter, a stream's row filter or an insert check:
// nil and the error's code (callCode) when it will not compile. Its WHERE reads a
// time that names no zone as the tenant's user does, like a query of that user's. A
// failure is a WARN, at most one a minute per table: a token's claim can cause
// one (an empty string against a DateTime64), once for each value it takes.
// Its message quotes that value, so neither the line nor the cause has it.
func (t *Table) compileFilter(expr string, params map[string]string) (*chtypes.Filter, string) {
	opts := []chtypes.FilterOption{chtypes.WithFilterParams(params)}
	if t.c.userTZ != "" {
		opts = append(opts, chtypes.WithSessionTimezone(t.c.userTZ))
	}
	f, err := t.c.schema.CompileFilter(expr, opts...)
	if err != nil {
		base := t
		if t.role != nil {
			base = t.role.base
		}
		if base.notices.Due("filter") {
			slog.Warn("a row filter or insert check will not compile; no row passes it",
				"tenant", t.tenant, "table", t.Name, "generation", t.Generation, "expr", clip(expr), "error", callCode(err))
		}
		return nil, callCode(err)
	}
	return f, ""
}

// clip bounds a filter's text in a log line: a list that binds a parameter per
// value names every one of them.
func clip(s string) string {
	const most = 1024
	if len(s) <= most {
		return s
	}
	return strings.ToValidUTF8(s[:most], "") + "…"
}

// cacheKey identifies a compiled handle. Values are baked into the handle at
// compile time, so they belong in the key alongside the generation that owns
// the schema.
func cacheKey(generation uint64, expr string, params map[string]string) string {
	// The parameter names are positional (p0, p1 …) and generated from the same
	// expression, so a JSON object over them is stable without sorting.
	enc, _ := json.Marshal(params)
	return fmt.Sprintf("%d\x00%s\x00%s", generation, expr, enc)
}

type filterEntry struct {
	key    string
	filter *chtypes.Filter // nil: this expression does not compile
	cause  string          // why not
}

type filterCache struct {
	mu    sync.Mutex
	cap   int
	bytes int        // of the keys held, at most filterCacheBytes
	order *list.List // front = most recently used
	index map[string]*list.Element
	// inflight holds the keys being compiled, outside mu, by a lookup that
	// missed; the channel closes once the entry lands.
	inflight map[string]chan struct{}
	// compile is Table.compileFilter, which a test may wrap to hold one
	// compile open.
	compile func(t *Table, expr string, params map[string]string) (*chtypes.Filter, string)
}

func newFilterCache(capacity int) *filterCache {
	return &filterCache{
		cap: capacity, order: list.New(),
		index: make(map[string]*list.Element), inflight: make(map[string]chan struct{}),
		compile: (*Table).compileFilter,
	}
}

// addLocked adds e as the most recently used entry, drops the oldest ones
// while the cache holds too many or too much, and returns their filters, which
// the caller must close once it has released the lock. e itself always stays.
func (c *filterCache) addLocked(e *filterEntry) (evicted []*chtypes.Filter) {
	c.index[e.key] = c.order.PushFront(e)
	c.bytes += len(e.key)
	for c.order.Len() > 1 && (c.order.Len() > c.cap || c.bytes > filterCacheBytes) {
		if f := c.evictOldestLocked(); f != nil {
			evicted = append(evicted, f)
		}
	}
	return evicted
}

// evictOldestLocked drops the least recently used entry and returns its
// filter.
func (c *filterCache) evictOldestLocked() *chtypes.Filter {
	el := c.order.Back()
	if el == nil {
		return nil
	}
	c.order.Remove(el)
	e := el.Value.(*filterEntry)
	delete(c.index, e.key)
	c.bytes -= len(e.key)
	return e.filter
}

// closeAll drops every handle, so no closed filter survives in the index.
// Called once the cache is detached from its table, so no lookup can reach
// it.
func (c *filterCache) closeAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.order.Front(); el != nil; el = el.Next() {
		if f := el.Value.(*filterEntry).filter; f != nil {
			_ = f.Close()
		}
	}
	c.order.Init()
	c.bytes = 0
	c.index = make(map[string]*list.Element)
}
