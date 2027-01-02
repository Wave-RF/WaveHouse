package typelayer

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
)

// InsertSettings are the settings the ingest worker pins on the real INSERT,
// and which chtypes must therefore see — otherwise it answers a different
// question than the server will be asked. async_insert=0: the worker does the
// batching, so every INSERT is synchronous, and chtypes is told so rather than
// assuming the line's default (on, from 26.8). Returned fresh so a caller may
// add its own pins without mutating ours.
func InsertSettings() map[string]string {
	settings := tableSettings()
	maps.Copy(settings, inferenceSettings)
	return settings
}

// tableSettings are the InsertSettings that matter to every table. The two
// min_insert_block_size settings, at ClickHouse's defaults, hold far more than a batch,
// so that one is stored as one block.
func tableSettings() map[string]string {
	return map[string]string{
		"async_insert":                 "0",
		"date_time_input_format":       "best_effort",
		"input_format_null_as_default": "1",
		"min_insert_block_size_rows":   "1048449",
		"min_insert_block_size_bytes":  "268402944",
	}
}

// withInference is settings, a call's own, with the ones a table with a column of an
// inferred type is read under: inferenceSettings, and for a call with several records
// (alone is false) the one that makes chtypes read each as if it came alone.
// ClickHouse takes one type for a JSON path from all the rows it reads at once, so
// "1.5" beside a date and time would be judged a date. That setting moves a table's
// paths into its shared data, so the INSERT does not set it. To any other table they
// all mean nothing, and take a third of a small body's parse. Every table gets the zone
// of the tenant's user where its tables are in another (compiled.userTZ).
func (t *Table) withInference(settings map[string]string, alone bool) map[string]string {
	all := maps.Clone(settings)
	if t.c.userTZ != "" {
		all[zoneSetting] = t.c.userTZ
	}
	if len(t.c.source.texts) == 0 {
		return all
	}
	maps.Copy(all, inferenceSettings)
	all[objectsSetting] = "1"
	if t.schema.ObjectsAsText {
		all[objectsSetting] = "0"
	}
	if !alone {
		all[togetherSetting] = "0"
	}
	return all
}

// zoneSetting is the zone that ClickHouse reads a time that names none in. The INSERT
// does not set it: the profile of the tenant's user does.
const zoneSetting = "session_timezone"

const togetherSetting = "max_dynamic_subcolumns_in_json_type_parsing"

// objectsSetting says how an object is typed where no type is declared for it. The
// server's own value decides, so the INSERT does not set it: discovery reads the value
// that ClickHouse gives the tenant's user (TableSchema.ObjectsAsText).
const objectsSetting = "input_format_json_try_infer_named_tuples_from_objects"

// apart is withInference for a call of n records, each of which ClickHouse is to read
// as a body of its own: it takes the types of a JSON path from the rows of one block, so
// each gets a block. The setting belongs to these calls and must never reach the
// worker's INSERT, which takes ten times as long with it.
func (t *Table) apart(settings map[string]string, n int) map[string]string {
	all := t.withInference(settings, true)
	if n > 1 && len(t.c.source.texts) > 0 {
		all["max_insert_block_size"] = "1"
		delete(all, "min_insert_block_size_rows")
		delete(all, "min_insert_block_size_bytes")
	}
	return all
}

// inferenceSettings decide which type and value a Dynamic, Variant or JSON
// column stores. They are ClickHouse's defaults, the same on every supported
// line, and pinned because a user profile that sets one otherwise would store
// what nobody judged. A setting belongs here when it changes a stored value and
// every supported line knows it (an unknown one fails the INSERT). They stay out
// of compileSettings: which ones chtypes then declines filters over depends on
// its build.
var inferenceSettings = map[string]string{
	"allow_simdjson":                                                         "1",
	"date_time_overflow_behavior":                                            "ignore",
	"input_format_json_max_depth":                                            "1000",
	"input_format_try_infer_dates":                                           "1",
	"input_format_try_infer_integers":                                        "1",
	"input_format_try_infer_variants":                                        "0",
	"input_format_try_infer_datetimes":                                       "1",
	"input_format_json_empty_as_default":                                     "0",
	"schema_inference_make_columns_nullable":                                 "3",
	"input_format_json_read_bools_as_numbers":                                "1",
	"input_format_json_read_bools_as_strings":                                "1",
	"allow_special_bool_values_inside_variant":                               "0",
	"input_format_json_map_as_array_of_tuples":                               "0",
	"input_format_json_read_arrays_as_strings":                               "1",
	"input_format_json_named_tuples_as_objects":                              "1",
	"input_format_json_read_numbers_as_strings":                              "1",
	"input_format_json_read_objects_as_strings":                              "1",
	"schema_inference_make_json_columns_nullable":                            "0",
	"input_format_json_try_infer_numbers_from_strings":                       "0",
	"input_format_try_infer_datetimes_only_datetime64":                       "0",
	"input_format_json_infer_incomplete_types_as_strings":                    "1",
	"input_format_json_ignore_unknown_keys_in_named_tuple":                   "1",
	"type_json_allow_duplicated_key_with_literal_and_nested_object":          "1",
	"input_format_json_defaults_for_missing_elements_in_named_tuple":         "1",
	"input_format_json_infer_array_of_dynamic_from_array_of_different_types": "1",
}

// IngestOptions adjusts how IngestWith reads a body. The zero value is
// ClickHouse's own behaviour.
type IngestOptions struct {
	// StrictPositional switches header auto-detection off for FormatCSV and
	// FormatTSV (input_format_csv_detect_header / input_format_tsv_detect_header
	// = 0), so every line is a record. By default ClickHouse consumes a first
	// line that names the columns as a header (both settings are on by default;
	// measured on the 26.6 and 26.8 servers and artifacts). Ignored for other
	// formats.
	StrictPositional bool
	// Now pins the clock (chtypes_now_epoch_nanos) for every window of the
	// body, so a now() DEFAULT is one instant across the request. The zero
	// time leaves each call its own clock.
	Now time.Time
	// Window bounds each parse call; the zero value is defaultLimits.
	Window Limits
	// TimeLimit bounds the time Engine.IngestRole spends inside the body's
	// windows, not what it waits between them: past it, the walk stops before
	// its next window with ErrTimeLimit. A window already running finishes, since the
	// published chtypes library builds decline a cancellable call
	// (option-not-implemented), so the first always does. 0 is no limit.
	TimeLimit time.Duration
	// Unsent asks which records did not send one column; nil asks nothing.
	Unsent *UnsentColumn
	// Schema is Engine.Schema's answer that the caller decided the role's
	// shape, the checks and Unsent from: Engine.IngestRole answers a window that
	// would read another table with ErrRecompiled. nil is the first window's.
	Schema *discovery.TableSchema
}

// parseSettings is what a body is parsed under: the insert pins, plus header
// detection off when the caller asked for strict positional CSV/TSV. The worker
// inserts JSONCompactEachRow, so the detect_header settings have no real-INSERT
// twin to keep in step. ok is false for a format Ingest does not parse.
//
// The export renders DateTime as RFC 3339 in UTC (`…T…Z`, the column's scale)
// and leaves `/` unescaped (`"/home"`, where the writer's default is
// `"\/home"`), the spellings the query paths pin too, so a published row spells
// a timestamp and a `/` as a queried one does, and carries its instant whatever
// the zone; the worker's best_effort INSERT stores that exact instant. A Float
// NaN or infinity is a string ("nan", "inf", "-inf"), which the INSERT stores
// as that value: the export's default renders null, which would store the
// column's default. Measured on 26.8.15.10.
func parseSettings(format Format, opts IngestOptions) (settings map[string]string, ok bool) {
	settings = tableSettings()
	// Error recovery off at the call, the highest settings layer: a reader
	// that skips a bad record can resume inside the next one (see Ingest).
	settings["input_format_allow_errors_num"] = "0"
	settings["input_format_allow_errors_ratio"] = "0"
	// The table's own partition key is compiled, but the worker forms the
	// INSERT blocks and splits one the cap refuses (code 252), so a body
	// spanning many partitions is stored; a window must not refuse it.
	settings["max_partitions_per_insert_block"] = "0"
	settings["date_time_output_format"] = "iso"
	settings["output_format_json_escape_forward_slashes"] = "0"
	settings["output_format_json_quote_denormals"] = "1"
	// Every other chtypes format, including any it adds later, is refused.
	//exhaustive:ignore
	switch format {
	case FormatJSONEachRow, FormatCSVWithNames, FormatTSVWithNames:
	case FormatCSV:
		if opts.StrictPositional {
			settings["input_format_csv_detect_header"] = "0"
		}
	case FormatTSV:
		if opts.StrictPositional {
			settings["input_format_tsv_detect_header"] = "0"
		}
	default:
		return nil, false
	}
	return settings, true
}

// RowVerdict is one input record's answer, index-aligned with the records the
// caller wrote into the body. A record ClickHouse refuses is never one: it
// refuses the whole body (Batch.Refused).
type RowVerdict struct {
	Accepted bool
	Message  string
	// Declined marks "the validation engine could not answer", never "the data
	// is bad". A caller must not turn it into a 400.
	Declined bool
	// CheckReason is why the insert checks given to Ingest did not admit an
	// accepted record: ReasonFilter (the data says no), ReasonError or
	// ReasonDecline (we could not tell). "" when they admitted it or there were
	// none. A record with a CheckReason has no Line — only the rows the filter
	// admits are exported — and Message may carry the predicate's own error,
	// or why no check could run.
	CheckReason string
	// Line is the record as ClickHouse's own JSONCompactEachRow writer
	// serialized it, without the trailing newline. nil unless Accepted with no
	// CheckReason. It is a sub-slice of the batch's exported bytes, so a caller
	// that outlives the request must copy it.
	Line []byte
	// Unsent is whether the record left IngestOptions.Unsent's column out: no
	// such key, a null, or an empty CSV field.
	Unsent bool
	// Source is the cells of Line that ClickHouse writes in another way than the
	// record did, a number, a time or a string, as the record's own text of them
	// (readStored), nil when there are none.
	Source map[string]json.RawMessage
}

// Batch is a body's answer: a verdict per record, ClickHouse's refusal of the
// body, or chtypes declining to answer for it. At most one of Refused and
// Declined is set, and Rows is empty when either is.
type Batch struct {
	// Rows holds one verdict per record, in input order.
	Rows []RowVerdict
	// Columns is the column list every exported Line carries its fields in:
	// chtypes' export_columns, which IngestWith checks equal to the table's
	// WireColumns. nil when Refused or Declined is set.
	Columns []string
	// Refused is ClickHouse's own refusal of the body, as its INSERT refuses
	// one: a value a column cannot read, a field the table lacks or the role
	// may not write, a WithNames header naming such a column or one twice, or
	// framing the format does not allow. nil otherwise.
	Refused *Refusal
	// Declined is why chtypes could not answer for the body at all — a shape
	// it does not support, an export it withheld — which is no verdict on the
	// data. "" otherwise.
	Declined string
}

// Refusal is ClickHouse's verdict on a body as a whole.
type Refusal struct {
	Code    int
	Message string
	// Record is the 1-based record ClickHouse's reader failed on, header lines
	// not counted, and 0 when the failure is in no record (a WithNames header,
	// the framing after the last record).
	Record int
}

// Ingest asks ClickHouse's own parser whether each record in body would
// insert, and exports the accepted rows as JSONCompactEachRow. The body is
// read a window at a time, each window one call cut at a record the reader
// itself reported (see cursor), so a record's verdict, its number in a
// refusal and what is exported are the same as from one call over the body.
//
// format is how body is spelled:
//
//   - FormatJSONEachRow: newline-separated and name-addressed (an NDJSON body
//     is byte-identical to this);
//   - FormatCSV, FormatTSV: positional in declaration order. ClickHouse's
//     header auto-detection applies (a first line naming the columns is
//     consumed, not a record) unless IngestWith sets StrictPositional, where a
//     header line is one failed record;
//   - FormatCSVWithNames, FormatTSVWithNames: a first line naming the columns
//     in any order. It is not a record, so Rows index the data lines; a column
//     it omits takes its DEFAULT, and one it names that the schema lacks (or
//     names twice) refuses the whole body (code 117).
//
// Any other format is a programming error and returns an error without
// touching the data — a binding must never declare a format it has not asked
// the artifact about.
//
// checks are a role's insert check clauses. They compile to ONE filter,
// AND-joined, attached to the same parse (Rows with WithRowFilter; the chtypes
// SDK's filters guide, "Exporting only the rows a filter admits"), so each record's
// parse outcome and check answer come from one read of the body and only the
// admitted records are exported. The checks answer only a body that parses:
// a record chtypes cannot read refuses the body whatever the filter says. A
// predicate with no Values matches nothing and never reaches the compiler; a
// filter that will not compile declines every accepted record. The compiled
// filter is cached per (generation, expression, values) on the table.
//
// The body is read as a ClickHouse INSERT reads it, with no error recovery:
// the first record ClickHouse cannot read, in any window, refuses the whole
// body (Batch.Refused), and nothing is accepted. Recovery would hand back a verdict
// per record, but its reader resumes at the next line, which can be inside the
// same record or past the next one, so the verdicts stop matching the records.
// Per-record parse verdicts may return through Wave-RF/chtypes#497.
//
// Document flags stay lean (verdicts and exported bytes only), passed
// explicitly: chtypes' default, every group, costs 5.6× on this path and
// nothing here reads the per-value provenance it adds.
//
// On a role's view (Engine.RoleTable) the parse is the role's INSERT: only the
// columns it may write are listed, and its Defaults fill what a record omits.
//
// The returned error is never a data verdict, which is in the batch:
// ErrCallRefused when chtypes refused the call itself, on a role's view
// *RoleRefused for a Defaults value its column cannot read, or a Go-level
// failure.
func (t *Table) Ingest(format Format, body []byte, checks ...Predicate) (Batch, error) {
	return t.IngestWith(format, IngestOptions{}, body, checks...)
}

// IngestWith is Ingest with options; see IngestOptions. The body is parsed a
// window at a time (see cursor) on this one held table; Engine.IngestRole is
// the same walk, releasing the table between windows and bounding how many
// parses run at once.
func (t *Table) IngestWith(format Format, opts IngestOptions, body []byte, checks ...Predicate) (Batch, error) {
	c, err := newCursor(format, opts, body)
	if err != nil {
		return Batch{}, err
	}
	var out Batch
	for !c.done {
		w, err := t.ingestNext(c, checks)
		if err != nil {
			return Batch{}, err
		}
		if out.merge(w) {
			break
		}
	}
	return out, nil
}

// merge appends window w's verdicts to b and reports whether the body is
// answered: a window ClickHouse refused or chtypes declined answers the whole
// body, with no verdict from any window.
func (b *Batch) merge(w Batch) bool {
	if w.Refused != nil || w.Declined != "" {
		*b = w
		return true
	}
	b.Rows = append(b.Rows, w.Rows...)
	if w.Columns != nil {
		b.Columns = w.Columns
	}
	return false
}

// parse is one chtypes call over win, with the role's column list and insert
// options and the check filter, if there is one.
func (t *Table) parse(c *cursor, win []byte, settings map[string]string, chk *checkState) (chtypes.BatchResult, error) {
	insert := t.parseOptions(c)
	res, err := exportFrom(t.c.schema, c.format, win, settings, insert, chk.filter)
	if _, misuse := errors.AsType[*chtypes.UsageError](err); misuse && chk.filter != nil {
		// The cached filter was evicted and closed between lookup and use,
		// which chtypes refuses before reading the body. Fail the checks
		// closed, as an evaluation error would, not the request. Any other
		// error would come back the same from a second parse of the body. The
		// window can have rows by now (judgeAlone), which stored still holds for.
		*chk = checkState{uniform: ReasonDecline, cause: "the check's filter was closed before the parse", stored: chk.stored}
		res, err = exportFrom(t.c.schema, c.format, win, settings, insert, nil)
	}
	if err != nil && callRefused(err) && t.role != nil && len(t.role.defaults) > 0 {
		// A view's other options were checked when it was built, so a call
		// chtypes refuses is its Defaults: a value its column cannot read,
		// refused before any byte of the body. That is the role's standing
		// condition, not this body's. The error's message quotes the value,
		// which can be a token's claim.
		names := make([]string, len(t.role.defaults))
		for i, d := range t.role.defaults {
			names[i] = d.name
		}
		return res, &RoleRefused{Tenant: t.tenant, Table: t.Name, Cause: fmt.Sprintf(
			"a check value cannot be its column's default, among %s: %s", joinQuoted(names), callCode(err))}
	}
	return res, err
}

// parseOptions is the insert options of a parse of c's body.
func (t *Table) parseOptions(c *cursor) []chtypes.RowsOption {
	insert := t.insertOptions(c.format)
	if c.whole {
		insert = append(insert, chtypes.WithMemoryLimit(wholeMemory))
	}
	return insert
}

// callRefused reports whether chtypes refused the call for its inputs: misuse,
// or ClickHouse's own refusal of a setting or a column list.
func callRefused(err error) bool {
	_, usage := errors.AsType[*chtypes.UsageError](err)
	_, schema := errors.AsType[*chtypes.SchemaError](err)
	return usage || schema
}

// callAnswer is the body's answer when parse returned err in place of a
// result: chtypes' Unsupported is a decline like one a result reports, and a
// refused call is ErrCallRefused.
func (t *Table) callAnswer(err error) (Batch, error) {
	if un, ok := errors.AsType[*chtypes.UnsupportedError](err); ok {
		return Batch{Declined: t.declineCause(chtypes.BatchResult{
			Outcome: chtypes.Unsupported, ErrMsg: un.Message, ErrCode: un.ChCode, Reason: un.Reason,
		}, 0)}, nil
	}
	if callRefused(err) {
		return Batch{}, fmt.Errorf("%w: %w", ErrCallRefused, callError{err})
	}
	if _, ok := chtypes.AsCallError(err); ok {
		return Batch{}, callError{err}
	}
	return Batch{}, err
}

// callError is a chtypes call's error less its message, which can quote the
// table's definition.
type callError struct{ error }

func (e callError) Error() string { return callCode(e.error) }
func (e callError) Unwrap() error { return e.error }

// checkState is the check filter one window parses with, or uniform, the one
// answer every accepted record gets without one, and why. stored is the filter
// the rows are held to again as they will be stored (readStored), nil when no
// check needs that.
type checkState struct {
	filter  *chtypes.Filter
	uniform string
	cause   string
	stored  *chtypes.Filter
}

// batch maps one window's chtypes answer to its verdicts: the first keep rows
// of res, numbered after the base records earlier windows answered. A refusal
// or a decline is the whole body's answer, whichever window it came from.
func (t *Table) batch(c *cursor, win []byte, res chtypes.BatchResult, chk *checkState, keep int) Batch {
	if c.off > 0 && c.format != FormatJSONEachRow && misplaced(res, len(c.prefix)) {
		return Batch{Declined: fmt.Sprintf("chtypes did not read record %d where the part before it ended", c.rows+1)}
	}
	// Before ClickHouse's own message: where it took the header for a record, that says
	// nothing of the mark.
	if c.off == 0 && t.markedHeader(c, win, res) {
		return Batch{Declined: "the body begins with a byte order mark before its header: send header=present in its Content-Type"}
	}
	// Only a fully accepted batch exports bytes. Gate on the outcome, never on
	// RowsPassed or ExportDeclined: older artifact builds (every 26.6 build)
	// count the admitted rows of a rejected batch and leave ExportDeclined
	// empty when it rejects with no rows, and the outcome is right on both.
	if res.Outcome != chtypes.Accepted {
		// A refusal is about the data once the reader has started on the body
		// (a record, its framing) or a WithNames header. Otherwise the call
		// failed before reading any data, which is declined rather than blamed
		// on the body.
		if res.Outcome == chtypes.Rejected && res.ErrCode != 0 &&
			(len(res.Rows) > 0 || res.Framing != nil || c.format == FormatCSVWithNames || c.format == FormatTSVWithNames) {
			r := refusal(res)
			r.Message = t.ownNested(r, res.ErrMsg)
			if r.Record > 0 {
				r.Record += c.rows
			}
			r.Message = renumber(r.Message, c.rows)
			return Batch{Refused: r}
		}
		// The reader stops at the first record it cannot answer for, so the
		// rows it returned are not the body's: decline the body, not them.
		return Batch{Declined: t.declineCause(res, c.rows)}
	}
	// Accepted but withheld (the full-arity guard, a serialization failure):
	// nothing can be forwarded, whatever the per-row detail says.
	if res.ExportDeclined != "" {
		return Batch{Declined: "the export was withheld, " + declineID(res.Outcome, res.ExportDeclinedReason, 0)}
	}
	// A setting the call asked for that the library declined, named at the
	// batch level, declines the body even when no row carries it.
	if msg := batchSettingsDecline(res); msg != "" {
		return Batch{Declined: msg}
	}
	if msg := skippedDecline(res); msg != "" {
		return Batch{Declined: msg}
	}
	// Every exported line carries the export's one column list, which the
	// envelope names: the table's wire columns, on a role's view too, where a
	// column the role may not write carries what the server would store.
	if len(res.Rows) > 0 && !slices.Equal(res.ExportColumns, t.WireColumns) {
		return Batch{Declined: "chtypes exported other columns than the table's wire columns"}
	}
	if c.off == 0 {
		var unclear string
		if c.header, unclear = t.headerOf(c, win, res); unclear != "" {
			return Batch{Declined: fmt.Sprintf("the header does not name a column plainly: %.200s", unclear)}
		}
	}
	out := Batch{Rows: make([]RowVerdict, keep), Columns: res.ExportColumns}
	if keep == 0 {
		return out
	}
	for i := range out.Rows {
		out.Rows[i] = t.verdict(c, win, res, i, chk)
	}
	c.rereads = 0
	own := t.ownText(c, win, res, keep)
	if err := t.markUnsent(c, win, res, t.withInference(c.settings(), false), out); err != nil {
		return Batch{Declined: c.unsentCause(err)}
	}
	cmp := t.comparison(c, win, res, own)
	alone := t.judgeAlone(c, win, res, own, cmp, chk, out)
	t.readStored(c, own, alone, cmp, chk, out)
	cmp.compareTypes(alone, out)
	return out
}

// verdict is record i's of res, an accepted window win.
func (t *Table) verdict(c *cursor, win []byte, res chtypes.BatchResult, i int, chk *checkState) RowVerdict {
	v := rowVerdict(res.Rows[i], span(res, i), chk.filter != nil)
	if v.Accepted && chk.uniform != "" {
		v.Line, v.CheckReason, v.Message = nil, chk.uniform, chk.cause
	}
	msg := t.beforeYearOne(v.Line)
	if msg == "" && c.left {
		if record := inputOf(win, res.Rows[i]); record != nil {
			msg = t.unmatchedKey(record)
		}
	}
	if msg != "" {
		return RowVerdict{Declined: true, Message: msg}
	}
	return v
}

// yearZero matches a time the export writes in the year 0000. Sent text of the
// same spelling matches too, in a column that also holds a DateTime64.
var yearZero = regexp.MustCompile(`"0000-(0[1-9]|1[0-2])-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z"`)

// beforeYearOne is why line, an accepted record's row, is declined when it
// holds a DateTime64 before the year 1 in UTC, else "": the row's text cannot
// pass such a time on unchanged. A column the role may not write is not named:
// its DEFAULT stored the time.
func (t *Table) beforeYearOne(line []byte) string {
	if !yearZero.Match(line) {
		return ""
	}
	var cells []json.RawMessage
	if err := json.Unmarshal(line, &cells); err != nil {
		return "the row is not one JSON array"
	}
	for _, c := range t.c.desc {
		i := slices.Index(t.WireColumns, c.Name)
		if i >= 0 && yearZero.Match(cells[i]) && slices.Contains(typeWords.FindAllString(c.Type, -1), "DateTime64") {
			return t.columnName(c.Name) + " holds a time before the year 1 in UTC, which cannot be stored"
		}
	}
	return ""
}

// columnName is name for a message, which does not name a column the role may
// not write: its DEFAULT filled it.
func (t *Table) columnName(name string) string {
	if !slices.Contains(t.writable(), name) {
		return "a column"
	}
	return fmt.Sprintf("column %q", name)
}

// callCode names a call error by its class, ClickHouse's code and chtypes'
// reason, without its message.
func callCode(err error) string {
	if e, ok := errors.AsType[unsentError](err); ok {
		return e.Error()
	}
	call, ok := chtypes.AsCallError(err)
	if !ok {
		return fmt.Sprintf("%T", err)
	}
	return strings.Join(strings.Fields(fmt.Sprintf("%T %s %s", err, call.ChName, call.Reason)), " ")
}

// declineCause names why chtypes did not answer for a body: its reason, the
// column where its text tells one, and the record, counted after the base
// records of earlier windows. Never the text: it can quote the table's
// definition. ExportDeclined is no cause here: for such a batch it only says
// that nothing was exported.
func (t *Table) declineCause(res chtypes.BatchResult, base int) string {
	cause := declineID(res.Outcome, res.Reason, res.ErrCode)
	if columns := t.declinedColumns(res.ErrMsg); len(columns) > 0 {
		cause += ", column " + strings.Join(columns, " or ")
	}
	switch {
	case res.RefusedAt == chtypes.RefusedAtRow && res.RefusedRow != nil:
		cause += fmt.Sprintf(", at record %d", base+int(*res.RefusedRow)+1) //nolint:gosec // an index into this window's records
	case res.RefusedAt != "":
		cause += ", for the body as a whole"
	}
	return cause
}

// declineID is a decline's reason in chtypes' catalog, else its code or outcome.
func declineID(outcome chtypes.Outcome, reason string, code int32) string {
	switch {
	case reason != "":
		return "reason " + reason
	case code > 0:
		return fmt.Sprintf("code %d", code)
	default:
		return "outcome " + string(outcome)
	}
}

// namedColumn and namedCall are what a decline's text says it is about: a
// column, or the function a column's expression calls, in lower case.
var (
	namedColumn = regexp.MustCompile("\\bcolumn ['\"`]?(\\w+)")
	namedCall   = regexp.MustCompile(`\bDEFAULT (\w+)\(`)
)

// declinedColumns is the columns a record of t may write that msg, a decline's
// text, is about, quoted.
func (t *Table) declinedColumns(msg string) []string {
	column, call := namedColumn.FindStringSubmatch(msg), namedCall.FindStringSubmatch(msg)
	var names []string
	for _, c := range t.c.desc {
		if slices.Contains(t.writable(), c.Name) && (column != nil && column[1] == c.Name ||
			column == nil && call != nil && strings.Contains(strings.ToLower(c.DefaultExpr), call[1]+"(")) {
			names = append(names, strconv.Quote(c.Name))
		}
	}
	return names
}

// skippedDecline declines a batch whose reader skipped any row or byte while
// recovering from an error: its verdicts may then not be the body's records,
// and a skipped row's span can cover several of them. parseSettings pins
// recovery off on every call, so it is a guard, not a path.
func skippedDecline(res chtypes.BatchResult) string {
	if res.RowsSkipped > 0 || len(res.Unconsumed) > 0 {
		return "chtypes skipped part of the body recovering from an error, so its verdicts may not match the records"
	}
	return ""
}

// checkFilter resolves the check clauses to the filter attached to the parse,
// or to the one answer every accepted record gets when no filter runs:
// ReasonFilter for a predicate render cannot express (it matches nothing, like
// the SQL path's `1 = 0`), ReasonDecline for one that will not compile.
func (t *Table) checkFilter(checks []Predicate) *checkState {
	if len(checks) == 0 {
		return &checkState{}
	}
	if t.comparesWhole(checks) {
		return &checkState{uniform: ReasonDecline, cause: "the check compares a JSON column, which no check may"}
	}
	expr, params, ok := t.render(checks)
	if !ok {
		return &checkState{uniform: ReasonFilter, cause: "the check names an unknown column or operator, or no value its column can hold"}
	}
	f, cause := t.filterFor(expr, params)
	if f == nil {
		return &checkState{uniform: ReasonDecline, cause: "the check will not compile: " + cause}
	}
	chk := &checkState{filter: f}
	stored := t.storedChecks(checks)
	if len(stored) == 0 {
		return chk
	}
	expr, params, _ = t.render(stored) // a part of what rendered above
	if chk.stored, cause = t.filterFor(expr, params); chk.stored == nil {
		return &checkState{uniform: ReasonDecline, cause: "the check will not compile: " + cause}
	}
	return chk
}

// leanDocs asks a batch for its verdicts and exported bytes only.
const leanDocs = chtypes.DocFlags(0)

// exportFrom is the one parse, with insert as its column list and insert options
// (insertOptions).
func exportFrom(schema *chtypes.Schema, format Format, body []byte, settings map[string]string, insert []chtypes.RowsOption, f *chtypes.Filter) (chtypes.BatchResult, error) {
	opts := append([]chtypes.RowsOption{
		chtypes.WithSettings(settings),
		chtypes.WithExport(chtypes.JSONCompactEachRow),
		chtypes.WithDocFlags(leanDocs),
	}, insert...)
	if f != nil {
		opts = append(opts, chtypes.WithRowFilter(f))
	}
	return schema.Rows(format, body, opts...)
}

// rowVerdict maps one chtypes RowResult: the outcome first, then the filter's
// verdict. A setting the library does not support declines the row through its
// Outcome (chtypes applies every promotion), and the batch's own list through
// batchSettingsDecline.
func rowVerdict(r chtypes.RowResult, line []byte, filtered bool) RowVerdict {
	line, _ = literalKeys(line, 0, nil, nil)
	switch r.Outcome {
	case chtypes.Accepted:
		if filtered {
			// A nil verdict is a row the filter never answered: it must not pass.
			if r.Verdict == nil {
				return RowVerdict{Accepted: true, CheckReason: ReasonDecline}
			}
			if ok, reason := verdictBool(*r.Verdict); !ok {
				v := RowVerdict{Accepted: true, CheckReason: reason}
				if r.VerdictCode != 0 || r.VerdictReason != "" {
					// VerdictErr quotes the claim or the record's value.
					v.Message = strings.TrimSpace(fmt.Sprintf("code %d %s", r.VerdictCode, r.VerdictReason))
				}
				return v
			}
		}
		if line == nil {
			return RowVerdict{Declined: true, Message: "accepted but no bytes were exported for this row"}
		}
		return RowVerdict{Accepted: true, Line: line}
	case chtypes.Unsupported, chtypes.AcceptedPoisoned:
		// AcceptedPoisoned holds a value no writer can honestly serialize, so
		// like Unsupported it yields no bytes and is not a data verdict.
		return declinedVerdict(r)
	case chtypes.Rejected, chtypes.Skipped:
		// Not in an accepted batch with recovery off: a refused row refuses the
		// batch. Should one appear, it is declined, never accepted.
		return declinedVerdict(r)
	default:
		return declinedVerdict(r)
	}
}

// batchSettingsDecline is the whole-body decline for settings the library
// refused at the batch level, "" when it names none.
func batchSettingsDecline(res chtypes.BatchResult) string {
	if len(res.UnsupportedSettings) == 0 {
		return ""
	}
	return "chtypes does not support setting(s) " + joinQuoted(res.UnsupportedSettings)
}

// refusal is a rejected batch's verdict, naming the first record the reader
// did not accept: the records before it parsed, so its index is the caller's.
func refusal(res chtypes.BatchResult) *Refusal {
	r := &Refusal{Code: int(res.ErrCode), Message: chconn.WithoutDefinitionText(int(res.ErrCode), res.ErrMsg)}
	for i, row := range res.Rows {
		if row.Outcome != chtypes.Accepted {
			r.Record = i + 1
			break
		}
	}
	return r
}

// ownNested is a refusal's message, withheld when it is a Nested group's
// sizes naming a column a record of t may not write: one of the two can be a
// sibling the record did not write (a DEFAULT or MATERIALIZED one). msg is
// ClickHouse's whole message.
func (t *Table) ownNested(r *Refusal, msg string) string {
	a, b, ok := chconn.NestedSizes(r.Code, msg)
	if !ok {
		return r.Message
	}
	cols := t.writable()
	if slices.Contains(cols, a) && slices.Contains(cols, b) {
		return r.Message
	}
	return chconn.DefinitionWithheld
}

// writable is the columns a record of t may write.
func (t *Table) writable() []string {
	if t.inputs != nil {
		return t.inputs
	}
	return t.WireColumns
}

// declinedVerdict reports an outcome that is not a verdict about the data.
func declinedVerdict(r chtypes.RowResult) RowVerdict {
	return RowVerdict{Declined: true, Message: declineID(r.Outcome, r.Reason, r.ErrCode)}
}

// span slices row i's exported line out of the payload, dropping the trailing
// newline the writer emits. Returns nil when the row contributed no bytes,
// including a row chtypes did not export (a nil span).
func span(res chtypes.BatchResult, i int) []byte {
	if i >= len(res.Spans) || res.Spans[i] == nil {
		return nil
	}
	s, n := res.Spans[i], uint64(len(res.Payload))
	if s.Len == 0 || s.Off > n || s.Len > n-s.Off {
		return nil
	}
	return bytes.TrimSuffix(res.Payload[s.Off:s.Off+s.Len], []byte("\n"))
}

func joinQuoted(names []string) string {
	var b bytes.Buffer
	for i, n := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('"')
		b.WriteString(n)
		b.WriteByte('"')
	}
	return b.String()
}
