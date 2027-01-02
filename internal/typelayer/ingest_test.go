package typelayer

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

func ingestTable(t *testing.T) *Table {
	t.Helper()
	eng := testEngine(t, eventsTable())
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	return tbl
}

// requireRefused asserts that ClickHouse refused the body whole, with code at
// the 1-based record (0: in no record), and that nothing was accepted.
func requireRefused(t *testing.T, batch Batch, code, record int) *Refusal {
	t.Helper()
	require.NotNil(t, batch.Refused, "the body must be refused whole, got %d verdicts", len(batch.Rows))
	assert.Equal(t, code, batch.Refused.Code, batch.Refused.Message)
	assert.Equal(t, record, batch.Refused.Record, batch.Refused.Message)
	assert.NotEmpty(t, batch.Refused.Message)
	assert.Empty(t, batch.Rows, "a refused body has no per-record verdicts")
	return batch.Refused
}

// TestIngest_AMalformedRecordRefusesTheBody pins the compile profile: with no
// error recovery, the first record ClickHouse cannot read refuses the whole
// body, as its INSERT does, with its own code and the record's index, and a
// clean body comes back record by record as the bytes the server would store.
func TestIngest_AMalformedRecordRefusesTheBody(t *testing.T) {
	tbl := ingestTable(t)
	good := func(id int) string {
		return `{"id":` + strconv.Itoa(id) + `,"name":"a","ts":"2026-01-15 10:30:00.000","tags":["x"],"score":null}`
	}
	unparseable := `{"id":"bad","name":"b","ts":"2026-01-15 10:30:00.000","tags":[],"score":1}`
	unknown := `{"id":3,"name":"c","ts":"2026-01-15 10:30:00.000","tags":[],"score":null,"extra":1}`

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(good(1)+"\n"+unparseable+"\n"+unknown+"\n"+good(4)+"\n"))
	require.NoError(t, err)
	requireRefused(t, batch, 27, 2) // ClickHouse's own CANNOT_PARSE_TEXT

	// input_format_skip_unknown_fields=0 makes an unknown field a refusal
	// instead of silent data loss.
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(good(1)+"\n"+good(2)+"\n"+unknown+"\n"))
	require.NoError(t, err)
	assert.Contains(t, requireRefused(t, batch, 117, 3).Message, "extra")

	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(good(1)+"\n"+good(2)+"\n"))
	require.NoError(t, err)
	require.Nil(t, batch.Refused)
	require.Empty(t, batch.Declined)
	require.Len(t, batch.Rows, 2)
	for i, r := range batch.Rows {
		require.True(t, r.Accepted, "record %d: %s", i+1, r.Message)
		assert.True(t, strings.HasPrefix(string(r.Line), "["+strconv.Itoa(i+1)+", "), string(r.Line))
	}
}

// TestIngest_AcceptedLineIsOneWireRow: the published line must be exactly one
// JSONCompactEachRow row with no trailing newline, with the MATERIALIZED column
// absent and the volatile DEFAULT already baked in.
func TestIngest_AcceptedLineIsOneWireRow(t *testing.T) {
	tbl := ingestTable(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":7,"name":"a","ts":"2026-01-15 10:30:00.000","tags":["x"],"score":null}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)

	line := string(batch.Rows[0].Line)
	assert.NotContains(t, line, "\n")
	assert.True(t, strings.HasPrefix(line, "["), line)
	assert.True(t, strings.HasSuffix(line, "]"), line)
	assert.Equal(t, len(tbl.WireColumns), strings.Count(line, ",")+1, "one cell per wire column: %s", line)
	// now() was substituted at parse time, so the worker inserts the bytes
	// verbatim and the server never re-evaluates the clock.
	assert.NotContains(t, line, "now()")
}

// TestIngest_OverflowIsStoredTruth, not the producer's spelling: 256 into a
// UInt8 wraps to 0, which is what the table will hold and therefore what the
// stream must show (#372's payload-vs-stored asymmetry, closed by construction).
func TestIngest_OverflowIsStoredTruth(t *testing.T) {
	tbl := ingestTable(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":256,"name":"a","ts":"2026-01-15 10:30:00.000","tags":[],"score":null}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.True(t, strings.HasPrefix(string(batch.Rows[0].Line), "[0,"), string(batch.Rows[0].Line))
}

// TestIngest_NoErrorRecovery: error recovery stays off even when a lower
// settings layer turns it on (here the compile profile), because every call
// pins it at the highest layer: the first record the reader cannot read
// refuses the body. The bodies are two on which recovery published a
// fragment of a record as a row. skippedDecline is the guard behind the pin.
func TestIngest_NoErrorRecovery(t *testing.T) {
	for _, k := range []string{"input_format_allow_errors_ratio", "input_format_allow_errors_num"} {
		assert.NotContains(t, compileSettings, k)
	}

	const ratio = "input_format_allow_errors_ratio"
	prev, had := compileSettings[ratio]
	compileSettings[ratio] = "1"
	t.Cleanup(func() {
		if had {
			compileSettings[ratio] = prev
		} else {
			delete(compileSettings, ratio)
		}
	})
	const u = "01234567-89ab-cdef-0123-456789abcdef"
	eng := testEngine(t, &discovery.TableSchema{Name: "pings", Columns: []discovery.Column{
		{Name: "id", Type: "UUID", Position: 1},
		{Name: "page", Type: "String", Position: 2},
		{Name: "n", Type: "UInt8", Position: 3},
	}})
	tbl, err := eng.Table(tenant.Default, "pings")
	require.NoError(t, err)
	defer tbl.Release()

	for _, body := range []string{
		"x,\"/rA\nzz\",1\n" + u + ",\"/rB\n" + u + ",zz\",2\n",
		"x,/r" + strings.Repeat("A", 25) + ",1\n" + u + ",/rB,2\n" + u[:35] + "z,\"/rC\n" + u + ",zz\",3\n",
	} {
		batch, err := tbl.Ingest(FormatCSV, []byte(body))
		require.NoError(t, err)
		require.NotNil(t, batch.Refused, "the call's pin wins over the compile profile's recovery")
		assert.Empty(t, batch.Rows, "a refused body publishes nothing")
	}

	assert.Empty(t, skippedDecline(chtypes.BatchResult{}))
	assert.Contains(t, skippedDecline(chtypes.BatchResult{RowsSkipped: 1}), "recovering from an error",
		"a skipped row declines the body even with nothing unconsumed: its span can cover several records")
	assert.Contains(t, skippedDecline(chtypes.BatchResult{Unconsumed: []chtypes.Span{{}}}), "recovering from an error")
}

// TestDeclineCause: a body chtypes did not answer for is described by the
// reason, the column a record may supply and the record, never by its text or by
// ExportDeclined, which for such a batch only says nothing was exported.
func TestDeclineCause(t *testing.T) {
	t.Parallel()
	row := uint64(2)
	tbl := &Table{WireColumns: []string{"id", "who", "d", "v"}, inputs: []string{"id", "who", "d"}, c: &compiled{desc: []chtypes.Column{
		{Name: "id"},
		{Name: "who", DefaultExpr: "concat('constvalue', currentUser())"},
		{Name: "d", DefaultExpr: "upper(who)"},
		{Name: "v", DefaultExpr: "hostName()"},
		{Name: "m", DefaultExpr: "rand()"},
	}}}
	for _, tt := range []struct {
		msg, want string
	}{
		{"DEFAULT currentuser() is non-deterministic: 'constvalue'", `reason r, column "who", at record 4099`},
		{"its DEFAULT reads column who, whose DEFAULT is refused (DEFAULT currentuser() …)", `reason r, column "who", at record 4099`},
		{"DEFAULT hostname() is the server's", "reason r, at record 4099"}, // v: not the role's
		{"DEFAULT rand() draws", "reason r, at record 4099"},               // m: computed
		{"column constvalue is odd", "reason r, at record 4099"},
	} {
		assert.Equal(t, tt.want, tbl.declineCause(chtypes.BatchResult{
			Outcome: chtypes.Unsupported, ErrCode: -2, ErrMsg: tt.msg, Reason: "r", RefusedAt: chtypes.RefusedAtRow, RefusedRow: &row,
			ExportDeclined: "only a fully accepted batch exports bytes",
		}, 4096), tt.msg)
	}
	assert.Equal(t, "outcome unsupported, for the body as a whole",
		tbl.declineCause(chtypes.BatchResult{Outcome: chtypes.Unsupported, ErrCode: -2, RefusedAt: chtypes.RefusedAtCall}, 0))
	assert.Equal(t, "code 6", declineID(chtypes.Rejected, "", 6))
}

// TestOnlyAcceptedIsAccepted: every other outcome, one this build does not know
// included, publishes nothing, whether it is the batch's or one row's.
func TestOnlyAcceptedIsAccepted(t *testing.T) {
	t.Parallel()
	line := []byte(`[1]`)
	tbl := &Table{WireColumns: []string{"id"}, c: &compiled{source: &sourceColumns{}}}
	batch := func(whole, row chtypes.Outcome) Batch {
		res := chtypes.BatchResult{
			Outcome: whole, Rows: []chtypes.RowResult{{Outcome: row}}, ExportColumns: tbl.WireColumns,
			Payload: line, Spans: []*chtypes.Span{{Len: uint64(len(line))}},
		}
		return tbl.batch(&cursor{format: FormatJSONEachRow}, line, res, &checkState{}, 1)
	}
	require.True(t, batch(chtypes.Accepted, chtypes.Accepted).Rows[0].Accepted)
	for _, outcome := range []chtypes.Outcome{
		chtypes.AcceptedPoisoned, chtypes.Rejected, chtypes.Skipped, chtypes.Unsupported, "unknown(9)", "",
	} {
		t.Run(string(outcome), func(t *testing.T) {
			t.Parallel()
			whole := batch(outcome, chtypes.Accepted)
			assert.NotEmpty(t, whole.Declined, "the batch's outcome")
			assert.Empty(t, whole.Rows)
			row := batch(chtypes.Accepted, outcome).Rows[0]
			assert.False(t, row.Accepted, "a row's outcome")
			assert.True(t, row.Declined)
			assert.Nil(t, row.Line)
		})
	}
}

// TestIngest_ComputedColumnsAreRefused: a record naming a MATERIALIZED or
// ALIAS column refuses the body with ClickHouse's own 117 — no WaveHouse-side
// guard needed. An EPHEMERAL column is the one non-stored kind a record may
// name: its value feeds the DEFAULT over it and is never exported.
func TestIngest_ComputedColumnsAreRefused(t *testing.T) {
	schema := &discovery.TableSchema{
		Name: "computed",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "e", Type: "UInt8", DefaultKind: "EPHEMERAL", HasDefault: true, Position: 2},
			{Name: "d", Type: "UInt8", DefaultKind: "DEFAULT", DefaultExpression: "e + 1", HasDefault: true, Position: 3},
			{Name: "a", Type: "UInt8", DefaultKind: "ALIAS", DefaultExpression: "id + 2", HasDefault: true, Position: 4},
			{Name: "m", Type: "UInt32", DefaultKind: "MATERIALIZED", DefaultExpression: "id * 2", HasDefault: true, Position: 5},
		},
	}
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "computed")
	require.NoError(t, err)
	defer tbl.Release()

	assert.Equal(t, []string{"id", "d"}, tbl.WireColumns)

	body := strings.Join([]string{
		`{"id":1}`,
		`{"id":2,"e":5}`,
		`{"id":4,"d":7}`,
	}, "\n") + "\n"
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(body))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 3)

	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.Equal(t, "[1, 1]", string(batch.Rows[0].Line), "an absent EPHEMERAL takes its own default")
	require.True(t, batch.Rows[1].Accepted, batch.Rows[1].Message)
	assert.Equal(t, "[2, 6]", string(batch.Rows[1].Line), "the EPHEMERAL value feeds the DEFAULT and is not exported")
	require.True(t, batch.Rows[2].Accepted, batch.Rows[2].Message)
	// ClickHouse's writer separates cells with ", " — the worker inserts these
	// bytes verbatim, so nothing may re-render them.
	assert.Equal(t, "[4, 7]", string(batch.Rows[2].Line))

	for col, rec := range map[string]string{"a": `{"id":3,"a":9}`, "m": `{"id":5,"m":1}`} {
		batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1}`+"\n"+rec+"\n"))
		require.NoError(t, err)
		assert.Contains(t, requireRefused(t, batch, 117, 2).Message, col)
	}
}

// TestIngest_EphemeralInputFollowsTheFormat: the formats that name their
// columns accept an EPHEMERAL one; positional CSV/TSV map their fields to the
// wire columns, so an ephemeral slot is not one of them.
func TestIngest_EphemeralInputFollowsTheFormat(t *testing.T) {
	schema := &discovery.TableSchema{
		Name: "eph",
		Columns: []discovery.Column{
			{Name: "page", Type: "String", Position: 1},
			{Name: "ip", Type: "String", DefaultKind: "EPHEMERAL", DefaultExpression: "''", HasDefault: true, Position: 2},
			{Name: "ip_len", Type: "UInt64", DefaultKind: "DEFAULT", DefaultExpression: "length(ip)", HasDefault: true, Position: 3},
		},
	}
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "eph")
	require.NoError(t, err)
	defer tbl.Release()
	require.Equal(t, []string{"page", "ip_len"}, tbl.WireColumns)

	for _, tc := range []struct {
		name   string
		format Format
		body   string
		want   string
	}{
		{"JSONEachRow", FormatJSONEachRow, `{"page":"/a","ip":"1.2.3.4"}` + "\n", `["/a", 7]`},
		{"CSVWithNames", FormatCSVWithNames, "page,ip\n/a,1.2.3.4\n", `["/a", 7]`},
		{"TSVWithNames", FormatTSVWithNames, "ip\tpage\n1.2.3.4\t/a\n", `["/a", 7]`},
		{"CSV is the wire columns", FormatCSV, "/a,3\n", `["/a", 3]`},
		{"TSV is the wire columns", FormatTSV, "/a\t3\n", `["/a", 3]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch, err := tbl.Ingest(tc.format, []byte(tc.body))
			require.NoError(t, err)
			require.Nil(t, batch.Refused)
			require.Len(t, batch.Rows, 1)
			require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
			assert.Equal(t, tc.want, string(batch.Rows[0].Line))
		})
	}

	// A positional body has no slot for the ephemeral column: a third field is
	// an error, not ip.
	batch, err := tbl.IngestWith(FormatCSV, IngestOptions{StrictPositional: true}, []byte("/a,1.2.3.4,7\n"))
	require.NoError(t, err)
	require.NotNil(t, batch.Refused)
	assert.Equal(t, 1, batch.Refused.Record)
	assert.Empty(t, batch.Rows)
}

// TestIngest_EphemeralAServerExpressionReadsIsRefused: the server computes a
// MATERIALIZED column itself from the inserted row, which never carries an
// ephemeral value, so an EPHEMERAL column one reads would be silently ignored
// there — even though a DEFAULT reads it too. It is refused instead (117),
// while another EPHEMERAL column of the same table that only a DEFAULT reads
// is accepted.
func TestIngest_EphemeralAServerExpressionReadsIsRefused(t *testing.T) {
	schema := &discovery.TableSchema{
		Name: "eph",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "e", Type: "UInt8", DefaultKind: "EPHEMERAL", HasDefault: true, Position: 2},
			{Name: "m", Type: "UInt16", DefaultKind: "MATERIALIZED", DefaultExpression: "e * 2", HasDefault: true, Position: 3},
			{Name: "de", Type: "UInt16", DefaultKind: "DEFAULT", DefaultExpression: "e + 1", HasDefault: true, Position: 4},
			{Name: "f", Type: "UInt8", DefaultKind: "EPHEMERAL", HasDefault: true, Position: 5},
			{Name: "d", Type: "UInt16", DefaultKind: "DEFAULT", DefaultExpression: "f + 1", HasDefault: true, Position: 6},
			{Name: "md", Type: "UInt16", DefaultKind: "MATERIALIZED", DefaultExpression: "d * 2", HasDefault: true, Position: 7},
		},
	}
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "eph")
	require.NoError(t, err)
	defer tbl.Release()

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1,"e":5}`+"\n"))
	require.NoError(t, err)
	assert.Contains(t, requireRefused(t, batch, 117, 1).Message, "e", "e feeds a MATERIALIZED column the server computes without it")
	// md reads d, which travels on the wire already computed from f, so the
	// server's md agrees with this one: f is accepted.
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(`{"id":2,"f":5}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.Equal(t, "[2, 1, 6]", string(batch.Rows[0].Line))
}

// TestInsertSettings_AreAllSupported: every setting typelayer passes must be one
// chtypes understands. An unsupported one turns a real verdict into a decline,
// which is a silent availability regression on the ingest path.
func TestInsertSettings_AreAllSupported(t *testing.T) {
	tbl := ingestTable(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1,"name":"a","ts":"2026-01-15 10:30:00.000","tags":[],"score":null}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.False(t, batch.Rows[0].Declined, "InsertSettings must not contain a setting chtypes rejects: %s", batch.Rows[0].Message)
	assert.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
}

// TestInsertSettings_NullAsDefaultApplies: the worker pins it on the real
// INSERT, so chtypes has to see the same rule — an explicit null in a
// non-nullable column becomes the type's default rather than a rejection.
func TestInsertSettings_NullAsDefaultApplies(t *testing.T) {
	tbl := ingestTable(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":null,"name":"a","ts":"2026-01-15 10:30:00.000","tags":[],"score":null}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	assert.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.True(t, strings.HasPrefix(string(batch.Rows[0].Line), "[0,"), string(batch.Rows[0].Line))
}

// TestInsertSettings_BestEffortDateTime: without the worker's own
// date_time_input_format pin, chtypes would reject an RFC3339 value the real
// server accepts — a manufactured over-reject.
func TestInsertSettings_BestEffortDateTime(t *testing.T) {
	tbl := ingestTable(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1,"name":"a","ts":"2026-01-15T10:30:00Z","tags":[],"score":null}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	assert.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
}

// TestIngest_DateTimeExportsAsRFC3339UTC: the exported row — what is published
// to the stream and inserted by the worker — spells every DateTime as RFC 3339
// in UTC at the column's scale, whatever the input spelling or the column's
// zone, as the query paths render it; Date and Date32 keep their own form.
func TestIngest_DateTimeExportsAsRFC3339UTC(t *testing.T) {
	eng := testEngine(t, &discovery.TableSchema{Name: "times", Columns: []discovery.Column{
		{Name: "dt", Type: "DateTime", Position: 1},
		{Name: "dt3", Type: "DateTime64(3)", Position: 2},
		{Name: "dt6", Type: "DateTime64(6)", Position: 3},
		{Name: "dtz", Type: "DateTime('Asia/Tokyo')", Position: 4},
		{Name: "dt3z", Type: "DateTime64(3, 'America/New_York')", Position: 5},
		{Name: "d", Type: "Date", Position: 6},
		{Name: "d32", Type: "Date32", Position: 7},
	}})
	tbl, err := eng.Table(tenant.Default, "times")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"dt":"2026-03-24 12:00:00","dt3":"2026-03-24T14:00:00+02:00",`+
		`"dt6":"2026-03-24 12:00:00.123456","dtz":"2026-03-24 21:00:00","dt3z":"2026-03-24 08:00:00.12",`+
		`"d":"2026-03-24","d32":"1960-01-02"}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.Equal(t, `["2026-03-24T12:00:00Z", "2026-03-24T12:00:00.000Z", "2026-03-24T12:00:00.123456Z", `+
		`"2026-03-24T12:00:00Z", "2026-03-24T12:00:00.120Z", "2026-03-24", "1960-01-02"]`, string(batch.Rows[0].Line))
}

// TestIngest_ForwardSlashExportsUnescaped: the exported row leaves `/` as is
// wherever the writer puts a string — a value, an array element, a map key, a
// named tuple's field name — where the writer's default is `\/`, as the query
// paths render it. An insert check on the same parse changes nothing.
func TestIngest_ForwardSlashExportsUnescaped(t *testing.T) {
	eng := testEngine(t, &discovery.TableSchema{Name: "paths", Columns: []discovery.Column{
		{Name: "s", Type: "String", Position: 1},
		{Name: "lc", Type: "LowCardinality(String)", Position: 2},
		{Name: "arr", Type: "Array(String)", Position: 3},
		{Name: "m", Type: "Map(String, String)", Position: 4},
		{Name: "t", Type: "Tuple(`n/m` String)", Position: 5},
	}})
	tbl, err := eng.Table(tenant.Default, "paths")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)

	body := []byte(`{"s":"/home","lc":"a/b","arr":["c/d"],"m":{"k/1":"v/2"},"t":{"n/m":"x/y"}}` + "\n")
	const want = `["/home", "a/b", ["c/d"], {"k/1":"v/2"}, {"n/m":"x/y"}]`
	for name, checks := range map[string][]Predicate{
		"no checks":  nil,
		"with check": {{Column: "s", Op: "=", Values: []string{"/home"}}},
	} {
		batch, err := tbl.Ingest(FormatJSONEachRow, body, checks...)
		require.NoError(t, err, name)
		require.Len(t, batch.Rows, 1, name)
		require.True(t, batch.Rows[0].Accepted, "%s: %s", name, batch.Rows[0].Message)
		require.Empty(t, batch.Rows[0].CheckReason, name)
		assert.Equal(t, want, string(batch.Rows[0].Line), name)
	}
}

// TestIngest_NaNAndInfinityExportAsStrings: the export spells a Float NaN or
// infinity as a JSON string, the spelling the worker's INSERT stores as that
// value (a null would store the column's default), and /v1/query renders the
// same strings. The export reads output_format_json_quote_denormals, whose
// default renders null, so parseSettings pins it on.
func TestIngest_NaNAndInfinityExportAsStrings(t *testing.T) {
	eng := testEngine(t, &discovery.TableSchema{Name: "floats", Columns: []discovery.Column{
		{Name: "f", Type: "Float64", Position: 1},
		{Name: "g", Type: "Nullable(Float32)", Position: 2},
		{Name: "h", Type: "Float32", Position: 3},
		{Name: "i", Type: "Nullable(Float64)", Position: 4},
	}})
	tbl, err := eng.Table(tenant.Default, "floats")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(
		`{"f":"nan","g":"inf","h":"-inf","i":"nan"}`+"\n"+
			`{"f":"-inf","g":null,"h":"nan","i":"inf"}`+"\n"+
			`{"f":"inf","g":"-inf","h":"inf","i":"-inf"}`+"\n"))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 3)
	for _, r := range batch.Rows {
		require.True(t, r.Accepted, r.Message)
	}
	assert.Equal(t, `["nan", "inf", "-inf", "nan"]`, string(batch.Rows[0].Line))
	assert.Equal(t, `["-inf", null, "nan", "inf"]`, string(batch.Rows[1].Line))
	assert.Equal(t, `["inf", "-inf", "inf", "-inf"]`, string(batch.Rows[2].Line))
}

func TestInsertSettings_ReturnsAFreshMap(t *testing.T) {
	t.Parallel()
	a := InsertSettings()
	a["wait_for_async_insert"] = "1"
	assert.NotContains(t, InsertSettings(), "wait_for_async_insert")
	assert.Equal(t, map[string]string{
		"allow_simdjson": "1",
		"allow_special_bool_values_inside_variant": "0",
		"async_insert":                "0",
		"date_time_input_format":      "best_effort",
		"date_time_output_format":     "simple",
		"date_time_overflow_behavior": "ignore",
		"input_format_json_defaults_for_missing_elements_in_named_tuple":         "1",
		"input_format_json_ignore_unknown_keys_in_named_tuple":                   "1",
		"input_format_json_empty_as_default":                                     "0",
		"input_format_json_infer_array_of_dynamic_from_array_of_different_types": "1",
		"input_format_json_infer_incomplete_types_as_strings":                    "1",
		"input_format_json_map_as_array_of_tuples":                               "0",
		"input_format_json_max_depth":                                            "1000",
		"input_format_json_named_tuples_as_objects":                              "1",
		"input_format_json_read_arrays_as_strings":                               "1",
		"input_format_json_read_bools_as_numbers":                                "1",
		"input_format_json_read_bools_as_strings":                                "1",
		"input_format_json_read_numbers_as_strings":                              "1",
		"input_format_json_read_objects_as_strings":                              "1",
		"input_format_json_try_infer_numbers_from_strings":                       "0",
		"input_format_null_as_default":                                           "1",
		"min_insert_block_size_rows":                                             "1048449",
		"min_insert_block_size_bytes":                                            "268402944",
		"input_format_try_infer_dates":                                           "1",
		"input_format_try_infer_datetimes":                                       "1",
		"input_format_try_infer_datetimes_only_datetime64":                       "0",
		"input_format_try_infer_integers":                                        "1",
		"input_format_try_infer_variants":                                        "0",
		"output_format_json_escape_forward_slashes":                              "1",
		"output_format_json_quote_denormals":                                     "0",
		"schema_inference_make_columns_nullable":                                 "3",
		"schema_inference_make_json_columns_nullable":                            "0",
		"type_json_allow_duplicated_key_with_literal_and_nested_object":          "1",
	}, InsertSettings())
}

// TestIngest_CountIsChtypesOwn: blank lines and pretty-printed framing are
// not records. chtypes' per-record answer is the record count; nothing is
// padded on top of it.
func TestIngest_CountIsChtypesOwn(t *testing.T) {
	tbl := ingestTable(t)

	ndjson := "{\"id\":1,\"name\":\"a\",\"ts\":\"2026-01-15 10:30:00.000\",\"tags\":[],\"score\":null}\n\n" +
		"{\"id\":2,\"name\":\"b\",\"ts\":\"2026-01-15 10:30:00.000\",\"tags\":[],\"score\":null}\n"
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(ndjson))
	require.NoError(t, err)
	require.Empty(t, batch.Declined)
	require.Len(t, batch.Rows, 2, "a blank line is not a record")
	assert.True(t, batch.Rows[0].Accepted)
	assert.True(t, batch.Rows[1].Accepted)

	pretty := "{\n  \"id\": 3,\n  \"name\": \"c\",\n  \"ts\": \"2026-01-15 10:30:00.000\",\n  \"tags\": [],\n  \"score\": null\n}\n"
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(pretty))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1, "a pretty-printed object is one record, not one per line")
	assert.True(t, batch.Rows[0].Accepted)
}

// gatedTable has one column of each type ClickHouse refuses to create unless a
// type gate is set. Such a table exists on a server only because its CREATE
// passed the gate there.
func gatedTable() *discovery.TableSchema {
	return &discovery.TableSchema{
		Name: "gated",
		Columns: []discovery.Column{
			{Name: "c", Type: "LowCardinality(UInt64)", Position: 1},
			{Name: "fs", Type: "FixedString(300)", Position: 2},
			{Name: "v", Type: "Variant(UInt32, Int64)", Position: 3},
			{Name: "nt", Type: "Nullable(Tuple(a UInt8))", Position: 4},
		},
	}
}

// TestIngest_TypeGatedColumnsInsertAndFilter: a table is compiled as the
// server loads one it holds (PostureLoad), so a LowCardinality(UInt64), a
// FixedString wider than 256, a Variant of similar types or a
// Nullable(Tuple(...)) accepts its records and answers its filters with no
// gate set. The control compiles the same declarations as a CREATE with no
// gates: it is declined naming the gate, or, on earlier builds, every record is
// refused (455 and 44), which is what such a table got before. The v1 26.8
// artifact accepts FixedString(300) as a CREATE too, so it has no control.
func TestIngest_TypeGatedColumnsInsertAndFilter(t *testing.T) {
	eng := testEngine(t, gatedTable())
	tbl, err := eng.Table(tenant.Default, "gated")
	require.NoError(t, err)
	defer tbl.Release()

	body := []byte(`{"c":5,"fs":"a","v":1}` + "\n" + `{"c":7,"fs":"b","v":2}` + "\n")
	batch, err := tbl.Ingest(FormatJSONEachRow, body)
	require.NoError(t, err)
	require.Len(t, batch.Rows, 2)
	for i, r := range batch.Rows {
		assert.True(t, r.Accepted, "record %d: %s", i, r.Message)
	}

	nullable := []byte(`{"c":1,"fs":"x","v":1,"nt":null}` + "\n" + `{"c":1,"fs":"x","v":1,"nt":{"a":3}}` + "\n")
	batch, err = tbl.Ingest(FormatJSONEachRow, nullable)
	require.NoError(t, err)
	require.Len(t, batch.Rows, 2)
	for i, r := range batch.Rows {
		assert.True(t, r.Accepted, "Nullable(Tuple) record %d: %s", i, r.Message)
	}

	isFive := Predicate{Column: "c", Op: "=", Values: []string{"5"}}
	batch, err = tbl.Ingest(FormatJSONEachRow, body, isFive)
	require.NoError(t, err)
	assert.Equal(t, []string{"", ReasonFilter}, checkReasons(t, batch), "the insert check answers t, f")

	stored, err := tbl.Ingest(FormatJSONEachRow, body)
	require.NoError(t, err)
	for i, want := range []bool{true, false} {
		row, err := tbl.ParseRow(tbl.WireColumns, stored.Rows[i].Line)
		require.NoError(t, err)
		visible, reason := row.VisibleWithReason([]Predicate{isFive})
		row.Close()
		assert.Equal(t, want, visible, "stored row %d: %s", i, reason)
	}

	lib := boundLib(eng, tenant.Default)
	for _, ts := range gatedTable().Columns {
		if ts.Name == "fs" {
			continue
		}
		stmt, err := createTable(lib, []colDecl{{Name: ts.Name, Type: ts.Type}})
		require.NoError(t, err)
		ungated, err := lib.CompileTable(stmt, chtypes.WithSettings(map[string]string{
			"input_format_skip_unknown_fields": "0",
		}))
		var se *chtypes.SchemaError
		if errors.As(err, &se) {
			// Refused at the compile rather than per record: still the gate.
			assert.Contains(t, []int32{44, 455}, se.ChCode, "%s without the gates: %s", ts.Type, se.Message)
			continue
		}
		var ue *chtypes.UnsupportedError
		if errors.As(err, &ue) {
			assert.Contains(t, ue.Message, "allow_", "%s without the gates is declined naming the gate", ts.Type)
			continue
		}
		require.NoError(t, err, ts.Type)
		res, err := ungated.Rows(FormatJSONEachRow, []byte(`{"`+ts.Name+`":5}`+"\n"), chtypes.WithSettings(InsertSettings()))
		_ = ungated.Close()
		require.NoError(t, err, ts.Type)
		assert.NotEqual(t, chtypes.Accepted, res.Outcome, "%s without the gates", ts.Type)
		code := res.ErrCode
		if len(res.Rows) > 0 && code == 0 {
			code = res.Rows[0].ErrCode
		}
		assert.Contains(t, []int32{44, 455}, code, "%s without the gates: %s", ts.Type, res.ErrMsg)
	}
}

// TestIngest_EphemeralNoDefaultReadsStaysUnlisted: an EPHEMERAL column is
// listed only when a DEFAULT reads it. Listing one nothing reads makes the
// artifact reject, with no code, every record that omits it in a table that
// computes any column, so it stays refused (117) — its value would change
// nothing — and records omitting the listed ones are accepted.
func TestIngest_EphemeralNoDefaultReadsStaysUnlisted(t *testing.T) {
	schema := &discovery.TableSchema{
		Name: "eph",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "e1", Type: "UInt8", DefaultKind: "EPHEMERAL", HasDefault: true, Position: 2},
			{Name: "e2", Type: "String", DefaultKind: "EPHEMERAL", DefaultExpression: "'zz'", HasDefault: true, Position: 3},
			{Name: "unread", Type: "String", DefaultKind: "EPHEMERAL", DefaultExpression: "''", HasDefault: true, Position: 4},
			{Name: "d1", Type: "UInt16", DefaultKind: "DEFAULT", DefaultExpression: "e1 + 1", HasDefault: true, Position: 5},
			{Name: "d2", Type: "UInt64", DefaultKind: "DEFAULT", DefaultExpression: "length(e2)", HasDefault: true, Position: 6},
			{Name: "m", Type: "UInt64", DefaultKind: "MATERIALIZED", DefaultExpression: "id * 2", HasDefault: true, Position: 7},
		},
	}
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "eph")
	require.NoError(t, err)
	defer tbl.Release()
	require.Equal(t, []string{"id", "d1", "d2"}, tbl.WireColumns)

	body := strings.Join([]string{
		`{"id":1}`,
		`{"id":2,"e1":5}`,
		`{"id":3,"e2":"abc"}`,
		`{"id":4,"e1":5,"e2":"abc"}`,
	}, "\n") + "\n"
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(body))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 4)
	for i, want := range []string{"[1, 1, 2]", "[2, 6, 2]", "[3, 1, 3]", "[4, 6, 3]"} {
		require.True(t, batch.Rows[i].Accepted, "record %d: %s", i+1, batch.Rows[i].Message)
		assert.Equal(t, want, string(batch.Rows[i].Line), "record %d", i+1)
	}
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(body+`{"id":5,"unread":"x"}`+"\n"))
	require.NoError(t, err)
	assert.Contains(t, requireRefused(t, batch, 117, 5).Message, "unread")

	// A header that leaves a listed EPHEMERAL column out is the same omission.
	batch, err = tbl.Ingest(FormatCSVWithNames, []byte("id,e1\n6,5\n"))
	require.NoError(t, err)
	require.Nil(t, batch.Refused)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	assert.Equal(t, "[6, 6, 2]", string(batch.Rows[0].Line))
}

func TestBatchSettingsDecline(t *testing.T) {
	assert.Empty(t, batchSettingsDecline(chtypes.BatchResult{}))
	got := batchSettingsDecline(chtypes.BatchResult{UnsupportedSettings: []string{"a", "b"}})
	assert.Contains(t, got, "a")
	assert.Contains(t, got, "b")
}

// TestIngest_NestedColumnsCompileAsTheServerStoresThem: a table created with
// flatten_nested=0 arrives from system.columns as one `n Nested(...)` column
// (measured on 26.8.15.10), and the server stores `{"n":[{"a":1,"b":"x"}]}`.
// It must compile as that one column, not as `n.a`/`n.b`, or a record the
// server takes is refused and one naming `n.a` is accepted and then refused at
// INSERT. A flattened table arrives as the Arrays and keeps them.
func TestIngest_NestedColumnsCompileAsTheServerStoresThem(t *testing.T) {
	unflattened := &discovery.TableSchema{Name: "unflat", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "n", Type: "Nested(a UInt8, b String)", Position: 2},
	}}
	flattened := &discovery.TableSchema{Name: "flat", Columns: []discovery.Column{
		{Name: "id", Type: "UInt32", Position: 1},
		{Name: "n.a", Type: "Array(UInt8)", Position: 2},
		{Name: "n.b", Type: "Array(String)", Position: 3},
	}}
	eng := testEngine(t, unflattened, flattened)

	tbl, err := eng.Table(tenant.Default, "unflat")
	require.NoError(t, err)
	defer tbl.Release()
	assert.Equal(t, []string{"id", "n"}, tbl.WireColumns)
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1,"n":[{"a":1,"b":"x"}]}`+"\n"))
	require.NoError(t, err)
	require.Nil(t, batch.Refused)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(`{"id":2,"n.a":[1],"n.b":["x"]}`+"\n"))
	require.NoError(t, err)
	assert.Contains(t, requireRefused(t, batch, 117, 1).Message, "n.a")

	flat, err := eng.Table(tenant.Default, "flat")
	require.NoError(t, err)
	defer flat.Release()
	assert.Equal(t, []string{"id", "n.a", "n.b"}, flat.WireColumns)
	batch, err = flat.Ingest(FormatJSONEachRow, []byte(`{"id":3,"n.a":[1],"n.b":["x"]}`+"\n"))
	require.NoError(t, err)
	require.Nil(t, batch.Refused)
	require.Len(t, batch.Rows, 1)
	require.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
}

// TestIngest_TimeBeforeYearOneIsDeclined: a DateTime64 the INSERT would not
// store as the same time is declined, that record alone, and the first one it
// would, and the same text in any other type, are not.
func TestIngest_TimeBeforeYearOneIsDeclined(t *testing.T) {
	t.Parallel()
	const before, first = `"0001-01-01T00:00:00+09:00"`, `"0001-01-01T00:00:00Z"`
	eng := testEngine(t, &discovery.TableSchema{Name: "times", Columns: []discovery.Column{
		{Name: "s", Type: "String", Position: 1},
		{Name: "at", Type: "Nullable(DateTime64(3))", Position: 2},
		{Name: "tokyo", Type: "DateTime64(0, 'Asia/Tokyo')", Position: 3},
		{Name: "list", Type: "Array(DateTime64(3))", Position: 4},
		{Name: "pair", Type: "Tuple(String, DateTime64(3))", Position: 5},
		{Name: "keys", Type: "Map(DateTime64(3), UInt8)", Position: 6},
		{Name: "any", Type: "Dynamic", Position: 7},
		{Name: "doc", Type: "JSON(at DateTime64(3))", Position: 8},
		{Name: "seen", Type: "DateTime64(3)", Position: 9, HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "parseDateTime64BestEffortOrZero(s)"},
	}})
	tbl, err := eng.Table(tenant.Default, "times")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	for _, tc := range []struct{ record, column string }{
		{`{"at":` + first + `,"list":[` + first + `],"keys":{` + first + `:1}}`, ""},
		{`{"s":"0000-12-31T15:00:00Z","any":"0000-12-31T15:00:00Z"}`, ""},
		{`{"doc":{"at":` + first + `,"old":"0000-00-00T00:00:00"},"pair":["0000-00-00T00:00:00Z",` + first + `]}`, ""},
		{`{"doc":{"at":` + before + `}}`, "doc"},
		{`{"at":` + before + `}`, "at"},
		{`{"at":-62135630000}`, "at"},
		{`{"tokyo":"0001-01-01 00:00:00"}`, "tokyo"},
		{`{"list":[` + first + `,` + before + `]}`, "list"},
		{`{"pair":["a",` + before + `]}`, "pair"},
		{`{"keys":{` + before + `:1}}`, "keys"},
	} {
		b, err := tbl.Ingest(FormatJSONEachRow, []byte(tc.record+"\n"+`{"s":"other"}`))
		require.NoError(t, err)
		require.Len(t, b.Rows, 2, "%+v", b)
		assert.True(t, b.Rows[1].Accepted, tc.record)
		if tc.column == "" {
			assert.True(t, b.Rows[0].Accepted, "%s: %+v", tc.record, b.Rows[0])
			continue
		}
		assert.Equal(t, RowVerdict{Declined: true, Message: `column "` + tc.column + `" holds a time before the year 1 in UTC, which cannot be stored`}, b.Rows[0], tc.record)
	}

	b, err := eng.IngestRole(t.Context(), tenant.Default, "times", RoleShape{Columns: []string{"s"}}, FormatJSONEachRow, IngestOptions{}, []byte(`{"s":`+before+`}`))
	require.NoError(t, err)
	require.Len(t, b.Rows, 1, "%+v", b)
	assert.Equal(t, RowVerdict{Declined: true, Message: "a column holds a time before the year 1 in UTC, which cannot be stored"}, b.Rows[0], "a column the role may not write is not named")
}
