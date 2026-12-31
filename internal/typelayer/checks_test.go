package typelayer

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

func checksTable() *discovery.TableSchema {
	return &discovery.TableSchema{
		Name: "checks",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "tenant", Type: "String", Position: 2},
			{Name: "kind", Type: "String", Position: 3},
		},
	}
}

// checksBody is four records whose verdicts under the cases below were
// measured on the 26.6 and 26.8 artifacts.
const checksBody = `{"id":1,"tenant":"acme","kind":"a"}` + "\n" +
	`{"id":2,"tenant":"acme","kind":"a"}` + "\n" +
	`{"id":3,"tenant":"evil","kind":"a"}` + "\n" +
	`{"id":4,"tenant":"acme","kind":"z"}` + "\n"

func checksHandle(t *testing.T) *Table {
	t.Helper()
	eng := testEngine(t, checksTable())
	tbl, err := eng.Table(tenant.Default, "checks")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	return tbl
}

// checkReasons is each record's CheckReason, after asserting every record
// parsed and that exactly the admitted ones carry exported bytes.
func checkReasons(t *testing.T, b Batch) []string {
	t.Helper()
	out := make([]string, len(b.Rows))
	for i, r := range b.Rows {
		require.True(t, r.Accepted, "record %d: %s", i, r.Message)
		assert.Equal(t, r.CheckReason == "", r.Line != nil,
			"record %d: bytes are exported for exactly the admitted records", i)
		out[i] = r.CheckReason
	}
	return out
}

// TestIngestChecks_MatchesTheMeasuredTable: one AND-joined filter attached to
// the one parse, a verdict per record, and bytes only for the records it
// admits.
func TestIngestChecks_MatchesTheMeasuredTable(t *testing.T) {
	tbl := checksHandle(t)

	const f = ReasonFilter
	cases := []struct {
		name  string
		preds []Predicate
		want  []string
	}{
		{
			"tenant equals",
			[]Predicate{{Column: "tenant", Op: "=", Values: []string{"acme"}}},
			[]string{"", "", f, ""},
		},
		{
			"kind in",
			[]Predicate{{Column: "kind", Op: "in", Values: []string{"a", "b"}}},
			[]string{"", "", "", f},
		},
		{
			"both, AND-joined",
			[]Predicate{
				{Column: "tenant", Op: "=", Values: []string{"acme"}},
				{Column: "kind", Op: "in", Values: []string{"a"}},
			},
			[]string{"", "", f, f},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody), tc.preds...)
			require.NoError(t, err)
			assert.Equal(t, tc.want, checkReasons(t, batch))
		})
	}

	// A record the filter cuts from the middle does not stop the reader: the
	// admitted record after it still carries its own bytes.
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody),
		Predicate{Column: "tenant", Op: "=", Values: []string{"acme"}})
	require.NoError(t, err)
	assert.Equal(t, `[4, "acme", "z"]`, string(batch.Rows[3].Line))
}

// TestIngestChecks_NoPredicatesPassesEveryRow: a role with no check clauses
// pays nothing and hides nothing.
func TestIngestChecks_NoPredicatesPassesEveryRow(t *testing.T) {
	tbl := checksHandle(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody))
	require.NoError(t, err)
	assert.Equal(t, []string{"", "", "", ""}, checkReasons(t, batch))
	assert.Equal(t, 0, tbl.c.filters.len(), "no filter is compiled without checks")
}

func TestIngestChecks_EmptyBody(t *testing.T) {
	tbl := checksHandle(t)

	batch, err := tbl.Ingest(FormatJSONEachRow, nil, Predicate{Column: "tenant", Op: "=", Values: []string{"acme"}})
	require.NoError(t, err)
	assert.Empty(t, batch.Rows)
}

// TestIngestChecks_FailsClosed: everything that is not a definite true
// withholds, and an unresolvable claim never reaches the compiler.
func TestIngestChecks_FailsClosed(t *testing.T) {
	tbl := checksHandle(t)
	compiled := func() int { return tbl.c.filters.len() }
	const f, e = ReasonFilter, ReasonError

	t.Run("empty values", func(t *testing.T) {
		before := compiled()
		batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody),
			Predicate{Column: "tenant", Op: "=", Values: []string{"acme"}},
			Predicate{Column: "kind", Op: "in", Values: nil})
		require.NoError(t, err)
		assert.Equal(t, []string{f, f, f, f}, checkReasons(t, batch))
		assert.Equal(t, before, compiled(), "an unresolvable claim must not reach the compiler")
	})

	t.Run("unknown column", func(t *testing.T) {
		batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody),
			Predicate{Column: "nosuch", Op: "=", Values: []string{"x"}})
		require.NoError(t, err)
		assert.Equal(t, []string{f, f, f, f}, checkReasons(t, batch))
	})

	t.Run("value the column cannot read", func(t *testing.T) {
		// On an integer column the strict cast answers it: no record fits.
		batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody),
			Predicate{Column: "id", Op: "=", Values: []string{"abc"}})
		require.NoError(t, err)
		assert.Equal(t, []string{f, f, f, f}, checkReasons(t, batch),
			"an integer claim that does not fit the column is 'the data says no' (403)")

		// On any other column the server's own reader throws.
		eng := testEngine(t, &discovery.TableSchema{Name: "ratios", Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "ratio", Type: "Float64", Position: 2},
		}})
		ratios, err := eng.Table(tenant.Default, "ratios")
		require.NoError(t, err)
		t.Cleanup(ratios.Release)
		batch, err = ratios.Ingest(FormatJSONEachRow, []byte(`{"id":1,"ratio":0.5}`+"\n"+`{"id":2,"ratio":1}`+"\n"),
			Predicate{Column: "ratio", Op: "=", Values: []string{"abc"}})
		require.NoError(t, err)
		assert.Equal(t, []string{e, e}, checkReasons(t, batch),
			"a thrown predicate is 'we could not tell' (422), not 'the data says no' (403)")
		assert.Equal(t, "code 72", batch.Rows[0].Message, "the log gets the error's code, not the claim its message quotes")
	})

	t.Run("a filter closed between lookup and use", func(t *testing.T) {
		preds := []Predicate{{Column: "tenant", Op: "=", Values: []string{"closed"}}}
		expr, params, ok := tbl.render(preds)
		require.True(t, ok)
		f, _ := tbl.filterFor(expr, params)
		require.NotNil(t, f)
		require.NoError(t, f.Close()) // what an eviction racing this request does

		batch, err := tbl.Ingest(FormatJSONEachRow, []byte(checksBody), preds...)
		require.NoError(t, err, "a closed filter fails the checks, not the request")
		assert.Equal(t, []string{ReasonDecline, ReasonDecline, ReasonDecline, ReasonDecline}, checkReasons(t, batch))
		assert.NotEmpty(t, batch.Rows[0].Message)
	})
}

// TestIngest_CheckThatCannotRunSaysWhy: no record is admitted under a check
// with no filter to run, and each verdict's message is the reason, without the
// claim's value.
func TestIngest_CheckThatCannotRunSaysWhy(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "at", Columns: []discovery.Column{
		{Name: "id", Type: "UInt64", Position: 1}, {Name: "owner", Type: "UUID", Position: 2}, {Name: "at", Type: "DateTime64(3)", Position: 3},
	}})
	tbl, err := eng.Table(tenant.Default, "at")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	for _, tt := range []struct {
		name    string
		check   Predicate
		reason  string
		message string
	}{
		{"will not compile", Predicate{Column: "owner", Op: "in", Values: []string{"not-a-uuid"}}, ReasonDecline, "the check will not compile: *chtypes.SchemaError CANNOT_PARSE_UUID"},
		{"cannot be written", Predicate{Column: "gone", Op: "=", Values: []string{"someone"}}, ReasonFilter, "the check names an unknown column or operator, or no value its column can hold"},
		{"no such time", Predicate{Column: "at", Op: "=", Values: []string{"someday"}}, ReasonFilter, "the check names an unknown column or operator, or no value its column can hold"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			for range 2 { // the second answer comes from the filter cache
				b, err := tbl.Ingest(FormatJSONEachRow, []byte(`{"id":1,"at":"2026-01-02 03:04:05"}`), tt.check)
				require.NoError(t, err)
				require.Len(t, b.Rows, 1)
				assert.Nil(t, b.Rows[0].Line)
				assert.Equal(t, tt.reason, b.Rows[0].CheckReason)
				assert.Equal(t, tt.message, b.Rows[0].Message)
			}
		})
	}
}

// TestIngestChecks_IntegerClaimThatDoesNotFitIsRefused: the insert check
// compares an integer claim through the strict cast, so a claim the column
// cannot hold refuses every record — including one whose value the plain
// String binding would have wrapped the claim onto (2^64+5 → 5), and one filled
// from the injected DEFAULT, which the compiler may itself wrap. A claim that
// fits admits exactly as before.
func TestIngestChecks_IntegerClaimThatDoesNotFitIsRefused(t *testing.T) {
	eng := testEngine(t, ordersTable())
	const over = "18446744073709551621" // 2^64+5
	body := []byte(`{"id":1}` + "\n" + `{"id":2,"amount":5}` + "\n" + `{"id":3,"amount":6}` + "\n")

	t.Run("a claim past the column's range", func(t *testing.T) {
		tbl := roleTableFor(t, eng, RoleShape{Defaults: map[string]string{"amount": over}})
		batch, err := tbl.Ingest(FormatJSONEachRow, body, Predicate{Column: "amount", Op: "=", Values: []string{over}})
		require.NoError(t, err)
		assert.Equal(t, []string{ReasonFilter, ReasonFilter, ReasonFilter}, checkReasons(t, batch))
	})

	t.Run("a claim that fits", func(t *testing.T) {
		tbl := roleTableFor(t, eng, RoleShape{Defaults: map[string]string{"amount": "5"}})
		batch, err := tbl.Ingest(FormatJSONEachRow, body, Predicate{Column: "amount", Op: "=", Values: []string{"5"}})
		require.NoError(t, err)
		assert.Equal(t, []string{"", "", ReasonFilter}, checkReasons(t, batch))
		assert.Equal(t, `[1, "", "", 5]`, string(batch.Rows[0].Line))
	})

	t.Run("an _in set keeps only the elements that fit", func(t *testing.T) {
		tbl := checksHandleFor(t, eng, "orders")
		in := []byte(`{"id":1,"amount":5}` + "\n" + `{"id":2,"amount":0}` + "\n" +
			`{"id":3,"amount":"18446744073709551615"}` + "\n" + `{"id":4,"amount":7}` + "\n")
		batch, err := tbl.Ingest(FormatJSONEachRow, in, Predicate{
			Column: "amount", Op: "in",
			Values: []string{over, "007", "0", "115792089237316195423570985008687907853269984665640564039457584007913129639941", "+7"},
		})
		require.NoError(t, err)
		assert.Equal(t, []string{ReasonFilter, "", ReasonFilter, ReasonFilter}, checkReasons(t, batch))
	})
}

func checksHandleFor(t *testing.T, eng *Engine, table string) *Table {
	t.Helper()
	tbl, err := eng.Table(tenant.Default, table)
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	return tbl
}

// TestIngestChecks_ParseErrorRefusesTheBody: with error recovery off, a
// record that does not parse refuses the whole body whatever the checks say —
// no check verdict, no export — and the same records without it get their
// check answers one by one: the parse decides first.
func TestIngestChecks_ParseErrorRefusesTheBody(t *testing.T) {
	tbl := checksHandle(t)
	lines := []string{
		`{"id":1,"tenant":"acme","kind":"a"}`,
		`{"id":"not-a-number","tenant":"acme","kind":"a"}`,
		`{"id":3,"tenant":"evil","kind":"a"}`,
		`{"id":4,"tenant":"acme","kind":"a"}`,
	}
	preds := []Predicate{{Column: "tenant", Op: "=", Values: []string{"acme"}}}

	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(strings.Join(lines, "\n")+"\n"), preds...)
	require.NoError(t, err)
	requireRefused(t, batch, 27, 2)

	clean := append([]string{lines[0]}, lines[2:]...)
	batch, err = tbl.Ingest(FormatJSONEachRow, []byte(strings.Join(clean, "\n")+"\n"), preds...)
	require.NoError(t, err)
	require.Nil(t, batch.Refused)
	assert.Equal(t, []string{"", ReasonFilter, ""}, checkReasons(t, batch))
	assert.Equal(t, `[1, "acme", "a"]`, string(batch.Rows[0].Line))
	assert.Nil(t, batch.Rows[1].Line)
	assert.Equal(t, `[4, "acme", "a"]`, string(batch.Rows[2].Line))
}

// TestIngestChecks_RefusedBatchExportsNothing pins a measured trap: on older
// artifact builds (every 26.6 build) RowsPassed counts the admitted rows of a
// batch whose own outcome is rejected (the 26.8 build reports 0), and such a
// batch exports no bytes. The body must be refused; no record may be published
// on the strength of RowsPassed.
func TestIngestChecks_RefusedBatchExportsNothing(t *testing.T) {
	tbl := checksHandle(t)
	body := []byte(`[{"id":1,"tenant":"acme","kind":"a"},{"id":"x","tenant":"acme","kind":"a"},{"id":3,"tenant":"acme","kind":"a"}]`)
	preds := []Predicate{{Column: "tenant", Op: "=", Values: []string{"acme"}}}

	expr, params, ok := tbl.render(preds)
	require.True(t, ok)
	f, _ := tbl.filterFor(expr, params)
	res, err := exportFrom(tbl.c.schema, FormatJSONEachRow, body, tbl.withInference(InsertSettings(), false), nil, f)
	require.NoError(t, err)
	require.Equal(t, chtypes.Rejected, res.Outcome)
	require.Empty(t, res.Payload)
	t.Logf("RowsPassed of the rejected batch: %d", res.RowsPassed)

	batch, err := tbl.Ingest(FormatJSONEachRow, body, preds...)
	require.NoError(t, err)
	requireRefused(t, batch, 27, 2)
}

// TestIngestChecks_OnTheWithNamesFormats: the header is not a record, so the
// verdicts line up with the data lines whatever order the header names the
// columns in, and a refusal names the data line.
func TestIngestChecks_OnTheWithNamesFormats(t *testing.T) {
	tbl := checksHandle(t)
	isAcme := Predicate{Column: "tenant", Op: "=", Values: []string{"acme"}}

	batch, err := tbl.Ingest(FormatCSVWithNames, []byte("tenant,id,kind\nacme,1,a\nevil,2,a\nacme,4,a\n"), isAcme)
	require.NoError(t, err)
	require.Len(t, batch.Rows, 3)
	assert.Equal(t, `[1, "acme", "a"]`, string(batch.Rows[0].Line))
	assert.Equal(t, ReasonFilter, batch.Rows[1].CheckReason)
	assert.Equal(t, `[4, "acme", "a"]`, string(batch.Rows[2].Line))

	batch, err = tbl.Ingest(FormatCSVWithNames, []byte("tenant,id,kind\nacme,1,a\nevil,2,a\nacme,x,a\nacme,4,a\n"), isAcme)
	require.NoError(t, err)
	requireRefused(t, batch, 27, 3)
}

func TestIngest_UnavailableTable(t *testing.T) {
	eng := testEngine(t, checksTable())
	eng.Bind(tenant.Default, testServerVersion, "UTC", nil)

	_, err := eng.Table(tenant.Default, "checks")
	require.Error(t, err)
	assert.True(t, IsUnavailable(err))
}

func TestIngest_RefusesAFormatItCannotParse(t *testing.T) {
	tbl := checksHandle(t)

	for _, f := range []Format{chtypes.JSONCompactEachRow, chtypes.RowBinary, chtypes.Native, Format(99)} {
		_, err := tbl.Ingest(f, []byte(`{"id":1}`+"\n"))
		require.Error(t, err, "format %d", int(f))
		assert.False(t, IsUnavailable(err), "a bad format is a programming error, not an outage")
		assert.Contains(t, err.Error(), "FormatJSONEachRow")
	}
}

// TestIngest_PositionalFormats: CSV and TSV are declaration-order positional;
// header detection is ClickHouse's default and StrictPositional switches it off.
func TestIngest_PositionalFormats(t *testing.T) {
	tbl := checksHandle(t)

	csv, err := tbl.Ingest(FormatCSV, []byte("1,acme,a\n2,evil,z\n"))
	require.NoError(t, err)
	require.Len(t, csv.Rows, 2)
	require.True(t, csv.Rows[0].Accepted, csv.Rows[0].Message)
	assert.Equal(t, `[1, "acme", "a"]`, string(csv.Rows[0].Line))

	tsv, err := tbl.Ingest(FormatTSV, []byte("1\tacme\ta\n"))
	require.NoError(t, err)
	require.Len(t, tsv.Rows, 1)
	require.True(t, tsv.Rows[0].Accepted, tsv.Rows[0].Message)
	assert.Equal(t, `[1, "acme", "a"]`, string(tsv.Rows[0].Line))

	// With StrictPositional a header line is a record ClickHouse cannot read
	// (its own code 27), even one that names every column, so the body is
	// refused; by default ClickHouse consumes it as a header
	// (input_format_*_detect_header is on by default), so the same body is one
	// data row.
	for name, body := range map[string][]byte{
		"csv": []byte("id,tenant,kind\n1,acme,a\n"),
		"tsv": []byte("id\ttenant\tkind\n1\tacme\ta\n"),
	} {
		format := FormatCSV
		if name == "tsv" {
			format = FormatTSV
		}
		strict, err := tbl.IngestWith(format, IngestOptions{StrictPositional: true}, body)
		require.NoError(t, err)
		requireRefused(t, strict, 27, 1)

		detected, err := tbl.Ingest(format, body)
		require.NoError(t, err)
		require.Len(t, detected.Rows, 1, name)
		assert.True(t, detected.Rows[0].Accepted, name)
	}
}

// TestIngest_WithNamesFormats pins the header formats as measured on the 26.6
// and 26.8 artifacts: the header line is not a record (Rows index the data
// lines), it names the columns in any order, a column it omits takes its
// DEFAULT, and a name the schema lacks or a repeated name refuses the body
// whole with ClickHouse's own 117.
func TestIngest_WithNamesFormats(t *testing.T) {
	tbl := checksHandle(t)

	for _, tc := range []struct {
		format Format
		sep    string
	}{{FormatCSVWithNames, ","}, {FormatTSVWithNames, "\t"}} {
		body := func(lines ...string) []byte {
			for i, l := range lines {
				lines[i] = strings.ReplaceAll(l, ",", tc.sep)
			}
			return []byte(strings.Join(lines, "\n") + "\n")
		}
		name := fmt.Sprintf("format %d", int(tc.format))

		b, err := tbl.Ingest(tc.format, body("kind,id,tenant", "a,1,acme", "b,3,evil"))
		require.NoError(t, err, name)
		require.Len(t, b.Rows, 2, "%s: the header is not a record", name)
		assert.Equal(t, `[1, "acme", "a"]`, string(b.Rows[0].Line), name)
		assert.Equal(t, `[3, "evil", "b"]`, string(b.Rows[1].Line), name)

		b, err = tbl.Ingest(tc.format, body("kind,id,tenant", "a,1,acme", "z,x,acme", "b,3,evil"))
		require.NoError(t, err, name)
		requireRefused(t, b, 27, 2) // the header is not a record

		b, err = tbl.Ingest(tc.format, body("id,tenant", "1,acme"))
		require.NoError(t, err, name)
		require.Len(t, b.Rows, 1, name)
		assert.Equal(t, `[1, "acme", ""]`, string(b.Rows[0].Line), "%s: an omitted column takes its DEFAULT", name)

		b, err = tbl.Ingest(tc.format, body("id,tenant,kind"))
		require.NoError(t, err, name)
		assert.Empty(t, b.Rows, "%s: a header alone is zero records", name)
		assert.Nil(t, b.Refused, name)

		for _, header := range []string{"id,tenant,kind,extra", "id,id,kind"} {
			b, err = tbl.Ingest(tc.format, body(header, "1,acme,a,z"))
			require.NoError(t, err, name)
			requireRefused(t, b, 117, 0) // in the header, no record
		}
	}

	// Header names match case-insensitively from 26.5, as the server does.
	b, err := tbl.Ingest(FormatCSVWithNames, []byte("ID,Tenant,KIND\n1,acme,a\n"))
	require.NoError(t, err)
	require.Len(t, b.Rows, 1)
	assert.True(t, b.Rows[0].Accepted, b.Rows[0].Message)
}

// BenchmarkIngest_OneHandle measures how one table's single shared handle
// scales: identical work, serial and from GOMAXPROCS goroutines at once. Read
// parallel's ns/op against serial's: the ratio is how much of the host's cores
// one table's ingest can use (re-run it on deployment hardware).
func BenchmarkIngest_OneHandle(b *testing.B) {
	eng := testEngine(b, checksTable())
	tbl, err := eng.Table(tenant.Default, "checks")
	require.NoError(b, err)
	defer tbl.Release()

	var body strings.Builder
	for i := range 500 {
		body.WriteString(`{"id":` + strconv.Itoa(i) + `,"tenant":"acme","kind":"a"}` + "\n")
	}
	raw := []byte(body.String())
	settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})

	b.Run("serial", func(b *testing.B) {
		for range b.N {
			if _, err := exportFrom(tbl.c.schema, FormatJSONEachRow, raw, tbl.withInference(settings, false), nil, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := exportFrom(tbl.c.schema, FormatJSONEachRow, raw, tbl.withInference(settings, false), nil, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

// TestCompileSettings_NoFilterDeclinedSetting: compileSettings is also the
// schema's setting for every filter, and a setting the server declines in a
// filter's WHERE declines every check and row filter, as a declined verdict
// (listed in the schema's top-level FilterDeclinedSettings, which also makes
// chs_filter_create decline). So the schema compiled as production names none, and a filter on it gets a definite verdict.
func TestCompileSettings_NoFilterDeclinedSetting(t *testing.T) {
	eng := testEngine(t, checksTable())
	lib, srv := boundLib(eng, tenant.Default), serverOf(eng, tenant.Default)
	stmt, err := createTable(lib, []colDecl{{Name: "id", Type: "UInt32"}, {Name: "tenant", Type: "String"}})
	require.NoError(t, err)
	c, err := compileStatement(lib, srv, stmt)
	require.NoError(t, err)
	defer c.close()

	d, err := c.schema.Describe()
	require.NoError(t, err)
	assert.Empty(t, d.FilterDeclinedSettings, "a compile setting the library declines in filters")

	f, err := c.schema.CompileFilter("tenant = 'acme'")
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	res, err := f.Rows(chtypes.JSONEachRow, []byte(`{"id":1,"tenant":"acme"}`+"\n"+`{"id":2,"tenant":"evil"}`+"\n"))
	require.NoError(t, err)
	require.Equal(t, chtypes.FilterOK, res.Outcome, res.ErrMsg)
	require.Len(t, res.Verdicts, 2)
	for _, v := range res.Verdicts {
		assert.True(t, v.Answered(), "verdict %q", v)
	}
}
