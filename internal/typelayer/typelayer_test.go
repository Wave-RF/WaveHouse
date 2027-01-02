package typelayer

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// eventsTable is the measured fixture: every column kind the ingest path has
// to answer for, including the one that never reaches the wire.
func eventsTable() *discovery.TableSchema {
	return &discovery.TableSchema{
		Name: "events",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt8", Position: 1},
			{Name: "name", Type: "String", Position: 2},
			{Name: "ts", Type: "DateTime64(3)", Position: 3},
			{Name: "tags", Type: "Array(String)", Position: 4},
			{Name: "score", Type: "Nullable(Int32)", IsNullable: true, Position: 5},
			{Name: "created", Type: "DateTime", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "now()", Position: 6},
			{Name: "id_plus", Type: "UInt16", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "id + 1", Position: 7},
		},
	}
}

func TestBind_CompilesAndExposesWireColumns(t *testing.T) {
	eng := testEngine(t, eventsTable())

	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()

	assert.Equal(t, uint64(1), tbl.Generation)
	// MATERIALIZED never crosses the wire: the export does not serialize it and
	// the envelope's column list must match the exported line's arity.
	assert.Equal(t, []string{"id", "name", "ts", "tags", "score", "created"}, tbl.WireColumns)
}

func TestTable_UnknownTableIsUnavailable(t *testing.T) {
	eng := testEngine(t, eventsTable())
	_, err := eng.Table(tenant.Default, "nosuch")
	require.Error(t, err)
	assert.True(t, IsUnavailable(err))
	assert.Contains(t, err.Error(), "nosuch")
}

// TestNewEngine_ExplicitDirectoryUnderLockedParentIsCacheUnusable: only a
// missing directory is WaveHouse's own error; any other stat failure falls
// through to strict mode's CHTYPES_CACHE_UNUSABLE.
func TestNewEngine_ExplicitDirectoryUnderLockedParentIsCacheUnusable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root stats through a mode-000 parent")
	}
	parent := filepath.Join(t.TempDir(), "locked")
	dir := filepath.Join(parent, "cache")
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.Chmod(parent, 0o000))
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) }) //nolint:gosec // G302: restoring a test directory for its removal
	_, err := NewEngine(Config{CacheDir: dir})
	require.ErrorIs(t, err, chtypes.ErrCacheUnusable)
	assert.Contains(t, err.Error(), "[CHTYPES_CACHE_UNUSABLE]")
}

// TestBind_GenerationBumpsOnlyOnSignatureChange: a refresh that discovers the
// same columns must not invalidate handles or cached filters, and one that
// discovers a new column must.
func TestBind_GenerationBumpsOnlyOnSignatureChange(t *testing.T) {
	eng := testEngine(t, eventsTable())

	generation := func() uint64 {
		tbl, err := eng.Table(tenant.Default, "events")
		require.NoError(t, err)
		defer tbl.Release()
		return tbl.Generation
	}
	require.Equal(t, uint64(1), generation())

	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	assert.Equal(t, uint64(1), generation(), "identical columns keep the handle")

	changed := eventsTable()
	changed.Columns = append(changed.Columns, discovery.Column{Name: "extra", Type: "String", Position: 8})
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{changed})

	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()
	assert.Equal(t, uint64(2), tbl.Generation)
	assert.Contains(t, tbl.WireColumns, "extra")
}

// TestBind_DroppedTableBecomesUnavailable: a table that leaves the database
// must stop answering rather than serve a handle for a schema that is gone.
func TestBind_DroppedTableBecomesUnavailable(t *testing.T) {
	eng := testEngine(t, eventsTable())
	eng.Bind(tenant.Default, testServerVersion, "UTC", nil)

	_, err := eng.Table(tenant.Default, "events")
	require.Error(t, err)
	assert.True(t, IsUnavailable(err))
}

// TestBind_APanicLeavesTheTenantBindable: the router recovers a panic in a
// manual refresh, so the tenant's next bind must not wait for the one that
// panicked.
func TestBind_APanicLeavesTheTenantBindable(t *testing.T) {
	eng := testEngine(t)
	bind := func(tables ...*discovery.TableSchema) { eng.Bind(tenant.Default, testServerVersion, "UTC", tables) }
	require.Panics(t, func() { bind(nil) })

	done := make(chan struct{})
	go func() {
		defer close(done)
		bind(eventsTable())
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the bind after the panic never got the tenant's lock")
	}
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	tbl.Release()
}

// TestBind_MissingArtifact_UnavailableWithSDKMessage: with autofetch off, the
// cause names the line, the platform and the SDK's artifact code — the whole
// diagnostic.
func TestBind_MissingArtifact_UnavailableWithSDKMessage(t *testing.T) {
	testEngine(t) // installs the test line
	eng, err := NewEngine(Config{})
	require.NoError(t, err)
	t.Cleanup(eng.Close)

	eng.Bind(tenant.Default, "1.2.3.4", "UTC", []*discovery.TableSchema{eventsTable()})
	_, err = eng.Table(tenant.Default, "events")
	require.Error(t, err)
	require.True(t, IsUnavailable(err))
	assert.Contains(t, err.Error(), "no installed artifact for ClickHouse 1.2")
	assert.Contains(t, err.Error(), "autofetch is off")
	assert.Contains(t, err.Error(), string(chtypes.CodeArtifactMissing))

	// Rebinding a version that does resolve clears the tenant's cause.
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	tbl.Release()
}

// TestBind_CompileRefusalIsPerTable: one undeclarable table must not take the
// rest of the database down with it.
func TestBind_CompileRefusalIsPerTable(t *testing.T) {
	broken := &discovery.TableSchema{
		Name:    "broken",
		Columns: []discovery.Column{{Name: "x", Type: "NotAType(9)", Position: 1}},
	}
	eng := testEngine(t, eventsTable(), broken)

	good, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	good.Release()

	_, err = eng.Table(tenant.Default, "broken")
	require.Error(t, err)
	require.True(t, IsUnavailable(err))
	assert.Contains(t, err.Error(), "broken")
}

func TestSignatureDistinguishesEveryField(t *testing.T) {
	t.Parallel()
	base := &discovery.TableSchema{Columns: []discovery.Column{
		{Name: "a", Type: "UInt8", DefaultKind: "DEFAULT", DefaultExpression: "1", Position: 1},
	}}
	sig := signature(base, "UTC", "UTC")
	assert.NotEqual(t, sig, signature(base, "Asia/Tokyo", "UTC"), "the zone is part of the signature")
	assert.NotEqual(t, sig, signature(base, "UTC", "Asia/Tokyo"), "and so is the user's")
	for _, mutate := range []func(c *discovery.Column){
		func(c *discovery.Column) { c.Name = "b" },
		func(c *discovery.Column) { c.Type = "UInt16" },
		func(c *discovery.Column) { c.DefaultKind = "MATERIALIZED" },
		func(c *discovery.Column) { c.DefaultExpression = "2" },
		func(c *discovery.Column) { c.Position = 2 },
	} {
		other := &discovery.TableSchema{Columns: []discovery.Column{base.Columns[0]}}
		mutate(&other.Columns[0])
		assert.NotEqual(t, sig, signature(other, "UTC", "UTC"))
	}
}

// renderExpr is what a test asserts against: the expression typelayer hands
// chtypes, so a change in quoting or parameter naming is visible.
func renderExpr(t *testing.T, tbl *Table, preds ...Predicate) (string, map[string]string) {
	t.Helper()
	expr, params, ok := tbl.render(preds)
	require.True(t, ok)
	return expr, params
}

func TestRender_QuotesIdentifiersAndBindsEveryValue(t *testing.T) {
	eng := testEngine(t, eventsTable())
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()

	expr, params := renderExpr(t, tbl,
		Predicate{Column: "name", Op: "=", Values: []string{"acme"}},
		Predicate{Column: "id", Op: "in", Values: []string{"1", "7"}},
	)
	// Every identifier is backticked by the library's own QuoteIdentifier,
	// which always quotes. Every value is a bound {pN:String} parameter, never
	// text; on an integer column (id is UInt8 here) each one is compared
	// through the strict cast, element by element.
	assert.Equal(t, "`name` = {p0:String} AND `id` IN arrayMap("+listItem+" -> "+chsql.StrictInt(listItem, "UInt8")+", {p1:Array(String)})", expr)
	assert.Equal(t, map[string]string{"p0": "acme", "p1": "['1','7']"}, params)

	hostile := Predicate{Column: "name", Op: "=", Values: []string{"' OR 1=1 --"}}
	expr, params = renderExpr(t, tbl, hostile)
	assert.Equal(t, "`name` = {p0:String}", expr)
	assert.Equal(t, "' OR 1=1 --", params["p0"])
	assert.NotContains(t, expr, "OR 1=1")
}

// TestRender_BindsThroughTheStrictCast: every operator on an integer or a
// DateTime column (Nullable included, cast to the bare type) renders the same
// chsql.ClaimType cast the query path renders; every other column keeps the
// plain {pN:String} form.
func TestRender_BindsThroughTheStrictCast(t *testing.T) {
	eng := testEngine(t, eventsTable())
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()

	for _, op := range []string{"=", "!=", ">", "<"} {
		expr, params := renderExpr(t, tbl, Predicate{Column: "score", Op: op, Values: []string{"-4"}})
		assert.Equal(t, "`score` "+op+" "+chsql.StrictInt("{p0:String}", "Int32"), expr, "Nullable(Int32) %s", op)
		assert.Equal(t, map[string]string{"p0": "-4"}, params)

		expr, _ = renderExpr(t, tbl, Predicate{Column: "id", Op: op, Values: []string{"7"}})
		assert.Equal(t, "`id` "+op+" "+chsql.StrictInt("{p0:String}", "UInt8"), expr, "UInt8 %s", op)

		for col, typ := range map[string]string{"ts": "DateTime64(3, 'UTC')", "created": "DateTime('UTC')"} {
			expr, _ = renderExpr(t, tbl, Predicate{Column: col, Op: op, Values: []string{"2026-06-21 04:00:00"}})
			assert.Equal(t, "`"+col+"` "+op+" "+chsql.ClaimTypeOf(typ).Cast("{p0:String}", false), expr, "%s %s", col, op)
		}
		expr, _ = renderExpr(t, tbl, Predicate{Column: "name", Op: op, Values: []string{"acme"}})
		assert.Equal(t, "`name` "+op+" {p0:String}", expr)
	}
	expr, _ := renderExpr(t, tbl, Predicate{Column: "created", Op: "in", Values: []string{"2026-06-21 04:00:00"}})
	assert.Equal(t, "`created` IN arrayMap("+listItem+" -> "+chsql.ClaimTypeOf("DateTime('UTC')").Cast(listItem, true)+", {p0:Array(String)})", expr)
	expr, params := renderExpr(t, tbl, Predicate{Column: "score", Op: "in", Values: []string{"1", "2", "3"}})
	assert.Equal(t, "`score` IN arrayMap("+listItem+" -> "+chsql.StrictInt(listItem, "Int32")+", {p0:Array(String)})", expr)
	assert.Equal(t, map[string]string{"p0": "['1','2','3']"}, params)

	// The MATERIALIZED UInt16 column is declared too, so a filter over it is
	// rendered the same way.
	expr, _ = renderExpr(t, tbl, Predicate{Column: "id_plus", Op: "=", Values: []string{"8"}})
	assert.Equal(t, "`id_plus` = "+chsql.StrictInt("{p0:String}", "UInt16"), expr)
}

// TestRender_BindsEveryValueAsText: whatever the column's type and the operator,
// a value is a String parameter, and a list's values Strings or one
// Array(String).
func TestRender_BindsEveryValueAsText(t *testing.T) {
	t.Parallel()
	columns := []struct{ typ, value string }{
		{"String", "acme"},
		{"LowCardinality(String)", "acme"},
		{"Bool", "true"},
		{"Int64", "7"},
		{"Float64", "2.5"},
		{"Decimal(18, 2)", "2.50"},
		{"Date", "2026-06-21"},
		{"Nullable(Date)", "2026-06-21"},
		{"Date32", "2026-06-21"},
		{"DateTime", "2026-06-21 04:00:00"},
		{"DateTime64(3)", "2026-06-21 04:00:00.123"},
		{"UUID", "6f1c3a52-0d0e-4a53-9a43-0d6e2c1b7f10"},
		{"IPv4", "192.0.2.1"},
	}
	schema := &discovery.TableSchema{Name: "bound"}
	for i, c := range columns {
		schema.Columns = append(schema.Columns, discovery.Column{
			Name: fmt.Sprintf("c%d", i), Type: c.typ, IsNullable: strings.HasPrefix(c.typ, "Nullable("), Position: uint64(i + 1),
		})
	}
	eng := testEngine(t, schema)
	tbl, err := eng.Table(tenant.Default, "bound")
	require.NoError(t, err)
	defer tbl.Release()

	parameter := regexp.MustCompile(`\{[^}]*\}`)
	for i, c := range columns {
		for _, op := range []string{"=", "!=", ">", "<", ">=", "<=", "in"} {
			values := []string{c.value}
			if op == "in" {
				values = append(values, c.value)
			}
			expr, params := renderExpr(t, tbl, Predicate{Column: fmt.Sprintf("c%d", i), Op: op, Values: values})
			assert.NotContains(t, expr, c.value, "%s %s", c.typ, op)
			require.NotEmpty(t, params, "%s %s", c.typ, op)
			bound := make(map[string]bool)
			for _, p := range parameter.FindAllString(expr, -1) {
				name, typ, _ := strings.Cut(strings.Trim(p, "{}"), ":")
				bound[name] = true
				if op != "in" || typ != "Array(String)" {
					assert.Equal(t, "String", typ, "%s %s: %s", c.typ, op, expr)
				}
			}
			assert.Len(t, bound, len(params), "%s %s: %s", c.typ, op, expr)
		}
	}
}

// TestRender_QuotesEveryIdentifier: a column whose name is a reserved word is
// a syntax error unquoted, so the always-quoting spelling is the one render
// uses.
func TestRender_QuotesEveryIdentifier(t *testing.T) {
	reserved := &discovery.TableSchema{
		Name:    "reserved",
		Columns: []discovery.Column{{Name: "all", Type: "String", Position: 1}},
	}
	eng := testEngine(t, reserved)
	tbl, err := eng.Table(tenant.Default, "reserved")
	require.NoError(t, err)
	defer tbl.Release()

	expr, _ := renderExpr(t, tbl, Predicate{Column: "all", Op: "=", Values: []string{"x"}})
	assert.Equal(t, "`all` = {p0:String}", expr)
}

func TestRender_BackticksAnIdentifierThatNeedsIt(t *testing.T) {
	odd := &discovery.TableSchema{
		Name:    "odd",
		Columns: []discovery.Column{{Name: "weird name", Type: "String", Position: 1}},
	}
	eng := testEngine(t, odd)
	tbl, err := eng.Table(tenant.Default, "odd")
	require.NoError(t, err)
	defer tbl.Release()

	expr, _ := renderExpr(t, tbl, Predicate{Column: "weird name", Op: "=", Values: []string{"x"}})
	assert.Equal(t, "`weird name` = {p0:String}", expr)
}

func TestRender_RefusesWhatItCannotExpress(t *testing.T) {
	eng := testEngine(t, eventsTable())
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()

	for name, pred := range map[string]Predicate{
		"unknown column":    {Column: "nosuch", Op: "=", Values: []string{"x"}},
		"empty values":      {Column: "name", Op: "=", Values: nil},
		"unknown operator":  {Column: "name", Op: "like", Values: []string{"x"}},
		"multi-value equal": {Column: "name", Op: "=", Values: []string{"a", "b"}},
	} {
		_, _, ok := tbl.render([]Predicate{pred})
		assert.False(t, ok, name)
	}
}

func TestFilterCache_EvictsAndClosesOldest(t *testing.T) {
	t.Parallel()
	c := newFilterCache(2)
	for i := range 3 {
		c.addLocked(&filterEntry{key: fmt.Sprintf("k%d", i)})
	}
	assert.Equal(t, 2, c.order.Len())
	assert.NotContains(t, c.index, "k0")
	assert.Equal(t, 4, c.bytes)

	// Two that together pass the limit do not both stay, and one past it on
	// its own does until the next.
	c = newFilterCache(8)
	long := strings.Repeat("v", filterCacheBytes/2)
	for _, key := range []string{"a" + long, "small", "b" + long} {
		c.addLocked(&filterEntry{key: key})
	}
	assert.Equal(t, 2, c.order.Len())
	assert.Contains(t, c.index, "small")
	assert.Contains(t, c.index, "b"+long)
	c.addLocked(&filterEntry{key: long + long + "c"})
	assert.Equal(t, 1, c.order.Len())
	assert.Equal(t, filterCacheBytes+1, c.bytes)
	c.addLocked(&filterEntry{key: "next"})
	assert.Equal(t, 1, c.order.Len())
	assert.Equal(t, len("next"), c.bytes)
}

// TestBind_WireColumnsComeFromTheCompiledHandle: the wire list is read off
// Schema.Describe, so it is a property of the handle that produced the
// bytes rather than a second derivation from discovery that could drift from
// it. All four default kinds are present so the filter is exercised whole.
func TestBind_WireColumnsComeFromTheCompiledHandle(t *testing.T) {
	kinds := &discovery.TableSchema{
		Name: "kinds",
		Columns: []discovery.Column{
			{Name: "id", Type: "UInt32", Position: 1},
			{Name: "plain", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'zzz'", Position: 2},
			{Name: "mat", Type: "UInt32", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "id + 1", Position: 3},
			{Name: "ali", Type: "UInt32", HasDefault: true, DefaultKind: "ALIAS", DefaultExpression: "id + 2", Position: 4},
			{Name: "eph", Type: "UInt8", DefaultKind: "EPHEMERAL", Position: 5},
		},
	}
	eng := testEngine(t, kinds)
	tbl, err := eng.Table(tenant.Default, "kinds")
	require.NoError(t, err)
	defer tbl.Release()

	assert.Equal(t, []string{"id", "plain"}, tbl.WireColumns)
	assert.Equal(t, []string{"id", "plain", "mat", "ali", "eph"}, compiledColumnNames(tbl.c.desc),
		"every declared column is known to the handle, of every kind")
	// render tests against the handle's own column set, not the wire list: a
	// filter may name a MATERIALIZED column.
	_, _, ok := tbl.render([]Predicate{{Column: "mat", Op: "=", Values: []string{"2"}}})
	assert.True(t, ok)
	_, _, ok = tbl.render([]Predicate{{Column: "nosuch", Op: "=", Values: []string{"2"}}})
	assert.False(t, ok)
}

// TestBind_OneHandlePerTable: every table gets one handle, and a rebind
// replaces it.
func TestBind_OneHandlePerTable(t *testing.T) {
	eng := testEngine(t, eventsTable())
	tbl, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	require.NotNil(t, tbl.c)
	first := tbl.c
	tbl.Release()

	changed := eventsTable()
	changed.Columns[0].Type = "UInt16"
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{changed})

	tbl, err = eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer tbl.Release()
	require.NotNil(t, tbl.c)
	assert.NotSame(t, first, tbl.c)
	_, err = first.schema.Describe()
	var ue *chtypes.UsageError
	assert.ErrorAs(t, err, &ue, "the replaced handle is closed")
}

// compiledColumnNames is the column list a handle compiled to, in declaration
// order.
func compiledColumnNames(desc []chtypes.Column) []string {
	out := make([]string, 0, len(desc))
	for _, c := range desc {
		out = append(out, c.Name)
	}
	return out
}

// TestQuoteIdentifier_AgreesWithChsql: the stream (render, through the
// library's QuoteIdentifier) and the SQL path (chsql.QuoteIdent, which has no
// library to ask) must spell every name byte for byte alike, so a divergence
// fails here rather than in a customer's query.
func TestQuoteIdentifier_AgreesWithChsql(t *testing.T) {
	eng := testEngine(t, eventsTable())
	lib := boundLib(eng, tenant.Default)
	require.NotNil(t, lib)

	corpus := []string{
		"x", "a`b", `a\b`, "`", `\`, "\\`", "a\\`b", "it's", `"q"`, "", "null", "NULL", "all",
		"select", "from", "where", "weird name", "n.a", "Ünï", "日本", "\xff\xfe", "1abc", "?", "--", "/*",
		"a\x00b", "\x00", "\\\n", "\n\\",
	}
	for c := range 256 {
		corpus = append(corpus, string([]byte{byte(c)}), "a"+string([]byte{byte(c)})+"b")
	}
	for _, name := range corpus {
		ours, err := lib.QuoteIdentifier(name)
		require.NoError(t, err, "%q", name)
		assert.Equal(t, ours, chsql.QuoteIdent(name), "name %q", name)
	}
}

// seededCache is a fresh explicit CacheDir plus the root chtypes reads for it
// (the SDK's CacheRoot), created: layouts under test go in root, never dir itself.
func seededCache(t *testing.T) (dir, root string) {
	t.Helper()
	dir = t.TempDir()
	root = cacheRoot(t, dir)
	require.NoError(t, os.MkdirAll(root, 0o750))
	return dir, root
}

// corruptLayout is a layout whose install record for the test line is the
// real one, verbatim, beside a library that is not one: what a truncated
// download or a bad disk leaves.
func corruptLayout(t *testing.T) string {
	t.Helper()
	eng := testEngine(t) // skips (or fails under WAVEHOUSE_TEST_REQUIRE_CHTYPES) without the real artifact
	// The build the engine opened, not the newest installed: a shared cache
	// holds builds for other SDK releases, which this one never opens.
	var good *chtypes.Resolved
	for _, lib := range eng.reg.Libraries() {
		if r := lib.Resolved(); r != nil && strings.HasPrefix(r.Version, testLine+".") {
			good = r
		}
	}
	require.NotNil(t, good, "the engine opened the test line's library")
	rel, err := filepath.Rel(good.Dir, good.LibraryPath)
	require.NoError(t, err)

	dir, root := seededCache(t)
	entry := filepath.Join(root, "unpacked", "sha256", filepath.Base(good.Dir))
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(entry, rel)), 0o750))
	for _, name := range []string{"verified.json", "manifest.json"} {
		b, err := os.ReadFile(filepath.Join(good.Dir, name)) //nolint:gosec // G304: the SDK's own install record
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(entry, name), b, 0o600)) //nolint:gosec // G703: rooted in t.TempDir()
	}
	require.NoError(t, os.WriteFile(filepath.Join(entry, rel), []byte("not a library"), 0o600))
	b, err := os.ReadFile(filepath.Join(filepath.Dir(filepath.Dir(filepath.Dir(good.Dir))), "oci-layout"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "oci-layout"), b, 0o600)) //nolint:gosec // G703: rooted in t.TempDir()
	return dir
}

// TestNewEngine_OpensNoLibraryAtConstruction: the registry is lazy, so an
// artifact that cannot load is not a boot failure; the first Bind for its line
// reports the SDK's own error as that tenant's Unavailable.
func TestNewEngine_OpensNoLibraryAtConstruction(t *testing.T) {
	dir := corruptLayout(t)

	eng, err := NewEngine(Config{CacheDir: dir})
	require.NoError(t, err, "a broken artifact is not a construction error")
	t.Cleanup(eng.Close)
	assert.Empty(t, eng.reg.Libraries(), "construction opens no library")

	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	tbl, err := eng.Table(tenant.Default, "events")
	if err == nil {
		tbl.Release() // so the failure below is reported instead of Close deadlocking on it
	}
	require.Error(t, err)
	require.True(t, IsUnavailable(err))
	assert.Contains(t, err.Error(), dir, "the SDK's message names the library that failed")
	assert.Contains(t, err.Error(), "[CHTYPES_ARTIFACT_", "with the SDK's artifact code")
}

// requireCacheUnusable asserts err is chtypes' CHTYPES_CACHE_UNUSABLE for
// wantPath with wantReason, the error strict cache mode raises.
func requireCacheUnusable(t *testing.T, err error, wantPath, wantReason string) {
	t.Helper()
	require.Error(t, err)
	require.ErrorIs(t, err, chtypes.ErrCacheUnusable)
	var ae *chtypes.ArtifactError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, wantPath, ae.Path)
	assert.Equal(t, wantReason, ae.Reason)
	assert.Contains(t, err.Error(), wantPath)
}

// TestNewEngine_StrictRefusesUnlistableDirectory: an explicit directory this
// user cannot list refuses boot as CHTYPES_CACHE_UNUSABLE, naming it, rather
// than leaving the system layouts to serve alone.
func TestNewEngine_StrictRefusesUnlistableDirectory(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root lists a mode-000 directory")
	}
	dir := filepath.Join(t.TempDir(), "locked")
	require.NoError(t, os.Mkdir(dir, 0o000))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) }) //nolint:gosec // G302: restoring a test directory for its removal
	root := cacheRoot(t, dir)
	_, err := NewEngine(Config{CacheDir: dir})
	requireCacheUnusable(t, err, root, "unreadable_root")
}

// TestNewEngine_StrictRefusesUnreadableInstallRecord: the SDK's default mode
// skips an install record it cannot read, so the cache would boot on the system
// layouts alone; strict mode refuses it. The layout is built around the real
// artifact's own install record. A readable layout with nothing for this
// platform, or a pre-seeded entry with no record yet, is not refused.
func TestNewEngine_StrictRefusesUnreadableInstallRecord(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-000 file")
	}
	dir := corruptLayout(t)
	root := cacheRoot(t, dir)
	entries, err := os.ReadDir(filepath.Join(root, "unpacked", "sha256"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	entry := filepath.Join(root, "unpacked", "sha256", entries[0].Name())

	eng, err := NewEngine(Config{CacheDir: dir})
	require.NoError(t, err, "a readable record")
	eng.Close()

	empty, emptyRoot := seededCache(t)
	require.NoError(t, os.MkdirAll(filepath.Join(emptyRoot, "unpacked", "sha256", strings.Repeat("cd", 32)), 0o750))
	eng, err = NewEngine(Config{CacheDir: empty, AutoFetch: true})
	require.NoError(t, err, "a pre-seeded entry with no record yet")
	eng.Close()

	record := filepath.Join(entry, "verified.json")
	require.NoError(t, os.Chmod(record, 0o000))
	t.Cleanup(func() { _ = os.Chmod(record, 0o600) })
	_, err = NewEngine(Config{CacheDir: dir})
	requireCacheUnusable(t, err, record, "unreadable_entry")
}

// TestNewEngine_StrictRefusesV0Registry: a chtypes 0.x registry directory
// where the SDK reads its cache never loads, and an empty answer would hide
// why. The dev SDK reads an explicit cache through its v2-dev subroot, so the
// 0.x shape is only recognised there, not in the directory named.
func TestNewEngine_StrictRefusesV0Registry(t *testing.T) {
	t.Parallel()
	dir, root := seededCache(t)
	require.NoError(t, os.MkdirAll(filepath.Join(root, testLine), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, testLine, "manifest.json"), []byte(`{}`), 0o600))
	_, err := NewEngine(Config{CacheDir: dir})
	requireCacheUnusable(t, err, root, "layout_0x")
}

// TestNewEngine_UnwritableCacheIsTheTenantsCause: with autofetch on, a cache
// this process cannot write is a boot warning, not a refusal, and a line it has
// to fetch into it is that tenant's Unavailable, carrying chtypes'
// CHTYPES_CACHE_UNUSABLE (reason unwritable, path named).
func TestNewEngine_UnwritableCacheIsTheTenantsCause(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes a mode-500 directory")
	}
	testEngine(t) // skips (or fails under WAVEHOUSE_TEST_REQUIRE_CHTYPES) without the real artifact
	dir := filepath.Join(t.TempDir(), "ro")
	require.NoError(t, os.Mkdir(dir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) }) //nolint:gosec // G302: restoring a test directory for its removal

	eng, err := NewEngine(Config{CacheDir: dir, AutoFetch: true})
	require.NoError(t, err, "an unwritable cache is a warning at boot")
	t.Cleanup(eng.Close)
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	tbl, err := eng.Table(tenant.Default, "events")
	if err == nil {
		tbl.Release()
	}
	require.Error(t, err)
	require.True(t, IsUnavailable(err))
	assert.Contains(t, err.Error(), "[CHTYPES_CACHE_UNUSABLE]")
	assert.Contains(t, err.Error(), "unwritable")
	assert.Contains(t, err.Error(), dir)
	assert.Contains(t, err.Error(), "chtypes cannot use its cache for ClickHouse "+testLine)
}

// TestNewEngine_ExplicitMissingDirectoryFailsAtConstruction: strict mode reads
// a missing directory as an empty cache, so a typo in an explicit path is
// WaveHouse's own check.
func TestNewEngine_ExplicitMissingDirectoryFailsAtConstruction(t *testing.T) {
	t.Parallel()
	_, err := NewEngine(Config{CacheDir: filepath.Join(t.TempDir(), "nosuch"), AutoFetch: true})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nosuch")
	assert.Contains(t, err.Error(), "does not exist")
	assert.NotErrorIs(t, err, chtypes.ErrCacheUnusable)
}

// TestBootRefusal: with autofetch off and no installed build opening, boot
// names the case. "Builds for another SDK" only when chtypes answered every
// line as missing for this SDK; any other answer, such as a revoked build,
// is carried in chtypes' own words rather than blamed on another SDK.
func TestBootRefusal(t *testing.T) {
	looked := []string{"/c/v2-dev"}
	missing := fmt.Errorf("chtypes: no installed artifact for 26.3: %w", chtypes.ErrArtifactMissing)
	revoked := errors.New("chtypes: build revoked [CHTYPES_ARTIFACT_REVOKED]")

	err := bootRefusal("linux-arm64", nil, nil, looked)
	assert.EqualError(t, err, "chtypes: no artifact installed for linux-arm64, and autofetch is off (looked in: /c/v2-dev)")

	err = bootRefusal("linux-arm64", []string{"26.3.38.2", "26.3.38.2"}, []error{missing}, looked)
	assert.Contains(t, err.Error(), "that this chtypes SDK opens (the installed 26.3.38.2 are builds for another SDK)")

	err = bootRefusal("linux-arm64", []string{"26.3.38.2", "26.8.15.10"}, []error{missing, revoked}, looked)
	assert.NotContains(t, err.Error(), "another SDK")
	assert.Contains(t, err.Error(), "CHTYPES_ARTIFACT_REVOKED")
	assert.ErrorIs(t, err, revoked)
}

// TestNewEngine_NoArtifactFailsAtConstruction: with autofetch off, an API
// process with nothing to judge with refuses to boot, naming where it looked.
func TestNewEngine_NoArtifactFailsAtConstruction(t *testing.T) {
	dir := t.TempDir()
	_, err := NewEngine(Config{CacheDir: dir})
	if err == nil {
		t.Skip("a chtypes artifact is installed in a system layout, so this host has no layout set without one")
	}
	assert.Contains(t, err.Error(), "no artifact installed for "+runtime.GOOS+"-"+runtime.GOARCH+", and autofetch is off")
	assert.Contains(t, err.Error(), dir)
}

// boundLib is the library a tenant's handles were compiled against.
func boundLib(eng *Engine, id tenant.ID) *chtypes.Library {
	eng.mu.RLock()
	set := eng.tenants[id]
	eng.mu.RUnlock()
	if set == nil {
		return nil
	}
	set.mu.RLock()
	defer set.mu.RUnlock()
	return set.lib
}

// cacheRoot is the root the SDK reads for an explicit cache dir.
func cacheRoot(t *testing.T, dir string) string {
	t.Helper()
	root, err := chtypes.CacheRoot(chtypes.FetchOptions{CacheDir: dir})
	require.NoError(t, err)
	return root
}

// TestNewEngine_ReportsTheSDKsCachePaths: CacheDir reaches the SDK's own
// CacheRoot and SearchDirs, and the startup log and the "looked in" error name
// what they return. Nothing leaves the temp dirs: HOME and the cache variables
// are redirected, so a CacheDir that was dropped could not plant anything in
// the real cache.
func TestNewEngine_ReportsTheSDKsCachePaths(t *testing.T) {
	// Not parallel: it sets environment variables.
	t.Setenv("CHTYPES_CACHE", "")
	t.Setenv("XDG_CACHE_HOME", "")
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	root := cacheRoot(t, dir)
	require.True(t, strings.HasPrefix(root, os.TempDir()), "the SDK's root left the temp dirs: %s", root)
	searched, err := chtypes.SearchDirs(chtypes.FetchOptions{CacheDir: dir})
	require.NoError(t, err)
	require.Equal(t, root, searched[0])

	logs := logtest.Capture(t, slog.LevelInfo)
	eng, err := NewEngine(Config{CacheDir: dir, AutoFetch: true, Offline: true})
	require.NoError(t, err)
	eng.Close()
	recs := withMsg(logRecords(t, logs), "chtypes type layer opened")
	require.Len(t, recs, 1)
	assert.Equal(t, root, recs[0]["cache"])

	_, err = NewEngine(Config{CacheDir: dir})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "looked in: "+strings.Join(searched, ", "))
}
