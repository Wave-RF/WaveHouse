//go:build integration

package tests

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/stream"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// claimListTable is a table whose v is filtered, and checked on insert, by a
// claim's list: `_in: "{{ jwt.ids }}"`.
type claimListTable struct {
	name, ddl string
	rows      []string // each row's v as JSON; its index is its id
	lines     [][]byte // the rows as the ingest path publishes them
}

const claimListRole = "claim_list"

var claimIDs = "{{ jwt.ids }}"

// claimTables creates a table per type, one row per value, and grants
// claimListRole each of them through f on v: reads, and inserts too when f is
// an operator a check takes.
func claimTables(t *testing.T, types map[string][]string, f policy.Filter) ([]*claimListTable, *policy.Policy) {
	t.Helper()
	filter := map[string]policy.Filter{"v": f}
	p := &policy.Policy{Tables: map[string]policy.TablePolicy{}}
	var tables []*claimListTable
	for ddl, rows := range types {
		tbl := &claimListTable{name: createTable(t, "id UInt32, v "+ddl, "ORDER BY id SETTINGS allow_suspicious_low_cardinality_types = 1"), ddl: ddl, rows: rows}
		for id, v := range rows {
			require.NoError(t, rowFilterInsert(t, tbl.name, map[string]any{"id": id, "v": json.RawMessage(v)}), "%s %s", ddl, v)
			tbl.lines = append(tbl.lines, rowFilterStoredLine(t, tbl.name, uint32(id)))
		}
		perms := policy.RolePermissions{Select: &policy.SelectPermissions{Filter: filter}}
		if f.Eq != nil || f.In != nil {
			perms.Insert = &policy.InsertPermissions{Check: filter}
		}
		p.Tables[tbl.name] = policy.TablePolicy{claimListRole: perms}
		tables = append(tables, tbl)
	}
	withPolicy(t, *p)
	return tables, p
}

// queried is the ids /v1/query returns to a token carrying list. A query
// ClickHouse refuses admits nothing; any other failure fails the test.
func (c *claimListTable) queried(t *testing.T, auth string) []int {
	t.Helper()
	got := postJSONAs(t, env(t).baseURL+"/v1/query?table="+url.QueryEscape(c.name), `{"columns":["id"],"filters":[{"column":"id","op":"lt","value":1000}]}`, auth)
	ids := []int{}
	if got.status == http.StatusBadRequest && got.Code == "clickhouse.rejected" {
		return ids
	}
	require.Equal(t, http.StatusOK, got.status, got.raw)
	var rows []struct {
		ID int `json:"id"`
	}
	require.NoError(t, json.Unmarshal([]byte(got.raw), &rows))
	seen := map[int]bool{}
	for _, r := range rows {
		seen[r.ID] = true
	}
	for id := range c.rows {
		if seen[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

// streamed is the ids whose event the stream delivers for the same claim.
func (c *claimListTable) streamed(t *testing.T, eval stream.RowEvaluator, p *policy.Policy, claims map[string]any) []int {
	t.Helper()
	ids := []int{}
	for id, line := range c.lines {
		view, err := eval.Prepare(tenant.Default, c.name, []string{"id", "v"}, line)
		require.NoError(t, err)
		if ok, _ := view.Visible(policy.Evaluate(p, claimListRole, c.name, "select", claims)); ok {
			ids = append(ids, id)
		}
		view.Close()
	}
	return ids
}

// inserted is the ids whose value an insert under the same claim is let
// through with.
func (c *claimListTable) inserted(t *testing.T, auth string) []int {
	t.Helper()
	var body strings.Builder
	for id, v := range c.rows {
		fmt.Fprintf(&body, `{"id":%d,"v":%s}`+"\n", 1000+id, v)
	}
	status, resp := postIngest(t, c.name, "application/x-ndjson", body.String(), auth)
	require.Equal(t, http.StatusOK, status, "%v", resp)
	ids := []int{}
	for _, r := range resp["results"].([]any) {
		if r := r.(map[string]any); r["ok"] == true {
			ids = append(ids, int(r["index"].(float64))-1) // records count from 1
		}
	}
	return ids
}

// perValue is the ids ClickHouse itself returns for the list written out as
// one parameter per value, each as chsql.ClaimType spells and casts it
// (TestClaim_ComparesAsTheValueItNames). A refusal admits nothing.
func (c *claimListTable) perValue(t *testing.T, list []string) []int {
	t.Helper()
	typ := chsql.ClaimTypeOf(chsql.WithZone(c.ddl, "UTC"))
	_, list = typ.Compare("in", list)
	if len(list) == 0 {
		return []int{}
	}
	q := url.Values{"database": {testCHDatabase}}
	args := make([]string, len(list))
	for i, v := range list {
		args[i] = typ.Cast(fmt.Sprintf("{p%d:String}", i), true)
		q.Set(fmt.Sprintf("param_p%d", i), chsql.EscapeStringParam(v))
	}
	q.Set("query", "SELECT id FROM "+c.name+" WHERE id < 1000 AND v IN ("+strings.Join(args, ", ")+") ORDER BY id FORMAT TSV")
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, env(t).chHTTPURL+"?"+q.Encode(), nil)
	require.NoError(t, err)
	req.Header.Set("X-ClickHouse-User", testCHUser)
	req.Header.Set("X-ClickHouse-Key", testCHPassword)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	ids := []int{}
	if resp.StatusCode != http.StatusOK {
		require.NotEmpty(t, resp.Header.Get("X-ClickHouse-Exception-Code"))
		return ids
	}
	for {
		var id int
		if _, err := fmt.Fscan(resp.Body, &id); err != nil {
			return ids
		}
		ids = append(ids, id)
	}
}

// TestClaimList_EverySurfaceAdmitsWhatClickHouseDoes runs one table of claim
// lists through /v1/query, the stream and an insert check. All three admit the
// rows ClickHouse returns for the list written out value by value, so binding
// a list whole widens nothing.
func TestClaimList_EverySurfaceAdmitsWhatClickHouseDoes(t *testing.T) {
	t.Parallel()
	types := map[string][]string{
		"String":                 {`"acme"`, `"1"`, `""`, `"O'Brien"`, `"a\\b"`, `"a\tb"`, `"a\nb"`, `"trail\\"`, `"['1']"`},
		"LowCardinality(String)": {`"acme"`, `"1"`}, "Nullable(String)": {`"acme"`, `""`, `null`}, "FixedString(4)": {`"acme"`, `"1"`},
		"UUID": {`"61f0c404-5cb3-11e7-907b-a6006ad3dba0"`, `"00000000-0000-0000-0000-000000000000"`}, "IPv4": {`"127.0.0.1"`, `"0.0.0.1"`},
		"Enum8('acme' = 1, '1' = 5, 'b' = 2)": {`"acme"`, `"1"`, `"b"`}, "Decimal(9, 2)": {`1`, `1.5`, `0`}, "Nullable(Decimal(38, 10))": {`1`, `1.505`, `null`},
		"Date": {`"2026-06-21"`, `"1970-01-01"`}, "LowCardinality(Date)": {`"2026-06-21"`, `"1970-01-01"`}, "Date32": {`"1950-01-01"`, `"2026-06-21"`},
		"DateTime": {`"2026-06-21 04:00:00"`, `"2026-06-21 00:00:00"`}, "DateTime('Asia/Tokyo')": {`"2026-06-21 04:00:00"`, `"2026-06-21 13:00:00"`},
		"Nullable(DateTime64(3))": {`"2026-06-21 04:00:00.123"`, `"2026-06-21 04:00:00"`, `null`},
		"Float32":                 {`0.1`, `1`, `1.5`}, "Float64": {`0.1`, `1`}, "Bool": {`true`, `false`}, "Array(UInt8)": {`[1]`, `[]`},
	}
	values := []string{
		"0", "1", "5", "-1", "01", "+1", "1.0", " 1", "1 ", "1e2", "-0", "256", "", "acme", "ACME", "b", "O'Brien", `a\b`, "a\tb", "a\nb", `trail\`, "['1']", "1,5",
		"true", "1.5", "1.50", "1.505", "0.1", "nan", "2026-06-21", "2026-6-21", "2026-06-21 04:00:00", "2026-06-21T04:00:00Z", "2026-06-21 04:00:00.123", "20260621", "1950-01-01",
		"61f0c404-5cb3-11e7-907b-a6006ad3dba0", "61F0C404-5CB3-11E7-907B-A6006AD3DBA0", "61f0c404", "127.0.0.1", "NULL", `\N`,
	}
	wraps := []string{"4294967297", "18446744073709551615", "18446744073709551616", "18446744073709551617", "340282366920938463463374607431768211457", "115792089237316195423570985008687907853269984665640564039457584007913129639937"}
	for _, it := range []string{"UInt8", "UInt16", "UInt32", "UInt64", "UInt128", "UInt256", "Int8", "Int16", "Int32", "Int64", "Int128", "Int256"} {
		lo, hi := intDomain(it)
		types[it] = []string{`"0"`, `"1"`, `"5"`, `"` + lo.String() + `"`, `"` + hi.String() + `"`}
	}
	types["Nullable(UInt64)"] = slices.Concat(types["UInt64"], []string{"null"})
	types["LowCardinality(UInt64)"] = types["UInt64"]

	tables, p := claimTables(t, types, policy.Filter{In: &claimIDs})
	eval := stream.NewRowEvaluator(env(t).types)
	admitted, lists := 0, 0
	for _, tbl := range tables {
		var good string // the first row's value, as the claim spells it
		if json.Unmarshal([]byte(tbl.rows[0]), &good) != nil {
			good = tbl.rows[0]
		}
		each := values
		if it, isInt := chsql.IntegerType(tbl.ddl); isInt {
			_, hi := intDomain(string(it))
			each = append(append([]string{hi.String()}, wraps...), values[:20]...)
		}
		for _, v := range each {
			// Alone, beside a value that matches, and repeated.
			for _, list := range [][]string{{v}, {v, good}, {good, v, v, good}} {
				claims := map[string]any{"ids": toAnys(list)}
				auth := bearer(t, claimListRole, claims)
				want := tbl.perValue(t, list)
				lists++
				admitted += len(want)
				assert.Equal(t, want, tbl.queried(t, auth), "/v1/query: %s IN %q", tbl.ddl, list)
				assert.Equal(t, want, tbl.streamed(t, eval, p, claims), "stream: %s IN %q", tbl.ddl, list)
				if len(list) == 2 {
					assert.Equal(t, want, tbl.inserted(t, auth), "insert check: %s IN %q", tbl.ddl, list)
				}
			}
		}
		for _, claims := range []map[string]any{{"ids": []any{}}, {}} {
			auth := bearer(t, claimListRole, claims)
			assert.Empty(t, tbl.queried(t, auth), "/v1/query: %s with %v", tbl.ddl, claims)
			assert.Empty(t, tbl.streamed(t, eval, p, claims), "stream: %s with %v", tbl.ddl, claims)
			assert.Empty(t, tbl.inserted(t, auth), "insert check: %s with %v", tbl.ddl, claims)
		}
	}
	require.Greater(t, admitted, lists/2, "a harness that admitted nothing would agree with itself")
	t.Logf("%d lists over %d types, %d rows admitted", lists, len(types), admitted)
}

// place is where a claim falls among a table's rows, which are in order: below
// lo they are smaller, from hi on they are larger, and one between holds the
// claim itself, or its first digits when fits is false.
type place struct {
	lo, hi int
	fits   bool // the column can hold the claim
}

func isRow(i int) place   { return place{i, i + 1, true} }
func nearRow(i int) place { return place{i, i + 1, false} } // a digit past the column's scale
func edgeRow(i int) place { return nearRow(i) }             // on the first or the last day a DateTime64 can hold
func before(i int) place  { return place{i, i, true} }
func outside(i int) place { return place{i, i, false} } // before(i), out of the column's range

// noPlace is a claim that names no value of the type, which passes no row.
var noPlace = place{lo: -1}

// admits is the rows `v op claim` admits out of n.
func (p place) admits(op string, n int) []int {
	ids := []int{}
	for i := range n {
		var ok bool
		switch op {
		case "_eq", "_in":
			ok = p.fits && i >= p.lo && i < p.hi
		case "_neq":
			ok = i < p.lo || i >= p.hi
		case "_gt":
			ok = i >= p.hi
		case "_lt":
			ok = i < p.lo
		}
		if ok && p != noPlace {
			ids = append(ids, i)
		}
	}
	return ids
}

// injected reports whether an insert that leaves v out, and so is given the
// claim, goes through.
func (c *claimListTable) injected(t *testing.T, auth string) bool {
	t.Helper()
	status, resp := postIngest(t, c.name, "application/x-ndjson", `{"id":2000}`+"\n", auth)
	require.Equal(t, http.StatusOK, status, "%v", resp)
	return resp["results"].([]any)[0].(map[string]any)["ok"] == true
}

// TestClaim_ComparesAsTheValueItNames: ClickHouse moves a claim its column
// cannot hold to a value it can. It cuts digits past the scale, moves a date or
// a time out of range to the column's end (26.3 wraps a DateTime), shifts a
// time daylight saving skips and reads "-" as a Decimal's 0. Each of those
// would admit rows the claim does not name. The place of every claim here is
// written out by hand, and every operator on every surface answers from it.
func TestClaim_ComparesAsTheValueItNames(t *testing.T) {
	t.Parallel()
	unix := []string{`"1970-01-01T00:00:00Z"`, `"1970-01-01T00:00:01Z"`, `"2026-06-21T04:00:00Z"`, `"2106-02-07T06:28:14Z"`, `"2106-02-07T06:28:15Z"`}
	utc := map[string]place{
		"1970-01-01 00:00:00": isRow(0), "1970-01-01": isRow(0), "0000000000": isRow(0), "1970-01-01T09:00:00+09:00": isRow(0),
		"2026-06-21 04:00:00": isRow(2), "2026-06-21T04:00:00": isRow(2), "2026-06-21 04:00:00.0": isRow(2), "1782014400": isRow(2), "1782014400.0": isRow(2), "2026-06-21T04:00:00Z": isRow(2), "2026-06-21T13:00:00+09:00": isRow(2),
		"2106-02-07 06:28:15": isRow(4), "4294967295": isRow(4),
		"1969-12-31 23:59:59": outside(0), "1960-01-01 00:00:00": outside(0), "0001-01-01": outside(0), "1970-01-01T00:00:00+09:00": outside(0),
		"2026-06-21": before(2), "2106-02-07 06:28:16": outside(5), "2107-01-01 00:00:00": outside(5), "4294967296": outside(5), "4294968296": outside(5), "2200-01-01T00:00:00Z": outside(5),
		"2026-06-21 04:00:00.5": nearRow(2), "1782014400.7": nearRow(2), "2026-06-21T04:00:00.999Z": nearRow(2),
		"1782014400123": noPlace, " 1782014400123": noPlace, " 1782014400": noPlace, "1782014400123456": noPlace, "0": noPlace, "": noPlace, "abc": noPlace, "2026-06-21 4:00:00": noPlace, "21.06.2026 04:00:00": noPlace, "2026-02-30 00:00:00": noPlace,
	}
	dates := map[string]place{
		"1970-01-01": isRow(0), "2026-06-21": isRow(1), "2149-06-06": isRow(2), "1960-01-01": outside(0), "1969-12-31": outside(0), "2026-06-20": before(1), "2149-06-07": outside(3), "2200-01-01": outside(3),
		"20624": noPlace, "20260621": noPlace, "2026-6-21": noPlace, "2026-06-31": noPlace, "2026-06-21 00:00:00": noPlace, "2026-06-21T00:00:00Z": noPlace, "": noPlace, "abc": noPlace,
	}
	decimals := map[string]place{
		"-1.5": isRow(0), "-1.500": isRow(0), "0": isRow(1), "1.5": isRow(2), "1.50": isRow(2), "15e-1": isRow(2), "-2": before(0), "1": before(2), "2": before(3),
		"-1.505": nearRow(0), "0.001": nearRow(1), "1.5e-3": nearRow(1), "1.505": nearRow(2), "1.509": nearRow(2), "-": noPlace, ".": noPlace, "abc": noPlace, "": noPlace,
	}
	tests := map[string]struct {
		rows   []string
		claims map[string]place
	}{
		"Decimal(9, 2)":             {[]string{`-1.5`, `0`, `1.5`}, decimals},
		"Nullable(Decimal(38, 2))":  {[]string{`-1.5`, `0`, `1.5`, `null`}, decimals},
		"Date":                      {[]string{`"1970-01-01"`, `"2026-06-21"`, `"2149-06-06"`}, dates},
		"Nullable(Date)":            {[]string{`"1970-01-01"`, `"2026-06-21"`, `"2149-06-06"`, `null`}, dates},
		"DateTime('UTC')":           {unix, utc},
		"Nullable(DateTime('UTC'))": {append(slices.Clone(unix), `null`), utc},
		"DateTime":                  {unix, utc}, // the server's zone, UTC here
		"DateTime('Europe/Berlin')": {unix, map[string]place{
			"1970-01-01 01:00:00": isRow(0), "2026-06-21 06:00:00": isRow(2), "2026-06-21T04:00:00Z": isRow(2), "1782014400": isRow(2), "2106-02-07 07:28:15": isRow(4),
			"1970-01-01 00:59:59": outside(0), "2026-06-21 04:00:00": before(2), "2106-02-07 07:28:16": outside(5), "2026-03-29 02:30:00": noPlace,
		}},
		// Go's zone tables have no gap at 00:00:30, and releases of them put Winnipeg an hour apart by 2106.
		"DateTime('America/St_Johns')": {[]string{`"2007-03-11T02:30:30Z"`, `"2007-03-11T03:30:30Z"`, `"2007-03-11T04:30:30Z"`}, map[string]place{
			"2007-03-10 23:00:30": isRow(0), "2007-03-11 00:00:30": noPlace, "2007-03-11 01:00:00": before(1), "2007-03-11 01:00:30": isRow(1), "2007-03-11 02:00:30": isRow(2), "2007-03-11T03:30:30Z": isRow(1),
		}},
		"DateTime('America/Winnipeg')": {unix, map[string]place{
			"1969-12-31 18:00:00": isRow(0), "1969-12-31 17:59:59": outside(0), "2106-02-07 00:28:16": before(3), "2106-02-07 01:28:15": isRow(4), "2106-02-07 01:28:16": outside(5), "2106-02-08 00:00:00": outside(5),
		}},
		// 02:30 on 29 March is skipped there, and on 25 October comes twice, of which ClickHouse takes the first.
		"DateTime64(0, 'Europe/Berlin')": {[]string{`"2026-03-29T00:30:00Z"`, `"2026-03-29T01:30:00Z"`, `"2026-10-25T00:30:00Z"`, `"2026-10-25T01:30:00Z"`}, map[string]place{
			"2026-03-29 01:30:00": isRow(0), "2026-03-29 02:30:00": noPlace, "2026-03-29 03:30:00": isRow(1), "2026-10-25 02:30:00": isRow(2), "2026-10-25T02:30:00+01:00": isRow(3), "1792891800": isRow(3), "2026-10-25 03:00:00": before(4),
		}},
		"DateTime64(3, 'UTC')": {[]string{`"1900-01-01 00:00:00"`, `"1900-01-01 12:00:00"`, `"2026-06-21 04:00:00.123"`, `"2299-12-31 23:59:59.999"`}, map[string]place{
			"1900-01-01 00:00:00": edgeRow(0), "1900-01-01": edgeRow(0), "1900-01-01 12:00:00.000": edgeRow(1), "2299-12-31 23:59:59.999": edgeRow(3),
			"2026-06-21 04:00:00.123": isRow(2), "2026-06-21 04:00:00.1230": isRow(2), "1782014400.123": isRow(2), "2026-06-21T04:00:00.123Z": isRow(2),
			"1899-12-31 23:59:59": outside(0), "1899-12-31 12:00:00": outside(0), "1800-01-01 00:00:00": outside(0), "0001-01-01": outside(0), "1800-01-01T00:00:00Z": outside(0),
			"1900-01-01 00:00:01": outside(1), "1900-01-02": before(2), "2299-12-30 23:59:59": before(3), "2299-12-31": outside(3), "1970-01-01 00:00:00": before(2), "0000000000": before(2), "1782014400": before(2), "2300-01-01 00:00:00": outside(4), "9999-12-31 23:59:59": outside(4),
			"2026-06-21 04:00:00.1239": nearRow(2), "1782014400.1239": nearRow(2), "1782014400123": noPlace, " 1782014400123456": noPlace, "1969-12-31T23:59:59Z": noPlace, "": noPlace,
		}},
		// 26.3 would store midnight on 1 January as 05:21:10 there, and the year's last hours in Los Angeles as 15:59:59.999.
		"DateTime64(3, 'Asia/Kolkata')": {[]string{`"1900-01-01 12:00:00"`, `"1900-01-01 18:00:00"`}, map[string]place{
			"1900-01-01": outside(0), "1900-01-01 00:00:00": outside(0), "1900-01-01 12:00:00": edgeRow(0), "1900-01-01 13:00:00": outside(1), "1900-01-02 00:00:00": before(2),
		}},
		"DateTime64(3, 'America/Los_Angeles')": {[]string{`"2299-12-31 06:00:00"`, `"2299-12-31 12:00:00"`}, map[string]place{
			"2299-12-30 23:59:59.999": before(0), "2299-12-31 11:00:00": outside(1), "2299-12-31 12:00:00": edgeRow(1), "2299-12-31 23:59:59.999": outside(2),
		}},
		"DateTime64(9, 'UTC')": {[]string{`"1970-01-01 00:00:00"`, `"2262-04-11 23:47:16.854775807"`}, map[string]place{
			"1970-01-01 00:00:00": isRow(0), "2262-04-11 23:47:16.854775807": isRow(1), "9223372036.854775807": isRow(1), "2262-04-11 23:47:16.854775806": before(1),
			"9223372036.854775808": outside(2), "2262-04-13": outside(2), "2299-12-31": outside(2), "2262-04-11 23:47:17": noPlace /* no zone settles it, and ClickHouse has no value for it */, "1677-01-01": outside(0),
		}},
		"Date32": {[]string{`"1900-01-01"`, `"2026-06-21"`, `"2299-12-31"`}, map[string]place{
			"1900-01-01": isRow(0), "2299-12-31": isRow(2), "1899-12-31": outside(0), "1800-01-01": outside(0), "2300-01-01": outside(3), "9999-12-31": outside(3),
		}},
		"Time": {[]string{`"-999:59:59"`, `"04:00:00"`, `"999:59:59"`}, map[string]place{
			"-999:59:59": isRow(0), "04:00:00": isRow(1), "999:59:59": isRow(2), "-04:00:00": before(1), "04:00:00.5": nearRow(1), "1000:00:00": noPlace, "14400": noPlace, "4:00:00": noPlace,
		}},
	}
	types := map[string][]string{}
	for ddl, tt := range tests {
		types[ddl] = tt.rows
	}
	eval := stream.NewRowEvaluator(env(t).types)
	for op, f := range map[string]policy.Filter{"_eq": {Eq: &claimIDs}, "_in": {In: &claimIDs}, "_neq": {Neq: &claimIDs}, "_gt": {Gt: &claimIDs}, "_lt": {Lt: &claimIDs}} {
		tables, p := claimTables(t, types, f)
		for _, tbl := range tables {
			n := len(tbl.rows)
			if tbl.rows[n-1] == "null" {
				n--
			}
			for v, at := range tests[tbl.ddl].claims {
				want := at.admits(op, n)
				claims := map[string]any{"ids": v}
				auth := bearer(t, claimListRole, claims)
				assert.Equal(t, want, tbl.queried(t, auth), "/v1/query: %s %s %q", tbl.ddl, op, v)
				assert.Equal(t, want, tbl.streamed(t, eval, p, claims), "stream: %s %s %q", tbl.ddl, op, v)
				if op == "_eq" || op == "_in" {
					assert.Equal(t, want, tbl.inserted(t, auth), "insert check: %s %s %q", tbl.ddl, op, v)
				}
				if op == "_eq" {
					assert.Equal(t, at.fits, tbl.injected(t, auth), "injected: %s %q", tbl.ddl, v)
				}
			}
		}
	}
}

// TestClaimList_Sizes: a claim's list keeps working at sizes past the form
// fields ClickHouse takes in a request (about 990 values) and past the text it
// parses in a filter (about 2,000 integers), with an element that fits nothing
// among them.
func TestClaimList_Sizes(t *testing.T) {
	t.Parallel()
	spell := map[string]func(i int) string{
		"UInt64": func(i int) string { return fmt.Sprintf("180000000000000%05d", i) }, // twenty digits
		"String": func(i int) string { return fmt.Sprintf("tenant-%d'%d", i, i) },
		"UUID":   func(i int) string { return fmt.Sprintf("00000000-0000-0000-0000-%012d", i) },
		"DateTime": func(i int) string {
			return fmt.Sprintf("2026-06-%02d %02d:%02d:%02d", 1+i/86400, i/3600%24, i/60%60, i%60)
		},
	}
	types := map[string][]string{}
	for ddl, f := range spell {
		types[ddl] = []string{string(mustJSON(f(0))), string(mustJSON(f(20_000)))} // in every list, in none
	}
	tables, p := claimTables(t, types, policy.Filter{In: &claimIDs})
	eval := stream.NewRowEvaluator(env(t).types)
	for _, tbl := range tables {
		for _, n := range []int{1, 900, 1_100, 3_000, 10_000} {
			list := make([]any, n)
			for i := range list {
				list[i] = spell[tbl.ddl](n - 1 - i) // the row's own value comes last
			}
			if tbl.ddl == "UInt64" && n > 1 {
				list[0], list[1] = "018000000000000000000", "36893488147419103232" // not canonical; 2^65
			}
			claims := map[string]any{"ids": list}
			auth := bearer(t, claimListRole, claims)
			assert.Equal(t, []int{0}, tbl.queried(t, auth), "/v1/query: %d %s", n, tbl.ddl)
			assert.Equal(t, []int{0}, tbl.streamed(t, eval, p, claims), "stream: %d %s", n, tbl.ddl)
			assert.Equal(t, []int{0}, tbl.inserted(t, auth), "insert check: %d %s", n, tbl.ddl)
		}
	}
}
