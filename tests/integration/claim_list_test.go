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
// claimListRole each of them through f on v, reads and inserts alike.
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
		p.Tables[tbl.name] = policy.TablePolicy{claimListRole: {
			Select: &policy.SelectPermissions{Filter: filter},
			Insert: &policy.InsertPermissions{Check: filter},
		}}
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
// one parameter per value, each integer through the strict cast and without
// the claims no value equals (TestClaim_ExtraDigitsMatchNothing). A refusal
// admits nothing.
func (c *claimListTable) perValue(t *testing.T, list []string) []int {
	t.Helper()
	it, isInt := chsql.IntegerType(c.ddl)
	list = chsql.UsableClaims(c.ddl, "in", list)
	if len(list) == 0 {
		return []int{}
	}
	q := url.Values{"database": {testCHDatabase}}
	args := make([]string, len(list))
	for i, v := range list {
		args[i] = fmt.Sprintf("{p%d:String}", i)
		q.Set(fmt.Sprintf("param_p%d", i), chsql.EscapeStringParam(v))
		if isInt {
			args[i] = chsql.StrictInt(args[i], it)
		}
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

// TestClaim_ExtraDigitsMatchNothing: ClickHouse cuts a claim's digits past the
// column's scale, and reads "-" as a Decimal's 0, so each of these claims
// would match a row that holds another value. None does, on any surface.
func TestClaim_ExtraDigitsMatchNothing(t *testing.T) {
	t.Parallel()
	types := map[string][]string{
		"Decimal(9, 2)": {`1.5`, `0`, `-1.5`}, "Nullable(Decimal(38, 2))": {`1.5`, `0`, `-1.5`, `null`},
		"DateTime": {`"2026-06-21 04:00:00"`}, "DateTime64(3)": {`"2026-06-21 04:00:00.123"`, `"2026-06-21 04:00:00"`},
	}
	decimal := map[string][]int{
		"1.5": {0}, "1.50": {0}, "15e-1": {0}, "0": {1}, "-1.500": {2},
		"1.505": {}, "1.509": {}, "-1.505": {}, "0.001": {}, "1.5e-3": {}, "-": {}, ".": {}, "abc": {},
	}
	claims := map[string]map[string][]int{
		"Decimal(9, 2)": decimal, "Nullable(Decimal(38, 2))": decimal,
		"DateTime": {"2026-06-21 04:00:00": {0}, "2026-06-21 04:00:00.5": {}, "2026-06-21 04:00:00.999": {}, "1782014400": {0}, "1782014400.7": {}, "1782014400123456": {}},
		"DateTime64(3)": {
			"2026-06-21 04:00:00.123": {0}, "2026-06-21 04:00:00.1230": {0}, "2026-06-21 04:00:00.1239": {}, "2026-06-21 04:00:00.0001": {},
			"1782014400.123": {0}, "1782014400.1239": {}, "1782014400123456": {},
		},
	}
	eval := stream.NewRowEvaluator(env(t).types)
	for op, f := range map[string]policy.Filter{"_eq": {Eq: &claimIDs}, "_in": {In: &claimIDs}} {
		tables, p := claimTables(t, types, f)
		for _, tbl := range tables {
			for v, want := range claims[tbl.ddl] {
				claims := map[string]any{"ids": v}
				auth := bearer(t, claimListRole, claims)
				assert.Equal(t, want, tbl.queried(t, auth), "/v1/query: %s %s %q", tbl.ddl, op, v)
				assert.Equal(t, want, tbl.streamed(t, eval, p, claims), "stream: %s %s %q", tbl.ddl, op, v)
				assert.Equal(t, want, tbl.inserted(t, auth), "insert check: %s %s %q", tbl.ddl, op, v)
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
