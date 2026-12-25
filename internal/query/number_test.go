package query

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

const (
	maxInt64   = "9223372036854775807"
	minInt64   = "-9223372036854775808"
	maxUint64  = "18446744073709551615"
	maxUint256 = "115792089237316195423570985008687907853269984665640564039457584007913129639935"
)

// TestBuild_NumberFilters pins how a caller's number reaches an integer,
// Decimal, Float or Bool column: one the column holds binds as itself, and any
// other as a comparison with one it holds. The integration test in
// internal/api checks the same rule against ClickHouse and exact arithmetic.
func TestBuild_NumberFilters(t *testing.T) {
	t.Parallel()
	type num = json.Number
	const (
		plain = "{p0:String}"
		wide  = "toDecimal256({p0:String}, 2)"
	)
	widest := strings.Repeat("9", 74) + ".99"
	tests := []struct {
		typ, op   string
		value     any
		wantOp    string
		wantExpr  string
		wantParam string
	}{
		// Held: the operator stays, and every spelling of the number is one.
		{"UInt8", "lt", num("5"), "<", plain, "5"},
		{"UInt8", "lt", "5", "<", plain, "5"},
		{"UInt8", "eq", num("255"), "=", plain, "255"},
		{"UInt8", "eq", num("1.0"), "=", plain, "1"},
		{"UInt16", "gte", num("3e2"), ">=", plain, "300"},
		{"UInt16", "gte", "3E+2", ">=", plain, "300"},
		{"UInt8", "eq", "+05", "=", plain, "5"},
		{"UInt8", "neq", num("-0"), "!=", plain, "0"},
		{"UInt8", "eq", num("0e999999999999999999999"), "=", plain, "0"},
		{"Int8", "gt", num("-128"), ">", plain, "-128"},
		{"UInt64", "eq", num(maxUint64), "=", plain, maxUint64},
		{"UInt256", "lte", num(maxUint256), "<=", plain, maxUint256},
		{"Decimal(9, 2)", "eq", num("12.5"), "=", plain, "12.50"},
		{"Decimal(9, 2)", "eq", num("-0.0100"), "=", plain, "-0.01"},
		{"Decimal(9, 9)", "eq", ".5", "=", plain, "0.500000000"},
		{"Nullable(Int8)", "lt", num("5"), "<", plain, "5"},

		// Past the column's largest value.
		{"UInt8", "eq", num("300"), ">", plain, "255"},
		{"UInt8", "neq", num("300"), "<=", plain, "255"},
		{"UInt8", "gt", num("300"), ">", plain, "255"},
		{"UInt8", "gte", num("300"), ">", plain, "255"},
		{"UInt8", "lt", num("300"), "<=", plain, "255"},
		{"UInt8", "lte", "300", "<=", plain, "255"},
		{"Int32", "lt", num("3000000000"), "<=", plain, "2147483647"},
		{"Int64", "lt", num("9223372036854775808"), "<=", plain, maxInt64},
		{"UInt64", "gt", num("18446744073709551616"), ">", plain, maxUint64},
		{"LowCardinality(Nullable(UInt64))", "eq", num("18446744073709551616"), ">", plain, maxUint64},
		{"SimpleAggregateFunction(max, UInt64)", "lt", num("1e999999999999999999999"), "<=", plain, maxUint64},
		{"UInt256", "lt", num("1e80"), "<=", plain, maxUint256},

		// Below its smallest.
		{"UInt8", "eq", num("-1"), ">", plain, "255"},
		{"UInt8", "neq", num("-1"), "<=", plain, "255"},
		{"UInt8", "gt", num("-1"), ">=", plain, "0"},
		{"UInt8", "gte", num("-0.5"), ">=", plain, "0"},
		{"UInt8", "lt", num("-1"), "<", plain, "0"},
		{"UInt8", "lte", num("-1e999999999999999999999"), "<", plain, "0"},
		{"Int64", "gt", num("-9223372036854775809"), ">=", plain, minInt64},

		// Between two of its values: by the one below.
		{"UInt8", "eq", num("1.5"), ">", plain, "255"},
		{"UInt8", "neq", num("1.5"), "<=", plain, "255"},
		{"UInt8", "gt", num("1.5"), ">", plain, "1"},
		{"UInt8", "gte", num("1.5"), ">", plain, "1"},
		{"UInt8", "lt", num("1.5"), "<=", plain, "1"},
		{"UInt8", "lte", "1.5", "<=", plain, "1"},
		{"Int8", "lt", num("-1.5"), "<=", plain, "-2"},
		{"Int8", "lt", num("1e-999999999999999999999"), "<=", plain, "0"},
		{"Int8", "gt", num("-1e-9"), ">", plain, "-1"},
		{"Decimal(9, 2)", "lt", num("1.505"), "<=", plain, "1.50"},
		{"Decimal(9, 2)", "gte", num("-1.505"), ">", plain, "-1.51"},

		// Past a Decimal's declared digits, which a stored sum can pass too.
		{"Decimal(9, 2)", "gt", num("15000000"), ">", wide, "15000000.00"},
		{"Decimal(9, 2)", "eq", num("1.505"), ">", wide, widest},
		{"Decimal(9, 2)", "lt", num("1e80"), "<=", wide, widest},
		{"Decimal(9, 2)", "lt", num("-1e80"), "<", wide, "-" + widest},

		// A boolean is 1 or 0 on a number, itself on a Bool.
		{"UInt8", "eq", true, "=", plain, "1"},
		{"Decimal(9, 2)", "neq", false, "!=", plain, "0.00"},
		{"Nullable(Float64)", "gt", false, ">", plain, "0"},
		{"Bool", "eq", true, "=", plain, "true"},
		{"Bool", "eq", num("1"), "=", plain, "1"},
		{"Bool", "lt", num("2"), "<=", plain, "1"},

		// Text that is no number is ClickHouse's to refuse.
		{"UInt8", "eq", "abc", "=", plain, "abc"},
		{"UInt8", "eq", "", "=", plain, ""},
		{"UInt8", "eq", ".", "=", plain, "."},
		{"UInt8", "eq", " 1", "=", plain, " 1"},
		{"UInt8", "eq", "0x10", "=", plain, "0x10"},
		{"UInt8", "eq", "1_0", "=", plain, "1_0"},

		// like compares text, and any other type keeps the caller's digits.
		{"UInt8", "like", num("300"), "LIKE", plain, "300"},
		{"Float64", "lt", num("1.50"), "<", plain, "1.50"},
		{"String", "eq", num("1.0"), "=", plain, "1.0"},
	}
	for _, tt := range tests {
		text, err := chScalarText(tt.value)
		require.NoError(t, err)
		t.Run(tt.typ+" "+tt.op+" "+text, func(t *testing.T) {
			t.Parallel()
			schema := &discovery.TableSchema{Name: "t", Columns: []discovery.Column{{Name: "c", Type: tt.typ}}}
			res, err := Build("t", &StructuredQuery{Columns: []string{"c"}, Filters: []Filter{{Column: "c", Op: tt.op, Value: tt.value}}}, schema, nil, 0, DefaultMaxRows)
			require.NoError(t, err)
			b, err := res.Bind()
			require.NoError(t, err)
			assert.Equal(t, "SELECT `c` FROM `t` WHERE `c` "+tt.wantOp+" "+tt.wantExpr+" LIMIT 10000", b.SQL)
			assert.Equal(t, []Param{{Name: "p0", Value: tt.wantParam}}, b.Params)
		})
	}
}

// TestBuild_NumberFilterStillRefused: a value with no text form is Bind's to
// refuse on a number column as on any other.
func TestBuild_NumberFilterStillRefused(t *testing.T) {
	t.Parallel()
	for _, v := range []any{nil, []any{"1"}, map[string]any{}} {
		for _, op := range []string{"eq", "lt"} {
			res, err := Build("clicks", &StructuredQuery{Columns: []string{"page"}, Filters: []Filter{{Column: "count", Op: op, Value: v}}}, testSchema(), nil, 0, DefaultMaxRows)
			require.NoError(t, err)
			_, err = res.Bind()
			require.Error(t, err)
		}
	}
}

// TestBuild_InListComparesNumbersAsEqDoes: accurateCastOrNull truncates to a
// Decimal, so 1.505 would match a stored 1.50, and refuses 1.0 for an integer.
func TestBuild_InListComparesNumbersAsEqDoes(t *testing.T) {
	t.Parallel()
	schema := &discovery.TableSchema{Name: "t", Columns: []discovery.Column{{Name: "d", Type: "Decimal(9, 2)"}, {Name: "s", Type: "String"}, {Name: "u", Type: "UInt8"}, {Name: "f", Type: "Float64"}, {Name: "b", Type: "Bool"}}}
	vals := []any{json.Number("1.505"), "2.50", "1.505", "abc", json.Number("1.5")}
	res, err := Build("t", &StructuredQuery{Columns: []string{"d"}, Filters: []Filter{
		{Column: "d", Op: "in", Value: vals},
		{Column: "d", Op: "in", Value: []any{json.Number("1.505")}},
		{Column: "s", Op: "in", Value: vals},
		{Column: "u", Op: "in", Value: []any{json.Number("1.0"), "2e1", true, json.Number("1.5"), json.Number("256"), json.Number("-1"), "abc"}},
		{Column: "f", Op: "in", Value: []any{false, json.Number("1.50"), "nan"}},
		{Column: "b", Op: "in", Value: []any{true, json.Number("0.0"), json.Number("2")}},
		{Column: "d", Op: "in", Value: []any{json.Number("10000000")}},
	}}, schema, nil, 0, DefaultMaxRows)
	require.NoError(t, err)
	b, err := res.Bind()
	require.NoError(t, err)
	assert.Equal(t, []Table{
		{Name: "_p0", Data: rowBinary("2.50", "abc", "1.50"), Rows: 3},
		{Name: "_p1"},
		{Name: "_p2", Data: rowBinary("1.505", "2.50", "1.505", "abc", "1.5"), Rows: 5},
		{Name: "_p3", Data: rowBinary("1", "20", "1", "abc"), Rows: 4},
		{Name: "_p4", Data: rowBinary("0", "1.50", "nan"), Rows: 3},
		{Name: "_p5", Data: rowBinary("true", "0"), Rows: 2},
		{Name: "_p6", Data: rowBinary("10000000.00"), Rows: 1},
	}, b.Tables)
	assert.Equal(t, json.Number("1.505"), vals[0], "the caller's list is left as it was")
}

// TestBuild_NumberFilterCannotWidenThePolicy: the comparison a caller's number
// becomes is ANDed with the role's row filter, whose claim keeps its strict
// cast, so a claim the column cannot hold still matches nothing.
func TestBuild_NumberFilterCannotWidenThePolicy(t *testing.T) {
	t.Parallel()
	for _, claim := range []string{"5", "18446744073709551621", "1.5", "-1"} {
		perms := permsFiltering(map[string]policy.Filter{"count": {Eq: new(claim)}}, nil)
		for op, want := range map[string]string{"neq": "<=", "lt": "<=", "lte": "<=", "gt": ">", "gte": ">", "eq": ">"} {
			res, err := Build("clicks", &StructuredQuery{Columns: []string{"page"}, Filters: []Filter{{Column: "count", Op: op, Value: json.Number("1e30")}}}, testSchema(), perms, 0, DefaultMaxRows)
			require.NoError(t, err)
			sql, params := bindTexts(t, res)
			assert.Equal(t, "SELECT `page` FROM `clicks` WHERE (`count` = "+chsql.StrictInt("{p0:String}", "UInt64")+") AND `count` "+want+" {p1:String} LIMIT 10000", sql)
			assert.Equal(t, []string{claim, maxUint64}, params)
		}
	}
}

// TestUnixSeconds: a JSON number on a DateTime column is Unix seconds however
// short, where a string of digits stays a calendar date.
func TestUnixSeconds(t *testing.T) {
	t.Parallel()
	for in, want := range map[any]string{
		json.Number("0"):             "0000000000",
		json.Number("1"):             "0000000001",
		json.Number("20260621"):      "0020260621",
		json.Number("0.5"):           "0000000000.5",
		json.Number("1782014400"):    "1782014400",
		json.Number("1782014400.5"):  "1782014400.5",
		json.Number("1782014400123"): "1782014400123",
		json.Number("-1"):            "-1",
		json.Number("1e3"):           "1e3",
		"20260621":                   "20260621",
	} {
		b, err := (&BuildResult{SQL: "SELECT ?", Params: []any{conversionFor("DateTime").scalar(in)}}).Bind()
		require.NoError(t, err)
		assert.Equal(t, []string{want}, paramValues(b), "%v", in)
		c := conversionFor("DateTime")
		assert.Equal(t, []any{c.scalar(in).(convertedParam).Value}, c.elements([]any{in}), "%v in a list", in)
	}
}

// TestBuild_ClaimListBindsAsOneTable: a policy's _in list is one external
// table, whatever its length, that admits what a parameter per value did.
func TestBuild_ClaimListBindsAsOneTable(t *testing.T) {
	t.Parallel()
	for col, want := range map[string]string{
		"count": "(SELECT " + chsql.StrictInt("v", "UInt64") + " FROM _p0)",
		"page":  "arrayConcat((SELECT groupArray(v) FROM _p0))",
	} {
		p := &policy.Policy{Tables: map[string]policy.TablePolicy{
			"clicks": {"viewer": {Select: &policy.SelectPermissions{Filter: map[string]policy.Filter{col: {In: new("{{ jwt.ids }}")}}}}},
		}}
		perms := policy.Evaluate(p, "viewer", "clicks", "select", map[string]any{"ids": []any{"1", "", "1 OR 1=1"}})
		res, err := Build("clicks", &StructuredQuery{Columns: Columns{"page"}}, testSchema(), perms, 0, DefaultMaxRows)
		require.NoError(t, err)
		b, err := res.Bind()
		require.NoError(t, err)
		assert.Equal(t, "SELECT `page` FROM `clicks` WHERE (`"+col+"` IN "+want+") LIMIT 10000", b.SQL)
		assert.Empty(t, b.Params)
		assert.Equal(t, []Table{{Name: "_p0", Data: []byte("\x011\x00\x081 OR 1=1"), Rows: 3}}, b.Tables)
	}
}

// TestBind_ClaimListPastTheFold: past 1 MiB ClickHouse keeps the list no
// constant, and a type other than a String then matches too few rows.
func TestBind_ClaimListPastTheFold(t *testing.T) {
	t.Parallel()
	bind := func(typ string, n int) error {
		vals := make([]string, n)
		for i := range vals {
			vals[i] = "2026-06-21"
		}
		_, err := (&BuildResult{SQL: "SELECT 1 WHERE `c` IN ?", Params: []any{chsql.ListParam{Values: vals, Type: typ}}}).Bind()
		return err
	}
	for _, typ := range []string{"Date", "Nullable(FixedString(10))", "Enum8('2026-06-21' = 1)"} {
		require.NoError(t, bind(typ, 54_000), typ)
		require.EqualError(t, bind(typ, 58_000), "the role's _in list is too long to query with: 58000 values", typ)
	}
	for _, typ := range []string{"String", "LowCardinality(Nullable(String))", "UInt64", "DateTime('UTC')"} {
		require.NoError(t, bind(typ, 200_000), typ)
	}
}
