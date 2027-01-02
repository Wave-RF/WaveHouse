package chsql

import (
	"slices"
	"strings"
	"testing"
)

// compare is Compare's answer as text: "<op> <value>…", or "" when no row
// passes.
func compare(colType, op string, claims ...string) string {
	op, values := ClaimTypeOf(colType).Compare(op, claims)
	if len(values) == 0 {
		return ""
	}
	return strings.Join(append([]string{op}, values...), " ")
}

func TestClaimType_Compare(t *testing.T) {
	t.Parallel()
	tests := []struct {
		types []string
		same  []string          // compares as it is written, whatever the operator
		as    map[string]string // compares as this value, whatever the operator
		cut   map[string]string // has a digit too many: "=" and "in" match nothing, the others use this value
		below []string          // before the column's range, whose first value is min
		above []string          // after it, whose last value is max
		never []string          // compares with nothing
		min   string
		max   string
	}{
		{
			types: []string{"Decimal(9, 2)", "Nullable(Decimal(38, 2))", "SimpleAggregateFunction(sum, Decimal(76, 2))"},
			same:  []string{"1.5", "1.50", "+1.50", "-1.5000", ".5", "1.", "0", "-0.000", "0e9", "15e-1", "150e-2", "0.0015e3", "1.5e0", "1E2", "12345678901", "1e99999999999999999999"},
			cut: map[string]string{
				"1.505": "1.505", "-1.505": "-1.505", "1.5049999999999999999999999999999999999999": "1.5049999999999999999999999999999999999999", "0.001": "0.001",
				"1505e-3": "1505e-3", "1.5e-2": "1.5e-2", "100e-5": "100e-5", "1e-99999999999999999999": "1e-99999999999999999999",
			},
			never: []string{"", "-", ".", "+", "-.", "e5", "..", "abc", "nan", "inf", "0x1", "1_0", " 1.5", "1.5 ", "1.5\n", "1.5.5", "1,5", "1e", "1e1.5", "१"},
		},
		{types: []string{"Decimal(18, 0)"}, same: []string{"1", "1.0", "1e3"}, cut: map[string]string{"1.5": "1.5"}, never: []string{"-"}},
		{
			types: []string{"Date", "Nullable(Date)", "LowCardinality(Nullable(Date))"},
			same:  []string{"1970-01-01", "2026-06-21", "2024-02-29", "2149-06-06"},
			below: []string{"1969-12-31", "1960-01-01", "0001-01-01", "0000-01-01"}, min: "1970-01-01",
			above: []string{"2149-06-07", "9999-12-31"}, max: "2149-06-06",
			never: []string{"", "0", "20624", "20260621", "2026-6-21", "2026-06-31", "2026-02-29", "2026-06-21 00:00:00", "2026-06-21T00:00:00Z", " 2026-06-21", "2026-06-21\n", "21.06.2026", "abc"},
		},
		{
			types: []string{"Date32"}, same: []string{"1900-01-01", "1950-07-01", "2299-12-31"},
			below: []string{"1899-12-31"}, min: "1900-01-01", above: []string{"2300-01-01"}, max: "2299-12-31",
		},
		{
			types: []string{"DateTime('UTC')", "Nullable(DateTime('UTC'))", "LowCardinality(DateTime('UTC'))"},
			// A local time past the range is ClickHouse's to place, up to the years a DateTime64 lacks.
			same: []string{"1970-01-01 00:00:00", "2026-06-21 04:00:00", "2106-02-07 06:28:15", "0000000000", "1782014400", "4294967295", "1969-12-31 23:59:59", "2106-02-07 06:28:16", "2107-01-01 00:00:00", "1900-01-01 00:00:00", "2299-12-31 23:59:59"},
			as: map[string]string{
				"1960-01-01": "1960-01-01 00:00:00", "2026-06-21": "2026-06-21 00:00:00", "2026-06-21T04:00:00": "2026-06-21 04:00:00", "2026-06-21 04:00:00.000": "2026-06-21 04:00:00", "1782014400.0": "1782014400", "999999999": "0999999999",
				"2026-06-21T04:00:00Z": "1782014400", "2026-06-21T04:00:00.0Z": "1782014400", "2026-06-21T13:00:00+09:00": "1782014400", "2026-06-21 00:00:00-04:00": "1782014400", "1970-01-01T00:00:00Z": "0000000000",
			},
			cut:   map[string]string{"2026-06-21 04:00:00.5": "2026-06-21 04:00:00", "2026-06-21T04:00:00.999Z": "1782014400", "1782014400.7": "1782014400"},
			below: []string{"1899-12-31 23:59:59", "1969-12-31T23:59:59.9Z", "0001-01-01 00:00:00", "1970-01-01T00:00:00+09:00"}, min: "0000000000",
			above: []string{"2300-01-01 00:00:00", "9999-12-31", "2106-02-07T06:28:15-01:00", "4294967296", "9999999999"}, max: "4294967295",
			never: []string{
				"", "0", "-1", "17820144", "17820144001", "1782014400123", "1782014400123456", "1782014400123456789", " 1782014400123", " 1782014400", "1782014400 ", "+1782014400", "-1782014400", "1e9", "20260621", "20260621040000",
				" 2026-06-21 04:00:00", "2026-06-21 04:00:00\n", "2026-06-21\t04:00:00", "2026-06-21 04:00", "2026-06-21 4:00:00", "2026-06-21 24:00:00", "2026-06-21 23:59:60", "2026-06-21 04:00:00.", "2026-06-21 04:00:00 UTC", "2026-06-21 04:00:00z", "2026-06-21T04:00:00+0900", "2026-06-21T04:00:00+24:00", "2026-06-21T04:00:00+25:00", "2026-06-21Z",
				"2026-02-29 00:00:00", "2026-13-01 00:00:00", "21.06.2026 04:00:00", "06/21/2026", "Jun 21 2026", "٢٠٢٦-٠٦-٢١", "now", "abc", "NULL",
			},
		},
		{
			types: []string{"DateTime64(3, 'UTC')", "Nullable(DateTime64(3, 'UTC'))"},
			same:  []string{"2026-06-21 04:00:00.123", "2299-12-30 23:59:59.999", "1782014400.123"},
			as: map[string]string{
				"1900-01-02 00:00:00": "1900-01-02 00:00:00.0", "2026-06-21": "2026-06-21 00:00:00.0", "2026-06-21 04:00:00.120000000000": "2026-06-21 04:00:00.12", "2026-06-21T04:00:00.123Z": "1782014400.123", "2026-06-21T13:00:00+09:00": "1782014400.0",
				"1782014400": "1782014400.0", "0000000000": "0000000000.0", "2286-11-20T17:46:39Z": "9999999999.0",
			},
			cut: map[string]string{
				"2026-06-21 04:00:00.1239": "2026-06-21 04:00:00.123", "2026-06-21T04:00:00.1239Z": "1782014400.123", "2026-06-21 04:00:00.0001": "2026-06-21 04:00:00.000", "1782014400.0001": "1782014400.000",
				"1900-01-01": "1900-01-01 00:00:00.0", "1900-01-01 23:59:59.999": "1900-01-01 23:59:59.999", "2299-12-31": "2299-12-31 00:00:00.0", "2299-12-31 23:59:59.999": "2299-12-31 23:59:59.999", // 26.3 can store these as another time
			},
			below: []string{"1899-12-31 23:59:59", "1899-12-31 12:00:00", "0001-01-01 00:00:00", "1800-01-01T00:00:00Z"}, min: "1900-01-01 00:00:00.0",
			above: []string{"2300-01-01 00:00:00", "9999-12-31 23:59:59", "2400-01-01T00:00:00Z"}, max: "2299-12-31 23:59:59.999",
			// An instant ClickHouse has no one spelling for, and years only 26.8 and 26.10 store.
			never: []string{"1969-12-31T23:59:59Z", "2286-11-20T17:46:40Z", "2300-01-01T00:00:00Z", "1899-12-31T00:00:00Z", "1782014400123", "1782014400123456", "0", "abc"},
		},
		{
			types: []string{"DateTime64(0, 'UTC')"}, as: map[string]string{"1782014400": "1782014400.0"}, cut: map[string]string{"1782014400.5": "1782014400.0", "2026-06-21 04:00:00.5": "2026-06-21 04:00:00.0"},
			below: []string{"1899-12-31"}, min: "1900-01-01 00:00:00.0", above: []string{"2300-01-01"}, max: "2299-12-31 23:59:59.0",
		},
		{
			types: []string{"DateTime64(9, 'UTC')"},
			same:  []string{"2262-04-11 23:47:16.854775807", "2262-04-11 23:47:16.854775808", "9223372036.854775807"},
			as:    map[string]string{"2262-04-11 23:47:17": "2262-04-11 23:47:17.0", "2262-04-12": "2262-04-12 00:00:00.0"},
			cut:   map[string]string{"9223372035.0000000001": "9223372035.000000000"},
			below: []string{"1899-12-31"}, min: "1900-01-01 00:00:00.0",
			above: []string{"2262-04-13", "2262-04-11T23:47:16.9Z", "9223372036.854775808", "9999999999", "2299-01-01"}, max: "9223372036.854775807",
		},
		{
			types: []string{"Time"}, same: []string{"04:00:00", "-04:00:00", "100:00:00", "999:59:59", "-999:59:59"}, as: map[string]string{"04:00:00.0": "04:00:00"},
			cut: map[string]string{"04:00:00.5": "04:00:00"}, never: []string{"", "4:00:00", "1000:00:00", "04:60:00", "04:00", "14400", "+04:00:00", " 04:00:00", "2026-06-21 04:00:00"},
		},
		{types: []string{"Time64(3)"}, same: []string{"04:00:00", "-04:00:00.123"}, cut: map[string]string{"04:00:00.1239": "04:00:00.123"}},
		{
			// These compare a claim as it stands: an integer through its Cast, the rest as ClickHouse reads it.
			types: []string{"", "String", "FixedString(4)", "UInt64", "Float64", "Bool", "UUID", "Enum8('1.505' = 1)", "Array(Decimal(9, 2))", "Tuple(Decimal(9, 2))", "Array(DateTime)", "Map(String, Date)"},
			same:  []string{"1.505", "2026-06-21 04:00:00.5", "1960-01-01", "-", "", "abc"},
		},
		{
			// No zone, or no name for one: only an instant compares.
			types: []string{"DateTime", "DateTime('')", `DateTime('UTC\') OR (1')`}, same: []string{"1782014400"}, as: map[string]string{"2026-06-21T04:00:00Z": "1782014400"},
			never: []string{"2026-06-21 04:00:00", "2026-06-21", "1960-01-01"},
		},
		// A spelling system.columns never has: no claim is read under a scale that is a guess.
		{types: []string{"Decimal", "Decimal(9)", "DateTime64", "Time64"}, never: []string{"1", "1.5", "2026-06-21 04:00:00", "1782014400", "04:00:00"}},
	}
	for _, tt := range tests {
		for _, typ := range tt.types {
			for _, op := range []string{"=", "in", "!=", ">", "<"} {
				want := func(claim, want string) {
					t.Helper()
					if got := compare(typ, op, claim); got != want {
						t.Errorf("%s %s %q: got %q, want %q", typ, op, claim, got, want)
					}
				}
				for _, claim := range tt.same {
					want(claim, op+" "+claim)
				}
				for claim, as := range tt.as {
					want(claim, op+" "+as)
				}
				for claim, as := range tt.cut {
					want(claim, map[bool]string{false: op + " " + as}[op == "=" || op == "in"])
				}
				for _, claim := range tt.below {
					want(claim, map[string]string{">": ">= " + tt.min, "!=": ">= " + tt.min}[op])
				}
				for _, claim := range tt.above {
					want(claim, map[string]string{"<": "<= " + tt.max, "!=": "<= " + tt.max}[op])
				}
				for _, claim := range tt.never {
					want(claim, "")
				}
			}
		}
	}
}

// TestClaimType_CompareLists: "in" keeps the claims the column can hold, the
// caller's list is left as it was, and no other operator takes a list.
func TestClaimType_CompareLists(t *testing.T) {
	t.Parallel()
	list := []string{"1.5", "1.505", "abc", "2", "-"}
	before := slices.Clone(list)
	if got := compare("Decimal(9, 2)", "in", list...); got != "in 1.5 2" {
		t.Errorf("got %q", got)
	}
	if !slices.Equal(list, before) {
		t.Errorf("the caller's list changed: %q", list)
	}
	if got := compare("Decimal(9, 2)", ">", "1", "2"); got != "" {
		t.Errorf("got %q", got)
	}
	if got := compare("DateTime('UTC')", "in", "1899-12-31", "2026-06-21T04:00:00Z", "2200-01-01T00:00:00Z", "2026-06-21"); got != "in 1782014400 2026-06-21 00:00:00" {
		t.Errorf("got %q", got)
	}
}

// TestClaimType_Cast: an integer and a time compare through a cast that is
// NULL when it does not read back as the claim. An element of an IN is cast to
// the column's own type, a single time to one that also holds the times past a
// DateTime's ends. A zone that isn't a name never reaches the SQL.
func TestClaimType_Cast(t *testing.T) {
	t.Parallel()
	timeCast := func(typ string) string {
		cast := "accurateCastOrNull({p0:String}, '" + typ + "')"
		return "if(position({p0:String}, '-') = 0 OR substring(toString(" + cast + "), 1, 19) = substring({p0:String}, 1, 19), " + cast + ", NULL)"
	}
	for typ, want := range map[string][2]string{
		"DateTime('Asia/Tokyo')":                      {timeCast(`DateTime64(0, \'Asia/Tokyo\')`), timeCast(`DateTime(\'Asia/Tokyo\')`)},
		"LowCardinality(Nullable(DateTime('UTC')))":   {timeCast(`DateTime64(0, \'UTC\')`), timeCast(`DateTime(\'UTC\')`)},
		"Nullable(DateTime64(3, 'America/St_Johns'))": {timeCast(`DateTime64(3, \'America/St_Johns\')`), timeCast(`DateTime64(3, \'America/St_Johns\')`)},
		"DateTime":                 {timeCast("DateTime64(0)"), timeCast("DateTime")},
		"DateTime64(6)":            {timeCast("DateTime64(6)"), timeCast("DateTime64(6)")},
		`DateTime('UTC\') OR (1')`: {timeCast("DateTime64(0)"), timeCast("DateTime")},
		"SimpleAggregateFunction(max, Nullable(Int8))": {StrictInt("{p0:String}", "Int8"), StrictInt("{p0:String}", "Int8")},
		"String":        {"{p0:String}", "{p0:String}"},
		"Decimal(9, 2)": {"{p0:String}", "{p0:String}"},
		"Date":          {"{p0:String}", "{p0:String}"},
		"Time64(3)":     {"{p0:String}", "{p0:String}"},
		"":              {"{p0:String}", "{p0:String}"},
	} {
		for i, element := range []bool{false, true} {
			if got := ClaimTypeOf(typ).Cast("{p0:String}", element); got != want[i] {
				t.Errorf("%s, element %v: got %s, want %s", typ, element, got, want[i])
			}
		}
	}
}

func TestWithZone(t *testing.T) {
	t.Parallel()
	for typ, want := range map[string]string{
		"DateTime": "DateTime('Asia/Tokyo')", "Nullable(DateTime)": "Nullable(DateTime('Asia/Tokyo'))", "LowCardinality(Nullable(DateTime))": "LowCardinality(Nullable(DateTime('Asia/Tokyo')))",
		"DateTime64(3)": "DateTime64(3, 'Asia/Tokyo')", "SimpleAggregateFunction(max, DateTime64(9))": "SimpleAggregateFunction(max, DateTime64(9, 'Asia/Tokyo'))",
		"DateTime('UTC')": "DateTime('UTC')", "DateTime64(3, 'UTC')": "DateTime64(3, 'UTC')", "Date": "Date", "String": "String", "": "", "Array(DateTime)": "Array(DateTime)", "Enum8('DateTime' = 1)": "Enum8('DateTime' = 1)",
	} {
		if got := WithZone(typ, "Asia/Tokyo"); got != want {
			t.Errorf("WithZone(%q) = %q, want %q", typ, got, want)
		}
		if got := WithZone(typ, ""); got != typ {
			t.Errorf("WithZone(%q, \"\") = %q", typ, got)
		}
	}
}
