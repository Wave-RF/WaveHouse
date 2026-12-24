package chsql

import (
	"slices"
	"strings"
	"testing"
)

func TestUsableClaims(t *testing.T) {
	t.Parallel()
	tests := []struct {
		types        []string
		held, cut    []string // cut: digits past the scale, so no value equals it
		notComparing []string // left out whatever the operator
	}{
		{
			types: []string{"Decimal(9, 2)", "Nullable(Decimal(38, 2))", "SimpleAggregateFunction(sum, Decimal(76, 2))"},
			held:  []string{"1.5", "1.50", "+1.50", "-1.5000", ".5", "1.", "0", "-0.000", "0e9", "15e-1", "150e-2", "0.0015e3", "1.5e0", "1E2", "12345678901", "1e99999999999999999999"},
			cut:   []string{"1.505", "-1.505", "1.5049999999999999999999999999999999999999", "0.001", "1505e-3", "1.5e-2", "1e-3", "100e-5", "1e-99999999999999999999"},
			notComparing: []string{
				"", "-", ".", "+", "-.", "e5", "..", "abc", "nan", "inf", "0x1", "1_0", " 1.5", "1.5 ", "1.5.5", "1,5", "1e", "1e1.5", "१",
			},
		},
		{types: []string{"Decimal(18, 0)"}, held: []string{"1", "1.0", "1e3"}, cut: []string{"1.5"}, notComparing: []string{"-"}},
		{
			types: []string{"DateTime", "DateTime('Asia/Tokyo')", "LowCardinality(DateTime)", "DateTime64(0)", "Time"},
			held:  []string{"2026-06-21 04:00:00", "2026-06-21 04:00:00.0", "2026-06-21", "1782014400", "1782014400000", "21.06.2026 04:00:00", "2026.06.21", "20260621040059", "", "abc"},
			cut:   []string{"2026-06-21 04:00:00.5", "2026-06-21T04:00:00.5Z", "1782014400.7", "1782014400001", "04:00:00.5"},
		},
		{
			types: []string{"DateTime64(3)", "Nullable(DateTime64(3, 'UTC'))", "Time64(3)"},
			held:  []string{"2026-06-21 04:00:00.123", "2026-06-21 04:00:00.123000", "2026-06-21T04:00:00.123+09:00", "1782014400.123", "1782014400123", "1782014400123000", "04:00:00.123"},
			cut: []string{
				"2026-06-21 04:00:00.1239", "2026-06-21T04:00:00.1239Z", "2026-06-21T04:00:00.1239+09:00", "20260621T040000.1239", "21.06.2026 04:00:00.1239",
				" 2026-06-21 04:00:00.1239 ", "2026-06-21 4:00:00.1239 AM", "1782014400.1239", "1782014400123456", "1782014400123456789", "4:00:00.1239",
			},
		},
		{
			types: []string{"", "String", "UInt64", "Float64", "Bool", "Date", "Enum8('1.505' = 1)", "Array(Decimal(9, 2))", "Tuple(Decimal(9, 2))"},
			held:  []string{"1.505", "2026-06-21 04:00:00.5", "-", "", "abc"},
		},
	}
	for _, tt := range tests {
		for _, typ := range tt.types {
			for _, op := range []string{"=", "in", "!=", ">", "<"} {
				want := func(v string, usable bool) {
					t.Helper()
					if got := UsableClaims(typ, op, []string{v}); (len(got) == 1) != usable {
						t.Errorf("%s %s %q: usable %v, want %v", typ, op, v, len(got) == 1, usable)
					}
				}
				for _, v := range tt.held {
					want(v, true)
				}
				for _, v := range tt.cut {
					want(v, op != "=" && op != "in")
				}
				for _, v := range tt.notComparing {
					want(v, false)
				}
			}
		}
	}

	list := []string{"1.5", "1.505", "abc", "2", "-"}
	before := slices.Clone(list)
	if got := UsableClaims("Decimal(9, 2)", "in", list); strings.Join(got, " ") != "1.5 2" {
		t.Errorf("got %q", got)
	}
	if !slices.Equal(list, before) {
		t.Errorf("the caller's list changed: %q", list)
	}
}
