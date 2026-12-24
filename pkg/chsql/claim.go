package chsql

import (
	"regexp"
	"strconv"
	"strings"
)

// UsableClaims returns the claims of `col op claims` a colType column can be
// compared with; one it leaves out matches no row. ClickHouse cuts the digits
// past a Decimal's or a time's scale before it compares, so a claim of 1.505
// equals a Decimal(9, 2)'s 1.50: "=" and "in" leave such a claim out. Any
// other operator keeps it, since cutting it never admits more rows. A Decimal
// also leaves out text that is no number, whatever the operator: ClickHouse
// reads "-" and "." as 0. Any other type keeps every claim: StrictInt covers
// the integers, and a Float rounds. Measured on ClickHouse 26.3, 26.8 and
// 26.10.
func UsableClaims(colType, op string, claims []string) []string {
	scale, decimal, ok := claimScale(BaseType(colType))
	equality := op == "=" || op == "in"
	if !ok || !decimal && !equality {
		return claims
	}
	for i, claim := range claims {
		if usable(claim, scale, decimal, equality) {
			continue
		}
		kept := append([]string(nil), claims[:i]...)
		for _, c := range claims[i+1:] {
			if usable(c, scale, decimal, equality) {
				kept = append(kept, c)
			}
		}
		return kept
	}
	return claims
}

// claimScale is how many digits a Decimal, or a type with a time in it, keeps
// after the point.
func claimScale(t string) (scale int, decimal, ok bool) {
	name, args, _ := strings.Cut(strings.TrimSuffix(t, ")"), "(")
	switch name {
	case "Decimal":
		_, args, _ = strings.Cut(args, ", ")
		decimal = true
	case "DateTime", "Time":
		return 0, false, true
	case "DateTime64", "Time64":
		args, _, _ = strings.Cut(args, ",")
	default:
		return 0, false, false
	}
	scale, err := strconv.Atoi(args)
	return scale, decimal, err == nil
}

var (
	decimalClaim = regexp.MustCompile(`^[+-]?(\d*)\.?(\d*)(?:[eE]([+-]?\d+))?$`)
	// timeFraction finds the digits after the second, as in 04:00:00.123Z and
	// 1782014400.123, and not those of a date such as 21.06.2026.
	timeFraction = regexp.MustCompile(`(?:^|[^\d.])\d+\.(\d+)(?:[^\d.]|$)`)
)

func usable(claim string, scale int, decimal, equality bool) bool {
	if !decimal {
		return len(strings.TrimRight(fraction(claim), "0")) <= scale
	}
	m := decimalClaim.FindStringSubmatch(claim)
	if m == nil || m[1]+m[2] == "" {
		return false
	}
	digits := strings.TrimRight(m[1]+m[2], "0")
	if digits == "" || !equality {
		return true
	}
	exp, _ := strconv.Atoi(m[3]) // "" is 0, and an exponent past int its limit
	exp = max(-1<<40, min(exp, 1<<40))
	// The power of ten of the last digit that isn't a trailing zero.
	return exp+len(m[1])-len(digits) >= -scale
}

// fraction is the digits of a second in a time's text: those past its point,
// or past the seconds of a Unix time in milli-, micro- or nanoseconds, which
// ClickHouse tells by their 13, 16 or 19 digits.
func fraction(claim string) string {
	if n := len(claim); (n == 13 || n == 16 || n == 19) && strings.Trim(claim, "0123456789") == "" {
		return claim[10:]
	}
	if !strings.Contains(claim, ".") {
		return ""
	}
	if m := timeFraction.FindStringSubmatch(claim); m != nil {
		return m[1]
	}
	return ""
}
