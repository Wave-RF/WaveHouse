package chsql

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// ClaimType is how a policy claim compares with a column of one type. The zero
// value is a type that compares every claim as it stands.
//
// ClickHouse converts a claim to the column's type before it compares, and on a
// Decimal, a date or a time the conversion can land on another value: it cuts
// digits past the scale (1.505 is a Decimal(9, 2)'s 1.50), reads "-" as 0,
// moves an out-of-range time to the column's nearest end or, on 26.3, wraps it,
// and shifts a local time that daylight saving skips. The filter would then
// admit rows the claim does not name. So Compare places a claim on the column's
// range, in a spelling that 26.3, 26.8 and 26.10 all read as that value
// (measured), and Cast has ClickHouse check what only it can: an integer's
// width, and a local time in ClickHouse's own zone tables. Go's cannot stand in
// for those: the two place some clock changes minutes apart (St. John's, 2007),
// and releases of the zone database disagree about offsets as late as 2106.
//
// A Float rounds the claim as it rounds the value it stores.
type ClaimType struct {
	kind    claimKind
	integer IntType // the type of an integer column, whose kind is claimAsIs
	scale   int     // digits kept after the point
	zone    string  // a DateTime's zone, "" when it isn't known
	// min and max are the ends of the range all three lines store, spelled as
	// claims: 26.8 and 26.10 keep years 1 to 9999 in a DateTime64 and a Date32,
	// 26.3 only 1900 to 2299.
	min, max string
}

type claimKind int

const (
	claimAsIs  claimKind = iota
	claimNever           // a spelling ClaimTypeOf cannot read: no claim compares
	claimDecimal
	claimDate
	claimDateTime
	claimDateTime64
	claimTime
)

// ClaimTypeOf is the ClaimType of a column of colType, as system.columns spells
// it. A DateTime or DateTime64 that names no zone (WithZone) compares only
// claims that are instants.
func ClaimTypeOf(colType string) ClaimType {
	name, args, _ := strings.Cut(strings.TrimSuffix(BaseType(colType), ")"), "(")
	scale, zone, _ := strings.Cut(args, ", ")
	digits, err := strconv.Atoi(scale)
	switch name {
	case "Decimal":
		if digits, err = strconv.Atoi(zone); err == nil { // Decimal(P, S)
			return ClaimType{kind: claimDecimal, scale: digits}
		}
	case "Date":
		return ClaimType{kind: claimDate, min: "1970-01-01", max: "2149-06-06"}
	case "Date32":
		return ClaimType{kind: claimDate, min: "1900-01-01", max: "2299-12-31"}
	case "DateTime":
		return ClaimType{kind: claimDateTime, zone: zoneName(args), min: unixText(0), max: unixText(maxDateTime)}
	case "DateTime64":
		if err != nil {
			break
		}
		t := ClaimType{kind: claimDateTime64, scale: digits, zone: zoneName(zone), min: "1900-01-01 00:00:00.0"}
		t.max = t.spell("2299-12-31 23:59:59", strings.Repeat("9", digits))
		if digits == 9 {
			t.max = t.spell(unixText(maxNanoSecond), maxNanoFraction)
		}
		return t
	case "Time":
		return ClaimType{kind: claimTime}
	case "Time64":
		if err == nil {
			return ClaimType{kind: claimTime, scale: digits}
		}
	default:
		integer, _ := IntegerType(colType)
		return ClaimType{integer: integer}
	}
	return ClaimType{kind: claimNever}
}

// WithZone is colType with zone spelled out where it is a DateTime or
// DateTime64 that names none: text compared with one is read in the zone of the
// session that reads it, so zone is that session's.
func WithZone(colType, zone string) string {
	base := BaseType(colType)
	i := strings.LastIndex(colType, base)
	switch {
	case zone == "":
	case base == "DateTime":
		return colType[:i] + "DateTime('" + zone + "')" + colType[i+len(base):]
	case strings.HasPrefix(base, "DateTime64(") && !strings.Contains(base, ","):
		return colType[:i] + strings.TrimSuffix(base, ")") + ", '" + zone + "')" + colType[i+len(base):]
	}
	return colType
}

// zoneName is the zone a type names in quotes, "" for none or for a name that
// Cast could not put in a string literal as it is.
func zoneName(quoted string) string {
	name := strings.Trim(quoted, "'")
	if !zoneNames.MatchString(name) {
		return ""
	}
	return name
}

// Cast renders what a claim compares as, arg being the claim as Compare spells
// it, in a String expression such as {p0:String}: arg itself, or a cast that is
// NULL, which no operator admits, when the column's type reads the claim as
// another value. element is for one of the values of an IN. Either way the
// primary key stays in use (measured on 26.3.60.2, 26.8.34.13 and 26.10.2.103).
func (t ClaimType) Cast(arg string, element bool) string {
	zone := ""
	if t.zone != "" {
		zone = `\'` + t.zone + `\'`
	}
	switch {
	case t.integer != "":
		return StrictInt(arg, t.integer)
	case t.kind == claimDateTime && element:
		// Not the wider type below: 26.3 and 26.8 wrap such an element that the
		// primary key's type cannot hold.
		if zone != "" {
			zone = "(" + zone + ")"
		}
		return strictTime(arg, "DateTime"+zone)
	case t.kind == claimDateTime, t.kind == claimDateTime64:
		// A DateTime64(0) holds the local times past a DateTime's ends too, so
		// they compare as the times they are.
		if zone != "" {
			zone = ", " + zone
		}
		return strictTime(arg, "DateTime64("+strconv.Itoa(t.scale)+zone+")")
	}
	return arg
}

// strictTime casts arg to typ, or to NULL when arg is a local time that typ
// does not read back: one its zone skips, or one past its range. The fraction,
// from the 20th character on, does not depend on the zone, and how many of its
// digits are written is a setting. Unix seconds have no "-".
func strictTime(arg, typ string) string {
	cast := "accurateCastOrNull(" + arg + ", '" + typ + "')"
	return "if(position(" + arg + ", '-') = 0 OR substring(toString(" + cast + "), 1, 19) = substring(" + arg + ", 1, 19), " + cast + ", NULL)"
}

const (
	maxDateTime     = 1<<32 - 1
	maxNanoSecond   = 9223372036 // a DateTime64(9) counts nanoseconds in an Int64
	maxNanoFraction = "854775807"
)

// Compare is the comparison that answers `col op claims`: the operator to use
// and the values to use it with. With no values it is one no row passes. op is
// a policy's: "=", "!=", ">", "<" or "in".
//
// "=" and "in" keep the claims the column can hold exactly. The others compare
// with the claim cut to the column's scale, which hides a row at most and never
// admits one. A claim past an end of the range becomes a bound at that end when
// every value passes it, and nothing otherwise.
func (t ClaimType) Compare(op string, claims []string) (string, []string) {
	if t.kind == claimAsIs {
		return op, claims
	}
	if op == "=" || op == "in" {
		out := make([]string, 0, len(claims))
		for _, claim := range claims {
			if p := t.place(claim); p.ok && p.exact && p.side == 0 {
				out = append(out, p.value)
			}
		}
		return op, out
	}
	if len(claims) != 1 {
		return op, nil
	}
	p := t.place(claims[0])
	switch {
	case !p.ok:
		return op, nil
	case p.side == 0:
		return op, []string{p.value}
	case p.side < 0 && (op == ">" || op == "!="):
		return ">=", []string{t.min}
	case p.side > 0 && (op == "<" || op == "!="):
		return "<=", []string{t.max}
	}
	return op, nil
}

// placed is a claim against a column's range.
type placed struct {
	value string // the claim as ClickHouse is sent it, for side 0
	side  int    // -1 below the range, 1 above it
	exact bool   // the column can hold the claim, not only its first digits
	ok    bool   // the claim is a value of the type at all
}

var (
	decimalClaim = regexp.MustCompile(`^[+-]?(\d*)\.?(\d*)(?:[eE]([+-]?\d+))?$`)
	// timeClaim is YYYY-MM-DD, with a time of day, a fraction and a zone.
	timeClaim = regexp.MustCompile(`^(\d{4}-\d\d-\d\d)(?:[ T](\d\d:\d\d:\d\d)(?:\.(\d+))?(Z|[+-](?:[01]\d|2[0-3]):\d\d)?)?$`)
	// unixClaim is Unix seconds. 26.3 and 26.8 read any other number of digits
	// as different things.
	unixClaim = regexp.MustCompile(`^(\d{9,10})(?:\.(\d+))?$`)
	// clockClaim is a Time, which runs from -999:59:59 to 999:59:59.
	clockClaim = regexp.MustCompile(`^(-?\d{2,3}:[0-5]\d:[0-5]\d)(?:\.(\d+))?$`)
	zoneNames  = regexp.MustCompile(`^[A-Za-z0-9_+/-]+$`)
)

func (t ClaimType) place(claim string) placed {
	switch t.kind {
	case claimAsIs, claimNever:
	case claimDateTime, claimDateTime64:
		return t.timestamp(claim)
	case claimDecimal:
		return placed{value: claim, exact: decimalFits(claim, t.scale), ok: isDecimal(claim)}
	case claimDate:
		if _, err := time.Parse(time.DateOnly, claim); err != nil {
			return placed{}
		}
		p := placed{value: claim, exact: true, ok: true}
		if claim < t.min {
			p.side = -1
		} else if claim > t.max {
			p.side = 1
		}
		return p
	case claimTime:
		m := clockClaim.FindStringSubmatch(claim)
		if m == nil {
			return placed{}
		}
		fraction, exact := t.cut(m[2])
		return placed{value: t.spell(m[1], fraction), exact: exact, ok: true}
	}
	return placed{}
}

// timestamp places a claim on a DateTime or DateTime64.
func (t ClaimType) timestamp(claim string) placed {
	if m := unixClaim.FindStringSubmatch(claim); m != nil {
		sec, _ := strconv.ParseInt(m[1], 10, 64)
		return t.instant(sec, m[2])
	}
	m := timeClaim.FindStringSubmatch(claim)
	if m == nil {
		return placed{}
	}
	if m[2] == "" {
		m[2] = "00:00:00"
	}
	text := m[1] + " " + m[2]
	if m[4] != "" {
		at, err := time.Parse(time.DateTime+"Z07:00", text+m[4])
		if err != nil {
			return placed{}
		}
		return t.instant(at.Unix(), m[3])
	}
	return t.local(text, m[3])
}

// local places a time read in the column's zone by its date alone, which no
// zone moves by more than a day. ClickHouse is sent the text and decides the
// rest (Cast): whether the zone has such a time, which of the two instants a
// repeated one names, and where it lies against the ends of the range.
func (t ClaimType) local(text, fraction string) placed {
	day, err := time.Parse(time.DateTime, text)
	if err != nil || t.zone == "" {
		return placed{}
	}
	cut, exact := t.cut(fraction)
	// 26.3 writes an instant outside 1900 to 2299 in UTC as the nearest one
	// inside, so a row a check admits for its claim could be stored as another
	// time. A zone puts part of these two days there, so a claim on one only orders.
	edge := t.kind == claimDateTime64 && (text < "1900-01-02" || text >= "2299-12-31")
	p := placed{value: t.spell(text, cut), exact: exact && !edge, ok: true}
	switch {
	case day.Year() < 1900:
		p.side = -1
	case day.Year() > 2299, t.scale == 9 && text >= "2262-04-13": // maxNanoSecond is on the 11th in UTC
		p.side = 1
	}
	return p
}

// instant places a time given as Unix seconds, which name one instant where a
// local time can name two. ClickHouse reads them only as ten digits, so a
// DateTime64 has no spelling for an instant before 1970 or after November 2286
// unless it is past the range.
func (t ClaimType) instant(sec int64, fraction string) placed {
	cut, exact := t.cut(fraction)
	p := placed{exact: exact, ok: true, side: t.sideOf(sec, cut)}
	if t.kind == claimDateTime {
		p.value = unixText(sec)
		return p
	}
	if p.side == 0 && (sec < 0 || sec > 9999999999) {
		switch year := time.Unix(sec, 0).UTC().Year(); { // a zone moves the ends by less than a day
		case year < 1899:
			p.side = -1
		case year > 2300:
			p.side = 1
		default:
			return placed{}
		}
	}
	p.value = t.spell(unixText(sec), cut)
	return p
}

// sideOf is where an instant is against the integer that stores the column.
func (t ClaimType) sideOf(sec int64, cut string) int {
	switch {
	case t.kind == claimDateTime && sec < 0:
		return -1
	case t.kind == claimDateTime && sec > maxDateTime,
		t.kind == claimDateTime64 && t.scale == 9 && (sec > maxNanoSecond || sec == maxNanoSecond && cut > maxNanoFraction):
		return 1
	}
	return 0
}

// cut is a fraction's digits without trailing zeros, cut to the scale, and
// whether that dropped any.
func (t ClaimType) cut(fraction string) (string, bool) {
	fraction = strings.TrimRight(fraction, "0")
	if len(fraction) <= t.scale {
		return fraction, true
	}
	return fraction[:t.scale], false
}

func unixText(sec int64) string { return fmt.Sprintf("%010d", sec) }

// spell puts a fraction after the point. A DateTime64 always gets one: without
// it 26.3 reads bare digits, and any time past 2299 UTC, as ticks of the
// column's scale.
func (t ClaimType) spell(whole, fraction string) string {
	switch {
	case fraction != "":
		return whole + "." + fraction
	case t.kind == claimDateTime64:
		return whole + ".0"
	}
	return whole
}

// isDecimal reports whether claim is a number. ClickHouse reads "-" and "." as
// 0 on a Decimal.
func isDecimal(claim string) bool {
	m := decimalClaim.FindStringSubmatch(claim)
	return m != nil && m[1]+m[2] != ""
}

// decimalFits reports whether claim, a number, has no digit past the scale.
func decimalFits(claim string, scale int) bool {
	m := decimalClaim.FindStringSubmatch(claim)
	if m == nil {
		return false
	}
	digits := strings.TrimRight(m[1]+m[2], "0")
	if digits == "" {
		return true
	}
	exp, _ := strconv.Atoi(m[3]) // "" is 0, and an exponent past int its limit
	exp = max(-1<<40, min(exp, 1<<40))
	// The power of ten of the last digit that isn't a trailing zero.
	return exp+len(m[1])-len(digits) >= -scale
}
