package query

import (
	"encoding/json"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// numberRange is the numbers an integer, Decimal or Bool column holds, as
// whole counts of 10^-scale (ones, but for a Decimal).
type numberRange struct {
	min, max *big.Int
	scale    int
	// plain is the largest count a bare {pN:String} binds for a Decimal(P, S),
	// P digits. A SummingMergeTree's sum can store more than its type declares,
	// so a larger one parses at max's precision (parseDecimal).
	plain *big.Int
}

// decimalDigits is the precision toDecimal256 returns, the widest there is.
const decimalDigits = 76

var decimalRe = regexp.MustCompile(`^Decimal\((\d{1,2}), (\d{1,2})\)$`)

// numberRange reads the range off the column's type. ok is false for a type
// that is none of the three.
func (c conversion) numberRange() (r numberRange, ok bool) {
	one := big.NewInt(1)
	if c.kind != castTo {
		return numberRange{}, false
	}
	if c.typ == "Bool" {
		return numberRange{min: new(big.Int), max: one}, true
	}
	if it, isInt := chsql.IntegerType(c.typ); isInt {
		name, unsigned := strings.CutPrefix(string(it), "U")
		bits, err := strconv.ParseUint(strings.TrimPrefix(name, "Int"), 10, 16)
		if err != nil {
			return numberRange{}, false
		}
		if unsigned {
			return numberRange{min: new(big.Int), max: new(big.Int).Sub(new(big.Int).Lsh(one, uint(bits)), one)}, true
		}
		half := new(big.Int).Lsh(one, uint(bits)-1)
		return numberRange{min: new(big.Int).Neg(half), max: new(big.Int).Sub(half, one)}, true
	}
	m := decimalRe.FindStringSubmatch(c.typ)
	if m == nil {
		return numberRange{}, false
	}
	digits, _ := strconv.Atoi(m[1])
	scale, _ := strconv.Atoi(m[2])
	limit := new(big.Int).Sub(pow10(decimalDigits), one)
	return numberRange{min: new(big.Int).Neg(limit), max: limit, scale: scale, plain: new(big.Int).Sub(pow10(digits), one)}, true
}

// compare is `op v` as Build renders it for this column. A boolean on a number
// column is 1 or 0. A number an integer, Decimal or Bool column holds is
// itself, in the one spelling every ClickHouse reads (3e2 is 300). Any other
// lies between two of the column's values or past them all, so it compares by
// the value below it: `< 1.5` is `<= 1`, `< 300` on a UInt8 is `<= 255`, and
// nothing equals it. That is exact and keeps the primary key. Compared to a
// Decimal(76, S) instead, both kinds of column read every granule and a
// 256-bit integer overflowed (measured on 26.3.60.2, 26.8.34.13 and
// 26.10.2.103). Text that is no number is left for ClickHouse to refuse.
func (c conversion) compare(op string, v any) (string, any) {
	r, ranged := c.numberRange()
	if b, isBool := v.(bool); isBool && (ranged && c.typ != "Bool" || c.isFloat()) {
		v = json.Number("0")
		if b {
			v = json.Number("1")
		}
	}
	if !ranged {
		return op, c.scalar(v)
	}
	text, err := chScalarText(v)
	if err != nil {
		return op, v // Bind refuses it
	}
	n, exact, ok := floorAt(text, r.scale)
	if !ok {
		return op, v
	}
	below, above := n.Cmp(r.min) < 0, n.Cmp(r.max) > 0
	if !exact || below || above {
		if above || op == "=" || op == "!=" {
			n, below = r.max, false
		}
		over, under := ">", "<="
		if below {
			n, over, under = r.min, ">=", "<"
		}
		switch op {
		case "=", ">", ">=":
			op = over
		default:
			op = under
		}
	}
	text = new(big.Rat).SetFrac(n, pow10(r.scale)).FloatString(r.scale)
	if r.plain != nil && n.CmpAbs(r.plain) > 0 {
		return op, convertedParam{Value: text, Conv: conversion{kind: parseDecimal, scale: r.scale}}
	}
	return op, text
}

// elements is an `in` list as Build binds it for this column: each number as
// `=` compares it, without those the column cannot hold, which equal none of
// its values. accurateCastOrNull refuses 1.0 for an integer, and truncates
// 1.505 to a Decimal(9, 2)'s 1.50.
func (c conversion) elements(vals []any) []any {
	out := make([]any, 0, len(vals))
	if c.kind == parseTime {
		for _, v := range vals {
			out = append(out, unixSeconds(v))
		}
		return out
	}
	if _, ranged := c.numberRange(); !ranged && !c.isFloat() {
		return vals
	}
	for _, v := range vals {
		op, val := c.compare("=", v)
		if op != "=" {
			continue
		}
		if p, ok := val.(convertedParam); ok {
			val = p.Value
		}
		out = append(out, val)
	}
	return out
}

// isFloat covers Float32, Float64 and BFloat16.
func (c conversion) isFloat() bool { return c.kind == castTo && strings.Contains(c.typ, "Float") }

func pow10(n int) *big.Int {
	return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
}

// numberRe is a plain decimal number, as JSON or a string spells one.
var numberRe = regexp.MustCompile(`^([+-]?)(\d*)\.?(\d*)(?:[eE]([+-]?\d+))?$`)

// floorAt reads text as a number: the largest whole count of 10^-scale at or
// below it, and whether that is the number itself. ok is false for text that
// is no number.
func floorAt(text string, scale int) (floor *big.Int, exact, ok bool) {
	m := numberRe.FindStringSubmatch(text)
	if m == nil || m[2]+m[3] == "" {
		return nil, false, false
	}
	digits := strings.TrimLeft(m[2]+m[3], "0")
	if digits == "" {
		return new(big.Int), true, true
	}
	exp, _ := strconv.Atoi(m[4]) // "" is 0, and an exponent past int its limit
	exp = max(-1<<40, min(exp, 1<<40))

	// The digits left of the point once it has moved scale places. Past 80
	// the number is beyond every column, so any that large will do: the
	// arithmetic never grows with the caller's digits or exponent.
	const most = 80
	whole := len(digits) - len(m[3]) + exp + scale
	units := "0"
	switch {
	case whole > most:
		units = "1" + strings.Repeat("0", most)
	case whole >= len(digits):
		units, exact = digits+strings.Repeat("0", whole-len(digits)), true
	case whole > 0:
		units, exact = digits[:whole], strings.Trim(digits[whole:], "0") == ""
	}
	floor, ok = new(big.Int).SetString(units, 10)
	if m[1] == "-" {
		floor.Neg(floor)
		if !exact {
			floor.Sub(floor, big.NewInt(1))
		}
	}
	return floor, exact, ok
}
