// Package chsql holds ClickHouse SQL helpers shared across packages that build
// or read SQL: safe identifier quoting, the encoding a value needs to survive
// a `{p:String}` query parameter, and the strict cast an integer column's
// claims are compared through (chsql.go), and the lexer-faithful reading
// behind the write classifier and the pipes template check (scan.go). It is
// dependency-free so internal/query, internal/api, internal/typelayer,
// pkg/policy and pkg/pipes can all use it without an import cycle.
package chsql

import "strings"

// identEscaper is ClickHouse's backQuote() escaping, byte for byte as the
// chtypes library's QuoteIdentifier returns it (measured over all 256 bytes;
// typelayer's parity test pins it): a backslash and a backtick are each
// escaped with a backslash, and NUL, backspace, tab, newline, form feed and
// carriage return become `\0 \b \t \n \f \r`. One left-to-right pass, so
// no replacement re-processes another's output.
var identEscaper = strings.NewReplacer(
	`\`, `\\`, "`", "\\`",
	"\x00", `\0`, "\b", `\b`, "\t", `\t`, "\n", `\n`, "\f", `\f`, "\r", `\r`,
)

// QuoteIdent renders any value as a backtick-quoted ClickHouse identifier
// (column, table, or alias). It is the single place an identifier becomes SQL
// text, which is what lets callers accept any name a customer's existing schema
// actually uses — dots, spaces, unicode, keywords, even embedded
// backticks/backslashes.
//
// We ALWAYS quote, never emit a bare identifier for names that "look safe":
// ClickHouse treats `x` and x identically, so quoting is free semantically, and
// the "looks safe" test is more than the identifier regex — reserved words like
// `all` and `distinct` match the regex yet are syntax errors when unquoted
// (verified on a live server). Always quoting is unconditionally correct and
// needs no keyword table.
//
// A value is never rendered into SQL text here; it binds as a query parameter
// and is encoded by EscapeStringParam.
func QuoteIdent(name string) string {
	return "`" + identEscaper.Replace(name) + "`"
}

// BindUnsafe reports whether an identifier contains a character that the
// positional-placeholder scan miscounts. Today that is just '?': the scan that
// rewrites a built query's `?` placeholders into named `{pN:…}` parameters
// walks the SQL text left to right and cannot tell a placeholder from a '?'
// inside a backtick-quoted identifier, so a name containing '?' would shift
// every value that follows it. Callers refuse such names (fail closed) rather
// than risk mis-binding a value (including a row-level-security filter value).
// Pathological; no real schema names a column '?'. Tracked in
// Wave-RF/WaveHouse#279.
func BindUnsafe(name string) bool {
	return strings.ContainsRune(name, '?')
}

// EscapeStringParam encodes one value for a ClickHouse `{p:String}` query
// parameter — the SINGLE encoding both read surfaces use, so the SQL path
// (internal/query, over the HTTP interface) and the row-filter path
// (internal/typelayer, over the chtypes artifact) cannot disagree about what a
// claim value is.
//
// ClickHouse reads a scalar parameter with its ESCAPED-TEXT reader, so a raw
// backslash starts an escape sequence and a raw tab or newline ends the field.
// Measured on 26.6.3.62 over the HTTP interface: `param_p0=a\b` came back
// holding a backspace with no error, and a raw tab or newline was a hard code
// 457 parse error (a 500 for the caller). Measured on the 26.6 chtypes
// artifact through typelayer's compiled filters: the same stored values were
// answered false (the backslash case) or refused at compile time (tab,
// newline, a trailing backslash), and the same encoding made all of them
// compare equal. Encoding `\` → `\\`, tab → `\t`, newline → `\n`, CR → `\r`
// round-trips every value byte for byte on both surfaces, including an
// embedded NUL.
var EscapeStringParam = strings.NewReplacer(
	`\`, `\\`,
	"\t", `\t`,
	"\n", `\n`,
	"\r", `\r`,
).Replace

// IntType is one of ClickHouse's integer type names, as IntegerType returns
// it. It is a distinct type so StrictInt can only be handed a name from that
// closed set, never text read off a schema.
type IntType string

// intTypes is the closed set IntegerType answers from. Bool is UInt8
// underneath but compares as a boolean, and Enum/Decimal are not integers, so
// none of them is here.
var intTypes = map[string]IntType{
	"UInt8": "UInt8", "UInt16": "UInt16", "UInt32": "UInt32", "UInt64": "UInt64",
	"UInt128": "UInt128", "UInt256": "UInt256",
	"Int8": "Int8", "Int16": "Int16", "Int32": "Int32", "Int64": "Int64",
	"Int128": "Int128", "Int256": "Int256",
}

// IntegerType reports whether colType — a ClickHouse type as system.columns
// and the chtypes library spell it — is an integer type, possibly wrapped in
// the wrappers BaseType strips, and returns the bare integer type.
//
// It only picks which expression form a policy claim is compared through
// (StrictInt for an integer column, a plain {p:String} for everything else);
// it models no ClickHouse semantics. The wrappers are stripped because
// accurateCastOrNull to a LowCardinality type is refused by the server (code
// 455) and the bare type answers identically on a Nullable column (measured
// on 26.6.3.62 and the 26.6 chtypes artifact). A type it does not recognise
// keeps the {p:String} form.
func IntegerType(colType string) (IntType, bool) {
	it, ok := intTypes[BaseType(colType)]
	return it, ok
}

// BaseType is colType, as system.columns spells it, without the wrappers that
// leave a value's type as it is: Nullable(T), LowCardinality(T) and
// SimpleAggregateFunction(f, T), in any nesting. A SimpleAggregateFunction
// column holds plain T values, so a claim compared against
// SimpleAggregateFunction(any, UInt64) needs UInt64's strict cast as much as a
// UInt64 column does. A spelling it cannot split is returned as it stands.
func BaseType(colType string) string {
	t := colType
	for {
		if inner, ok := unwrap(t, "Nullable("); ok {
			t = inner
			continue
		}
		if inner, ok := unwrap(t, "LowCardinality("); ok {
			t = inner
			continue
		}
		if inner, ok := unwrap(t, "SimpleAggregateFunction("); ok {
			if i := topLevelComma(inner); i >= 0 {
				t = strings.TrimSpace(inner[i+1:])
				continue
			}
		}
		return t
	}
}

// topLevelComma is the index of s's first comma outside parentheses, or -1.
func topLevelComma(s string) int {
	depth := 0
	for i, r := range s {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func unwrap(t, prefix string) (string, bool) {
	if strings.HasPrefix(t, prefix) && strings.HasSuffix(t, ")") {
		return t[len(prefix) : len(t)-1], true
	}
	return "", false
}

// StrictInt renders the round-trip strict cast an integer column compares a
// claim against, the claim being arg, a String expression such as {p0:String}:
//
//	if(toString(accurateCastOrNull(arg, 'T')) = arg, accurateCastOrNull(arg, 'T'), NULL)
//
// A bare {p:String} wraps a value at or past 2^64 on every integer column (and
// a 128/256-bit column at its own width), and accurateCastOrNull alone still
// wraps on [U]Int128/[U]Int256. The round trip turns every value that is not
// the canonical spelling of an in-range integer into NULL, which no operator
// admits, while an in-range canonical value compares exactly as before and
// keeps the primary key in use. Measured identical on ClickHouse 26.6.3.62 and
// the 26.6/25.8 chtypes artifacts.
func StrictInt(arg string, t IntType) string {
	cast := "accurateCastOrNull(" + arg + ", '" + string(t) + "')"
	return "if(toString(" + cast + ") = " + arg + ", " + cast + ", NULL)"
}

// ClaimParam is a claim the query builder binds through ClaimType.Cast: one
// parameter, referenced from the expression the placeholder expands to.
type ClaimParam struct {
	Value string
	Type  string // the column's type, its zone spelled out (WithZone)
}

// ListParam is a claim's list the query builder binds as one external table
// instead of a parameter per value, of which ClickHouse takes about 990.
type ListParam struct {
	Values []string
	Type   string // the column's type, one ListType accepts, its zone spelled out (WithZone)
}

// listTypes are the types ListType accepts, without their arguments.
var listTypes = map[string]bool{
	"String": true, "FixedString": true, "UUID": true, "Enum8": true, "Enum16": true,
	"Decimal": true, "Float32": true, "Float64": true, "BFloat16": true, "Bool": true,
	"Date": true, "Date32": true, "DateTime": true, "DateTime64": true, "Time": true, "Time64": true,
	"IPv4": true, "IPv6": true,
}

// ListType reports whether a column of colType answers `c IN <Array(String)>`
// with the rows, or the error, of `c IN ({p0:String}, …)` over the same values,
// each passing through ClaimType.Cast either way. Every type
// named here was measured to, on ClickHouse and the chtypes artifacts of 26.3,
// 26.8 and 26.10. An Array column was not: it matched `['1']` against [1],
// which the other form refuses. So any type not named keeps the parameter per
// value.
func ListType(colType string) bool {
	if _, ok := IntegerType(colType); ok {
		return true
	}
	name, _, _ := strings.Cut(BaseType(colType), "(")
	return listTypes[name]
}

// quoteElement escapes one string inside an array's text.
var quoteElement = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

// ArrayParam is values as the text of an Array(String) filter parameter. The
// chtypes artifact reads it once, as an array, so it takes no
// EscapeStringParam over the quoting.
func ArrayParam(values []string) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, v := range values {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('\'')
		_, _ = quoteElement.WriteString(&b, v)
		b.WriteByte('\'')
	}
	b.WriteByte(']')
	return b.String()
}
