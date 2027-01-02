package chconn

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"
)

// The text of a refusal that leaves the process, for the API and the ingest
// worker: it names the code, the row and the column, not the definition.

// DefinitionWithheld replaces a refusal's message that can quote the definition,
// in the ingest worker's log lines too: a WARN or an ERROR exports at 100%.
const DefinitionWithheld = "ClickHouse's message is withheld, since it can quote the table's definition"

// definitionMarker is how ClickHouse says an expression of the table's own
// definition (a DEFAULT, a key, partition or TTL expression, a CHECK over a
// conversion) was being evaluated or analyzed when it refused the record. Such
// a message can quote the definition anywhere, its head included (the value a
// conversion failed on, a constant, every DEFAULT of the table), so it is
// withheld whole and the reader keeps its exception code and record. A
// record's own parse error carries no marker, unless the bytes it echoes do:
// that message is withheld too, which loses its locator and quotes nothing.
// The "function" form is a server's, for one it prepares before running it.
var definitionMarker = regexp.MustCompile(`(?i)while executing (?:'|function )|while processing |\bin scope\b`)

// ReaderCodes are the exception codes ClickHouse's input reader raises for a
// record's own bytes, measured over every column type and format on build
// 20261104.224808 and held, a case per code, by typelayer's
// TestRefusal_KeepsTheReaderMessage on the build in use (26.8 build
// 20261105.095805). A refusal with any other code has its message withheld
// however it is worded: that is how the definition's evaluation refuses a
// record. 36, which the reader raises only for an AggregateFunction state, is
// withheld as the broad BAD_ARGUMENTS it is, and so is 131, whose message
// always quotes its FixedString's length (typeText); 117 and 190 are kept only
// in the shapes readerShapes lists.
var ReaderCodes = map[int]bool{
	25: true, 26: true, 27: true, 32: true, 33: true, 38: true, 41: true, 69: true, 72: true,
	117: true, 130: true, 190: true, 376: true, 407: true, 467: true, 563: true,
	632: true, 675: true, 676: true, 691: true,
}

// readerShapes narrows a reader code that a definition raises too, with no
// marker, to the messages measured to quote only the record's own bytes and
// the columns it named: a constant arrayMap of unequal arrays in a DEFAULT is
// 190 as a Nested group's unequal arrays are.
var readerShapes = map[int]*regexp.Regexp{
	incorrectDataCode: incorrectData,
	nestedSizesCode:   nestedSizes,
}

// nestedSizesCode is ClickHouse's SIZES_OF_ARRAYS_DONT_MATCH.
const nestedSizesCode = 190

// nestedSizes is 190 for a Nested group whose arrays differ in length, naming
// two of the group's columns (NestedSizes).
var nestedSizes = regexp.MustCompile(`^Elements '(.+?)' and '(.+?)' of Nested data structure '.+?' \(Array columns\) have different array sizes\.?$`)

// NestedSizes is the two columns a refusal over a Nested group's unequal
// arrays names, ok false for any other refusal.
func NestedSizes(code int, msg string) (a, b string, ok bool) {
	m := nestedSizes.FindStringSubmatch(msg)
	if code != nestedSizesCode || m == nil {
		return "", "", false
	}
	return m[1], m[2], true
}

// checkHead is a CHECK violation: the sentence naming the constraint, its
// table (with the tenant's database) and the row, unless the expression came
// out NULL, then its quote of the expression and of the row's values. The
// constraint and the row are kept.
var checkHead = regexp.MustCompile(`(?s)^Constraint (.+?) for table .+? is violated( at row \d+)?\. Expression: `)

// incorrectData is the shapes of 117 (INCORRECT_DATA) the reader raises for
// a record's own bytes, quoting only those bytes and the names the record
// used; another shape, a Variant's whole type among them, is withheld. What
// follows the two JSON prefixes is a path the record sent, its value there and
// the name of the path's type (measured for typed paths of 16 types, SKIP and
// SKIP REGEXP). "Incorrect data: " is an engine's check, in that shape alone.
var incorrectData = regexp.MustCompile(`^(?:Unknown field found |Duplicate field found |Expected end of line|JSON object should start with|JSON object/array should have equal number of|Unexpected symbol for key|Cannot insert data into JSON column|Cannot parse JSON object here|Cannot read JSON field here: |\s*You have carriage return|` + engineChecks + `)`)

// typeText is a message quoting a column's type whole ("Cannot parse JSON
// value of type Variant(...) here"), which holds the strings the definition
// declares (Enum labels, Tuple element names, JSON paths), or any type with its
// parameters. A record's own bytes can look like one: that message is withheld
// too.
var typeText = regexp.MustCompile(`value of type |\b[A-Z]\w*\(`)

// enumHint is the near-miss labels ClickHouse suggests for an unknown Enum
// element, which are the definition's. It runs to the last "]", so a label
// holding one is cut whole; at worst it takes the client's key name with it.
var enumHint = regexp.MustCompile(`(?s), maybe you meant: \[.*\]`)

// engineCheck is an engine's own check of a record: `Incorrect data: Sign = 7
// (must be 1 or -1).`
var engineCheck = regexp.MustCompile(`^` + engineChecks)

const engineChecks = `(Incorrect data: \w+) = \S+ \((must be [^)]*)\)\.?$`

// violatedConstraint is ClickHouse's VIOLATED_CONSTRAINT: a CHECK refused the
// record. A message of that code in a shape checkHead does not know is withheld.
const violatedConstraint = 469

// incorrectDataCode is ClickHouse's INCORRECT_DATA.
const incorrectDataCode = 117

// WithoutDefinitionText is a refusal's message less what it quotes of the
// table's definition: a reader's message is kept, a CHECK's is cut to the
// sentence naming it, an engine's insert check loses the value it read, which
// can be a DEFAULT's, and any other is withheld. msg is the bare message, with
// none of what the HTTP interface puts around it. A long one is shortened.
func WithoutDefinitionText(code int, msg string) string {
	switch {
	case definitionMarker.MatchString(msg):
		return DefinitionWithheld
	case code == violatedConstraint:
		if m := checkHead.FindStringSubmatch(msg); m != nil {
			return "Constraint " + m[1] + " is violated" + m[2] + "."
		}
		return DefinitionWithheld
	case !ReaderCodes[code], typeText.MatchString(msg), readerShapes[code] != nil && !readerShapes[code].MatchString(msg):
		return DefinitionWithheld
	default:
		return shorten(engineCheck.ReplaceAllString(enumHint.ReplaceAllString(msg, ""), "$1 $2."))
	}
}

// A message over maxText bytes is cut: some quote the record's bytes, and the
// ones after it, to the end of ClickHouse's buffer. What is kept is its head, and
// its tail, which is where ClickHouse names the column.
const (
	maxText  = 1 << 10
	textHead = 600
	textTail = 384
)

// shorten cuts the middle out of a message over maxText, between characters.
func shorten(msg string) string {
	if len(msg) <= maxText {
		return msg
	}
	head, tail := textHead, len(msg)-textTail
	for head > 0 && !utf8.RuneStart(msg[head]) {
		head--
	}
	for tail < len(msg) && !utf8.RuneStart(msg[tail]) {
		tail++
	}
	return fmt.Sprintf("%s … [%d bytes not shown] … %s", msg[:head], tail-head, msg[tail:])
}

// maxInsertErrorBody is past maxErrorBody because ClickHouse lists the columns
// of a row it cannot read ahead of the code's name.
const maxInsertErrorBody = 64 << 10

// NewInsertError is NewHTTPError for a refused INSERT of columns, its Body the
// code, the row and the column (insertErrorText).
func NewInsertError(resp *http.Response, columns []string) *HTTPError {
	e := newHTTPError(resp, maxInsertErrorBody)
	e.Body = insertErrorText(e.Code, e.Body, columns)
	return e
}

var (
	// answerHead is what the HTTP interface puts before the message, a
	// Distributed table's remote head included.
	answerHead = regexp.MustCompile(`^Code: \d+\. [\w:]+: (?:Received from \S+\. [\w:]+: )*`)
	// answerTail is what it puts after: the code's name and the version.
	answerTail = regexp.MustCompile(`\.?( \([A-Z][A-Z0-9_]*\)(?: \(version [\w.~+-]+(?: \([\w ]+\))?\))?)\s*$`)
	// foreignHead is a library's exception, which carries no definitionMarker
	// where a column's expression raised it.
	foreignHead = regexp.MustCompile(`^(?:Poco|std)::[eE]xception\. Code: \d+`)
	// anyException tells ClickHouse's answer from a proxy's when neither the
	// header nor the head carries a code.
	anyException = regexp.MustCompile(`(?i)::\w*exception\b`)
)

// insertErrorText is a refused INSERT's answer in ClickHouse's own layout, its
// message insertReason's. One cut short of its end, where a definitionMarker
// would be, is withheld; one that is not ClickHouse's is kept.
func insertErrorText(code int32, body string, columns []string) string {
	if code == 0 {
		if anyException.MatchString(body) {
			return DefinitionWithheld
		}
		return body[:min(len(body), maxErrorBody)]
	}
	head := answerHead.FindString(body)
	if head == "" {
		if foreign := foreignHead.FindString(body); foreign != "" {
			return foreign + ". " + DefinitionWithheld
		}
		return fmt.Sprintf("Code: %d. %s", code, DefinitionWithheld)
	}
	msg, tail := body[len(head):], ""
	if m := answerTail.FindStringSubmatchIndex(msg); m != nil {
		msg, tail = msg[:m[0]], msg[m[2]:m[3]]
	}
	reason := DefinitionWithheld
	if tail != "" || rowDiagnostic.MatchString(msg) {
		reason = strings.TrimSuffix(insertReason(code, msg, columns), ".")
	}
	return head + reason + "." + tail
}

// statementShapes are the refusals of the INSERT statement itself, before any
// expression of the table runs: they name a table, a column or a setting.
var statementShapes = map[int32]*regexp.Regexp{
	15:  regexp.MustCompile(`^Column .+ specified more than once`), // DUPLICATE_COLUMN
	16:  regexp.MustCompile(`^No such column `),                    // NO_SUCH_COLUMN_IN_TABLE
	44:  regexp.MustCompile(`^Cannot insert column `),              // ILLEGAL_COLUMN
	48:  regexp.MustCompile(`^Method write is not supported by `),  // NOT_IMPLEMENTED
	60:  regexp.MustCompile(`^(?:Table|Target table) `),            // UNKNOWN_TABLE
	81:  regexp.MustCompile(`^Database `),                          // UNKNOWN_DATABASE
	115: regexp.MustCompile(`^(?:Setting|Unknown setting) `),       // UNKNOWN_SETTING
	452: regexp.MustCompile(`^Setting `),                           // SETTING_CONSTRAINT_VIOLATION
}

// rowDiagnostic is where the reader's sentence ends and its listing of the
// row's columns, types and values begins.
var rowDiagnostic = regexp.MustCompile(`: (\(at row \d+\))\n`)

// pipelineStep is the part of the server that was reading the rows.
var pipelineStep = regexp.MustCompile(`(?:: While executing \w+)+$`)

// readerReason is the reader's sentence up to the bytes it echoes, which run on
// into the cells and rows after the bad one. A sentence not listed is withheld.
var readerReason = regexp.MustCompile(`^(?:` + strings.Join([]string{
	`Cannot parse input: expected '(?:\\.|[^'\\])*'(?: at end of stream)?`,
	`Cannot parse (?:quoted|JSON) string: expected (?:opening|closing) quote`,
	`Cannot (?:parse|read) (?:DateTime|datetime|[Tt]ime)(?:: [a-z ]+)?`,
	`Cannot parse (?:escape sequence|date|uuid|IPv[46]|number|boolean value)`,
	`Cannot read (?:floating point value|all data|array from text|Map from text|JSON field)`,
	`Attempt to read after eof`,
	`Too many digits \(\d+ > \d+\) in decimal value`,
	`Unsigned type must not contain '-' symbol`,
	`Decimal (?:math|convert) overflow`,
	`Invalid boolean value`,
	`Array does not start with '\[' character`,
	`JSON object should start with '\{'`,
	`JSON object/array should have equal number of opening and closing brackets`,
	`Cannot (?:insert data into JSON column|parse JSON object)`,
	`Unknown element|Unexpected value`,
	`Incorrect data: \w+ must be .*`,
	`Elements '.+ have different array sizes`,
}, "|") + `)`)

// insertReason is WithoutDefinitionText for an INSERT: an outage's message and
// a statement's are an operator's to read whole, and a row's is the reader's
// sentence, then the column (one of columns) and the row where they are named.
func insertReason(code int32, msg string, columns []string) string {
	class := ClassOfCode(code)
	switch {
	case definitionMarker.MatchString(msg):
		return DefinitionWithheld
	case code == violatedConstraint:
		return WithoutDefinitionText(int(code), msg)
	case class == Denied, // the grant it names, INSERT(a, b), would read as typeText
		class == Unavailable && !typeText.MatchString(msg),
		statementShapes[code] != nil && statementShapes[code].MatchString(msg):
		return msg
	}
	where := ""
	if m := rowDiagnostic.FindStringSubmatchIndex(msg); m != nil {
		msg, where = msg[:m[0]], ": "+msg[m[2]:m[3]]
	}
	msg = pipelineStep.ReplaceAllString(msg, "")
	for _, c := range columns {
		if at := ": (while reading the value of key " + c + ")"; strings.HasSuffix(msg, at) {
			msg, where = strings.TrimSuffix(msg, at), at+where
			break
		}
	}
	reason := WithoutDefinitionText(int(code), msg)
	if reason != DefinitionWithheld {
		if reason = strings.TrimSpace(readerReason.FindString(reason)); reason == "" {
			reason = DefinitionWithheld
		}
	}
	return reason + where
}
