package chconn

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWithoutDefinitionText: a CHECK violation keeps the sentence naming the
// constraint (and the row, when it has one) and drops its quote of the
// expression and values; a message raised while a definition expression was
// evaluated or analyzed is withheld, and so is a CHECK's in a shape not known
// and any message of a code the reader does not raise; a record's own parse
// error, client text that only looks like a CHECK's included, is untouched.
// Messages measured on build 20261104.224808; typelayer's engine-backed
// tests measure their shapes again on the build in use.
func TestWithoutDefinitionText(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		code     int
		in, want string
	}{
		{469, "Constraint `c` for table db.t1 is violated at row 1. Expression: (v != 'constvalue'). Column values: v = 'constvalue'", "Constraint `c` is violated at row 1."},
		{469, "Constraint `c` for table db.t is violated. Expression: (v != 'constvalue').Constraint expression returns nullable column that contains null value", "Constraint `c` is violated."},
		{469, "Constraint `c` for table db.t refused 'constvalue'", DefinitionWithheld},
		{6, "Cannot parse date here: zzconstpar: Cannot parse Date from String: while executing 'FUNCTION toDate(concat(s, 'constpart') :: 2) -> toDate(concat(s, 'constpart')) Date : 1'", DefinitionWithheld},
		{6, "Cannot parse string 'notanumberconst' as UInt64: syntax error at begin of string: In scope _CAST(toUInt64('notanumberconst'), 'UInt64') AS d", DefinitionWithheld},
		{46, "Function with name `futureFunction` does not exist. In scope _CAST('constvalue', 'String') AS a, _CAST(concat('constvalue', futureFunction(dummy.dummy.v)), 'String') AS dx", DefinitionWithheld},
		{47, "Unknown expression or function identifier `constvalue_col` in scope _CAST(toString(constvalue_col), 'String') AS dx", DefinitionWithheld},
		{6, "Cannot parse string 'constvalue' as UInt64: syntax error at begin of string", DefinitionWithheld},
		{190, "Arrays passed to arrayMap must have equal size. Argument 3 has size 1 which differs with the size of another argument, 2", DefinitionWithheld},
		{190, "Elements 'n.a' and 'n.b' of Nested data structure 'n' (Array columns) have different array sizes.", "Elements 'n.a' and 'n.b' of Nested data structure 'n' (Array columns) have different array sizes."},
		{38, "Cannot parse date: value is too short: in scope _CAST(toDate('constvalue'), 'Date') AS d", DefinitionWithheld},
		{38, "Cannot parse date: value is too short: (while reading the value of key v)", "Cannot parse date: value is too short: (while reading the value of key v)"},
		{676, "Cannot parse IPv6 zz\"}", "Cannot parse IPv6 zz\"}"},
		{691, "Unknown element 'internal_tier_g' for enum, maybe you meant: ['internal_tier_gold']: (while reading the value of key v)", "Unknown element 'internal_tier_g' for enum: (while reading the value of key v)"},
		{691, "Unknown element 'a]' for enum, maybe you meant: ['a]b', 'a]c']", "Unknown element 'a]' for enum"},
		{27, "Cannot parse input: expected '\"' before: 'x\"}\\n': (while reading the value of key id)", "Cannot parse input: expected '\"' before: 'x\"}\\n': (while reading the value of key id)"},
		{27, "Cannot parse input: expected '\\t' before: 'abc. Expression: xyz': (at row 3)", "Cannot parse input: expected '\\t' before: 'abc. Expression: xyz': (at row 3)"},
		{27, "Cannot parse input: expected '\\t' before: 'Constraint x is violated. Expression: y': (at row 3)", "Cannot parse input: expected '\\t' before: 'Constraint x is violated. Expression: y': (at row 3)"},
		{117, "Unknown field found while parsing JSONEachRow format: nope", "Unknown field found while parsing JSONEachRow format: nope"},
		{117, "Duplicate field found while parsing format header: id: (while reading header)", "Duplicate field found while parsing format header: id: (while reading header)"},
		{117, "Expected end of line", "Expected end of line"},
		{117, "Cannot read JSON field here: 'None}'. Unexpected symbol 'N': (while reading the value of key v)", "Cannot read JSON field here: 'None}'. Unexpected symbol 'N': (while reading the value of key v)"},
		{117, "\nYou have carriage return (\\r, 0x0D, ASCII 13) at end of first row.", "\nYou have carriage return (\\r, 0x0D, ASCII 13) at end of first row."},
		{117, "Cannot parse JSON value of type Variant(Enum8('constvalue' = 1), UInt8) here: \"zz\": (while reading the value of key v)", DefinitionWithheld},
		{27, "Cannot parse quoted value of type Variant(Enum8('constvalue' = 1), UInt8) here: zz", DefinitionWithheld},
		{117, "A shape not measured 'constvalue'", DefinitionWithheld},
		{117, "Incorrect data: Sign = 5 (must be 1 or -1).", "Incorrect data: Sign must be 1 or -1."},
		{117, "Incorrect data: Sign = 5 (must be 1 or -1), as 'constvalue' says", DefinitionWithheld},
		{117, "Incorrect data: constvalue", DefinitionWithheld},
		{117, "Cannot insert data into JSON column: cannot parse UInt8 value here: \"zz\" (while reading path a.b)", "Cannot insert data into JSON column: cannot parse UInt8 value here: \"zz\" (while reading path a.b)"},
		{117, "Cannot insert data into JSON column: too large string for FixedString(2): zz1 (while reading path a.b)", DefinitionWithheld},
		{117, "Unknown field found while parsing JSONEachRow format: x (Enum8('constvalue' = 1))", DefinitionWithheld},
		{131, "Too large value for FixedString(2)", DefinitionWithheld},
		{117, "Incorrect data: is_deleted = 5 (must be 1 or 0).", "Incorrect data: is_deleted must be 1 or 0."},
		{38, "Cannot parse date here: constvalue: while executing function toDate on arguments 'constvalue'_String String Const(size = 0, String(size = 1))", DefinitionWithheld},
		{38, "Cannot parse date: value is too short: While processing toDate('constvalue')", DefinitionWithheld},
	} {
		assert.Equal(t, tt.want, WithoutDefinitionText(tt.code, tt.in), "%q", tt.in)
	}
}

// TestWithoutDefinitionText_Long: a message over maxText keeps its head and its
// tail, whole characters only, and what withholds one is looked for in all of it.
func TestWithoutDefinitionText_Long(t *testing.T) {
	t.Parallel()
	const head, tail = "Cannot read floating point value here: ", ": (while reading the value of key f): (at row 7)"
	for _, char := range []string{"x", "é", "€", "😀"} {
		for shift := range len(char) {
			quoted := strings.Repeat("y", shift) + strings.Repeat(char, 100_000/len(char))
			got := WithoutDefinitionText(72, head+quoted+tail)
			assert.LessOrEqual(t, len(got), maxText)
			assert.Greater(t, len(got), maxText-100)
			assert.True(t, utf8.ValidString(got), "%q", got)
			assert.True(t, strings.HasPrefix(got, head+strings.Repeat("y", shift)+char), "%q", got)
			assert.True(t, strings.HasSuffix(got, char+tail), "%q", got)
			start, rest, _ := strings.Cut(got, " … [")
			left, end, ok := strings.Cut(rest, " bytes not shown] … ")
			require.True(t, ok, "%q", got)
			assert.Equal(t, strconv.Itoa(len(head+quoted+tail)-len(start)-len(end)), left)
		}
	}
	whole := head + strings.Repeat("x", maxText-len(head+tail)) + tail
	assert.Equal(t, whole, WithoutDefinitionText(72, whole))
	assert.NotEqual(t, "x"+whole, WithoutDefinitionText(72, "x"+whole))
	for _, marker := range []string{": in scope _CAST('constvalue')", " value of type Enum8", " Enum8('constvalue' = 1)"} {
		quoted := strings.Repeat("x", 50_000)
		assert.Equal(t, DefinitionWithheld, WithoutDefinitionText(72, head+quoted+marker+quoted+tail))
	}
	// Bytes that are no characters: what is kept ends where they begin.
	assert.Equal(t, head[:len(head)-1]+" … [5001 bytes not shown] … "+tail, WithoutDefinitionText(72, head+strings.Repeat("\x80", 5000)+tail))
}

// ownDefinition is a constant of the table.
const ownDefinition = "constvalue"

// TestNewInsertError: the ingest worker's error for a refused INSERT keeps
// ClickHouse's layout, code, name and version, the column and the row where
// they are named, and what an operator needs of an outage or a statement that
// does not fit the table, and nothing else. Bodies are the shapes 26.3.60.2,
// 26.8.34.13 and 26.10.2.103 answer a JSONCompactEachRow INSERT with, shortened,
// and a few no server sends.
func TestNewInsertError(t *testing.T) {
	t.Parallel()
	const (
		version  = " (version 26.8.34.13 (official build))"
		withheld = DefinitionWithheld
	)
	tests := []struct {
		name string
		code string
		body string
		want string
	}{
		{
			"a cell, its echo running on into the next one", "27",
			`Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'abc","constvalue"]\n': (while reading the value of key v): (at row 2)` + "\n: \nRow 1:\nColumn 0,   name: id, type: UInt64, parsed text: \"1\"\nColumn 1,   name: v,  type: Enum8('constvalue' = 1), parsed text: \"<DOUBLE QUOTE>\"ERROR\nCode: 27. DB::Exception: Cannot parse input: expected '\"' before: 'abc\",\"constvalue\"]\\n': (while reading the value of key v). (CANNOT_PARSE_INPUT_ASSERTION_FAILED)" + version + "\n\n: While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_INPUT_ASSERTION_FAILED)" + version + "\n",
			`Code: 27. DB::Exception: Cannot parse input: expected '"': (while reading the value of key v): (at row 2). (CANNOT_PARSE_INPUT_ASSERTION_FAILED)` + version,
		},
		{
			"a cell that is no UUID", "376",
			"Code: 376. DB::Exception: Cannot parse uuid constvalue\"]\n: (while reading the value of key v): (at row 1)\n: Buffer has gone, cannot extract information about what has been parsed: While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_UUID)" + version + "\n",
			"Code: 376. DB::Exception: Cannot parse uuid: (while reading the value of key v): (at row 1). (CANNOT_PARSE_UUID)" + version,
		},
		{
			"a cell of a nested key", "27",
			`Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'zz"},"constvalue"]\n': (while reading the value of nested key constvalue): (while reading the value of key v): (at row 1)` + "\n: \nRow 1:\n: While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_INPUT_ASSERTION_FAILED)" + version + "\n",
			`Code: 27. DB::Exception: Cannot parse input: expected '"': (while reading the value of key v): (at row 1). (CANNOT_PARSE_INPUT_ASSERTION_FAILED)` + version,
		},
		{
			"a value that names another key and row", "27",
			`Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'x: (at row 7)","constvalue (while reading the value of key id)"]\n': (while reading the value of key v): (at row 1)` + "\n: \nRow 1:\n: While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_INPUT_ASSERTION_FAILED)" + version + "\n",
			`Code: 27. DB::Exception: Cannot parse input: expected '"': (while reading the value of key v): (at row 1). (CANNOT_PARSE_INPUT_ASSERTION_FAILED)` + version,
		},
		{
			"a cell refused with no row named", "407",
			"Code: 407. DB::Exception: Decimal math overflow: (while reading the value of key v): While executing ParallelParsingBlockInputFormat. (DECIMAL_OVERFLOW)" + version + "\n",
			"Code: 407. DB::Exception: Decimal math overflow: (while reading the value of key v). (DECIMAL_OVERFLOW)" + version,
		},
		{
			"a cell whose message quotes its type", "131",
			"Code: 131. DB::Exception: Too large value for FixedString(2): (while reading the value of key v): (at row 1)\n: \nRow 1:\n: While executing ParallelParsingBlockInputFormat. (TOO_LARGE_STRING_SIZE)" + version + "\n",
			"Code: 131. DB::Exception: " + withheld + ": (while reading the value of key v): (at row 1). (TOO_LARGE_STRING_SIZE)" + version,
		},
		{
			"a sentence not listed", "38",
			"Code: 38. DB::Exception: The date constvalue is not one: (while reading the value of key v): (at row 1)\n: \nRow 1:\n: While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_DATE)" + version + "\n",
			"Code: 38. DB::Exception: " + withheld + ": (while reading the value of key v): (at row 1). (CANNOT_PARSE_DATE)" + version,
		},
		{
			"Nested arrays", "190",
			"Code: 190. DB::Exception: Elements 'n.a' and 'n.b' of Nested data structure 'n' (Array columns) have different array sizes. (SIZES_OF_ARRAYS_DONT_MATCH)" + version + "\n",
			"Code: 190. DB::Exception: Elements 'n.a' and 'n.b' of Nested data structure 'n' (Array columns) have different array sizes. (SIZES_OF_ARRAYS_DONT_MATCH)" + version,
		},
		{
			"an engine's check", "117",
			"Code: 117. DB::Exception: Incorrect data: Sign = 7 (must be 1 or -1). (INCORRECT_DATA)" + version + "\n",
			"Code: 117. DB::Exception: Incorrect data: Sign must be 1 or -1. (INCORRECT_DATA)" + version,
		},
		{
			"a CHECK", "469",
			"Code: 469. DB::Exception: Constraint `c` for table db.t (0e290456-ff4d-4856-8333-fa5c7ce8c672) is violated at row 1. Expression: (v != 'constvalue'). Column values: v = 'constvalue'. (VIOLATED_CONSTRAINT)" + version + "\n",
			"Code: 469. DB::Exception: Constraint `c` is violated at row 1. (VIOLATED_CONSTRAINT)" + version,
		},
		{
			"a CHECK that came out NULL", "469",
			"Code: 469. DB::Exception: Constraint `c` for table db.t (4cb6cffc-1bd8-485d-b648-ad60935df873) is violated. Expression: (v != 'constvalue').Constraint expression returns nullable column that contains null value. (VIOLATED_CONSTRAINT)" + version + "\n",
			"Code: 469. DB::Exception: Constraint `c` is violated. (VIOLATED_CONSTRAINT)" + version,
		},
		{
			"a CHECK behind a Distributed table", "469",
			"Code: 469. DB::Exception: Received from ch2:9000. DB::Exception: Constraint `c` for table db.t (c1be334f-64c6-4f1e-a84f-bb5c681efb53) is violated at row 1. Expression: (v != 'constvalue'). Column values: v = 'constvalue'. (VIOLATED_CONSTRAINT)" + version + "\n",
			"Code: 469. DB::Exception: Received from ch2:9000. DB::Exception: Constraint `c` is violated at row 1. (VIOLATED_CONSTRAINT)" + version,
		},
		{
			"a partition expression", "38",
			"Code: 38. DB::Exception: Cannot parse date here: zzconstval: Cannot parse Date from String: while executing 'FUNCTION toDate(concat(v, 'constvalue') :: 2) -> toDate(concat(v, 'constvalue')) Date : 1'. (CANNOT_PARSE_DATE)" + version + "\n",
			"Code: 38. DB::Exception: " + withheld + ". (CANNOT_PARSE_DATE)" + version,
		},
		{
			"memory, in a partition expression", "241",
			"Code: 241. DB::Exception: Query memory limit exceeded: would use 33.22 MiB (attempt to allocate chunk of 32.00 MiB), maximum: 8.58 MiB: while executing 'FUNCTION repeat('constvalue' :: 1, plus(1000000, length(v)) :: 4) -> repeat('constvalue', plus(1000000, length(v))) String : 3'. (MEMORY_LIMIT_EXCEEDED)" + version + "\n",
			"Code: 241. DB::Exception: " + withheld + ". (MEMORY_LIMIT_EXCEEDED)" + version,
		},
		{
			"a column's expression, being prepared", "160",
			"Code: 160. DB::Exception: The maximum sleep time is 3 seconds. Requested: 9: while executing function sleep on arguments length('constvalue'_String) UInt64 Const(size = 0, UInt64(size = 1)). (TOO_SLOW)" + version + "\n",
			"Code: 160. DB::Exception: " + withheld + ". (TOO_SLOW)" + version,
		},
		{
			"a grant a column's expression needs", "497",
			"Code: 497. DB::Exception: writer: Not enough privileges. To execute this query, it's necessary to have the grant SELECT(id, a) ON db.`constvalue`: In scope _CAST(joinGet('constvalue', 'a', dummy.dummy.id), 'String') AS m. (ACCESS_DENIED)" + version + "\n",
			"Code: 497. DB::Exception: " + withheld + ". (ACCESS_DENIED)" + version,
		},
		{
			"an exception with nothing to say where it came from", "1000",
			"Poco::Exception. Code: 1000, e.code() = 0, DNS error: Temporary DNS error while resolving: constvalue.invalid" + version + "\n",
			"Poco::Exception. Code: 1000. " + withheld,
		},
		{
			"an answer cut short of its end", "241",
			"Code: 241. DB::Exception: Query memory limit exceeded: would use 33.22 MiB, maximum: 8.58 MiB: constva",
			"Code: 241. DB::Exception: " + withheld + ".",
		},
		{
			"a layout not known", "60", "Code: 60, constvalue", "Code: 60. " + withheld,
		},
		{
			"an exception that lost its code", "", "[ Id: 1; User: x ]: DB::Exception: constvalue", withheld,
		},
		{
			"a missing grant", "497",
			"Code: 497. DB::Exception: writer: Not enough privileges. To execute this query, it's necessary to have the grant INSERT(id, v) ON db.t. (Missing permissions: INSERT(v) ON db.t). (ACCESS_DENIED)" + version + "\n",
			"Code: 497. DB::Exception: writer: Not enough privileges. To execute this query, it's necessary to have the grant INSERT(id, v) ON db.t. (Missing permissions: INSERT(v) ON db.t). (ACCESS_DENIED)" + version,
		},
		{
			"a login refused, with no version", "516",
			"Code: 516. DB::Exception: writer: Authentication failed. (AUTHENTICATION_FAILED)\n",
			"Code: 516. DB::Exception: writer: Authentication failed. (AUTHENTICATION_FAILED)",
		},
		{
			"memory, reading the row", "241",
			"Code: 241. DB::Exception: Query memory limit exceeded: would use 7.64 MiB (attempt to allocate chunk of 6.01 MiB), maximum: 976.56 KiB: (while reading the value of key v): While executing JSONCompactEachRowRowInputFormat. (MEMORY_LIMIT_EXCEEDED)" + version + "\n",
			"Code: 241. DB::Exception: Query memory limit exceeded: would use 7.64 MiB (attempt to allocate chunk of 6.01 MiB), maximum: 976.56 KiB: (while reading the value of key v): While executing JSONCompactEachRowRowInputFormat. (MEMORY_LIMIT_EXCEEDED)" + version,
		},
		{
			"too many parts", "252",
			"Code: 252. DB::Exception: Too many parts (300 with average size of 715.00 B) in table 'db.t (46129f6c-e930-472e-be67-d5e2b7a67fad)'. Merges are processing significantly slower than inserts. (TOO_MANY_PARTS)" + version + "\n",
			"Code: 252. DB::Exception: Too many parts (300 with average size of 715.00 B) in table 'db.t (46129f6c-e930-472e-be67-d5e2b7a67fad)'. Merges are processing significantly slower than inserts. (TOO_MANY_PARTS)" + version,
		},
		{
			"readonly", "164",
			"Code: 164. DB::Exception: Cannot modify 'async_insert' setting in readonly mode. (READONLY)" + version + "\n",
			"Code: 164. DB::Exception: Cannot modify 'async_insert' setting in readonly mode. (READONLY)" + version,
		},
		{
			"a setting's constraint", "452",
			"Code: 452. DB::Exception: Setting async_insert should not be changed. (SETTING_CONSTRAINT_VIOLATION)" + version + "\n",
			"Code: 452. DB::Exception: Setting async_insert should not be changed. (SETTING_CONSTRAINT_VIOLATION)" + version,
		},
		{
			"an unknown setting", "115",
			"Code: 115. DB::Exception: Setting zz is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings. (UNKNOWN_SETTING)" + version + "\n",
			"Code: 115. DB::Exception: Setting zz is neither a builtin setting nor started with the prefix 'SQL_' registered for user-defined settings. (UNKNOWN_SETTING)" + version,
		},
		{
			"an unknown table", "60",
			"Code: 60. DB::Exception: Table db.t does not exist. Maybe you meant db.t1?. (UNKNOWN_TABLE)" + version + "\n",
			"Code: 60. DB::Exception: Table db.t does not exist. Maybe you meant db.t1?. (UNKNOWN_TABLE)" + version,
		},
		{
			"an unknown database", "81",
			"Code: 81. DB::Exception: Database db does not exist. (UNKNOWN_DATABASE)" + version + "\n",
			"Code: 81. DB::Exception: Database db does not exist. (UNKNOWN_DATABASE)" + version,
		},
		{
			"a column that is gone", "16",
			"Code: 16. DB::Exception: No such column v in table db.t (ad595475-bf5e-4dd4-8d54-c7d65476056f). (NO_SUCH_COLUMN_IN_TABLE)" + version + "\n",
			"Code: 16. DB::Exception: No such column v in table db.t (ad595475-bf5e-4dd4-8d54-c7d65476056f). (NO_SUCH_COLUMN_IN_TABLE)" + version,
		},
		{
			"a column that is computed now", "44",
			"Code: 44. DB::Exception: Cannot insert column v, because it is MATERIALIZED column. (ILLEGAL_COLUMN)" + version + "\n",
			"Code: 44. DB::Exception: Cannot insert column v, because it is MATERIALIZED column. (ILLEGAL_COLUMN)" + version,
		},
		{
			"44 for something else", "44",
			"Code: 44. DB::Exception: Partition key cannot contain constants, but `'constvalue'` is one. (ILLEGAL_COLUMN)" + version + "\n",
			"Code: 44. DB::Exception: " + withheld + ". (ILLEGAL_COLUMN)" + version,
		},
		{
			"a proxy's answer", "", "<html>Bad Gateway</html>", "<html>Bad Gateway</html>",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			header := http.Header{}
			if tt.code != "" {
				header = codeHeader(tt.code)
			}
			raw := readHTTPError(500, header, tt.body)
			resp := httpResp(500, header, tt.body)
			defer func() { _ = resp.Body.Close() }()
			e := NewInsertError(resp, []string{"id", "v"})
			assert.Equal(t, "HTTP 500: "+tt.want, e.Error())
			assert.NotContains(t, e.Error(), ownDefinition)
			assert.Equal(t, raw.Code, e.Code)
			assert.Equal(t, Classify(raw), Classify(e), "the class is the answer's, not the text's")
			assert.Equal(t, Splittable(raw), Splittable(e))
			assert.Equal(t, TableScoped(raw), TableScoped(e))
		})
	}
}

// TestNewInsertError_WideRow: the reader's listing of a wide row's columns
// comes ahead of the code's name, past the cap NewHTTPError reads to; past
// NewInsertError's own cap the sentence, column and row are kept without it.
func TestNewInsertError_WideRow(t *testing.T) {
	t.Parallel()
	body := func(columns int) string {
		return `Code: 27. DB::Exception: Cannot parse input: expected '"' before: 'zz"]\n': (while reading the value of key v): (at row 1)` + "\n: \nRow 1:\n" +
			strings.Repeat("Column 1,   name: a, type: String, parsed text: \"constvalue\"\n", columns) +
			": While executing ParallelParsingBlockInputFormat. (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 26.8.34.13 (official build))\n"
	}
	const sentence = `HTTP 400: Code: 27. DB::Exception: Cannot parse input: expected '"': (while reading the value of key v): (at row 1).`
	for columns, want := range map[int]string{
		100:   sentence + " (CANNOT_PARSE_INPUT_ASSERTION_FAILED) (version 26.8.34.13 (official build))",
		10000: sentence,
	} {
		resp := httpResp(400, codeHeader("27"), body(columns))
		assert.Equal(t, want, NewInsertError(resp, []string{"a", "v"}).Error())
		_ = resp.Body.Close()
	}
}
