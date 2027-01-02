package typelayer

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// Limits bounds one parse call: the bytes it reads and the records a window
// is cut to hold. chtypes' memory during a call grows with the values it reads
// (records times the table's columns), and each thread that has run a call
// keeps that call's peak afterwards. Measured on library build
// 20261109.134249 on Linux: about 1 KiB a value on ClickHouse 26.8 and 5 to
// 9 KiB on 26.10. Library builds before 20261105.095805 also declined a call
// over 10 MiB on a table with a Map, Dynamic, JSON or Object column
// (ClickHouse's parallel-parsing cut, min_chunk_bytes_for_parallel_parsing);
// that build accepts it on 26.3, 26.8 and 26.10.
type Limits struct {
	Bytes   int
	Records int
	// Cells caps Records at Cells over the table's columns; 0 is no cap.
	Cells int
}

// defaultLimits bound a call. 20,480 values is 1,024 records on a 20-column
// table: some 40 to 55 ms, and up to about 25 MiB on ClickHouse 26.8 or 180 MiB
// on 26.10; larger windows parsed no faster. Any byte bound far under 10 MiB
// would do.
var defaultLimits = Limits{Bytes: 4 << 20, Records: 4096, Cells: 20 << 10}

// wholeMemory bounds a call over the rest of a body that cannot be cut:
// more than the most demanding default window was measured to take (180 MiB,
// on 26.10). chtypes declines a call that reaches it.
const wholeMemory = 256 << 20

// tailMargin is how far before a window's end a refusal must sit to be taken
// as the body's: a failure nearer the cut may be the cut's own, so the window
// is closed or grown instead. It also keeps the bytes that most messages quote
// after the failure (up to 160) inside the window, so the message is the body's.
const tailMargin = 4 << 10

// atRow is a record number ClickHouse puts in its message, counted from the
// window's first record: its TSV reader's "(at row N)" and a CHECK's
// "violated at row N".
var atRow = regexp.MustCompile(`(\(at row |violated at row )(\d+)`)

// renumber rewrites msg's record numbers to count from the body's first record.
func renumber(msg string, base int) string {
	if base == 0 {
		return msg
	}
	return atRow.ReplaceAllStringFunc(msg, func(m string) string {
		sub := atRow.FindStringSubmatch(m)
		n, err := strconv.Atoi(sub[2])
		if err != nil {
			return m
		}
		return sub[1] + strconv.Itoa(n+base)
	})
}

// cursor walks one body through ingestNext a window at a time.
//
// A window's end is only a guess, made by counting records in Go as the reader
// frames them (scan): top-level JSON objects, or CSV and TSV lines, a newline
// quoted or escaped inside a field not counted. Every window after the first
// starts where the reader itself said a record starts (its InputSpan), never
// at a byte the guess chose, but after a record read by itself (single, below),
// and the records it keeps are only those the reader finished before that start:
//
//   - accepted, not the last window: the last record may be the cut's
//     (a TSV line cut short still parses), so it is dropped and read again;
//   - refused at a record past the second, near the cut: the window is read
//     again up to the start of the record before it, and the next window
//     begins there, so the refused record is read mid-window again;
//   - refused well before the cut: that refusal is the body's, numbered
//     across windows;
//   - fewer than two records, or refused at the first or second one near the
//     cut: the window's bytes grow until it is the rest of the body, which is
//     authoritative. Its record cap never does: past two large records, a
//     grown window would hold several windows' worth of small ones.
//
// A record that does not fit into a window, and the one before it, are read by
// themselves, up to where scan says they end (single), so that no small record shares
// a call with a large one. Nothing is cut there, so one record read to its end is the
// body's, and the next window starts where scan says the next one does; where the reader
// finds something else, the window grows as above.
//
// Later windows repeat what the reader consumed before the first record: a
// WithNames header, a header bare CSV or TSV detected (with the first
// window's settings, so its names map the fields again), or the `[` of a JSON
// array, closed by a `]` of our own on every window but the last. A bare body
// with no header reads later windows with detection off, since only a body's
// first line can be its header. The reader also refuses "\r\n" after the first
// line it reads of a TSV body, and takes the "\r" of a later one for the last
// field's, so the later windows of a body with one, or with a "\r" at its end,
// begin with a header of our own, the names and types of the columns it holds.
//
// The table's own definition brings its CHECKs, judged per record, and its
// engine's insert steps over a block, judged per window: a window they refuse
// with every record read is read again without its last record, which the cut
// may have shortened, and a refusal of complete records refuses the body,
// never growing (see ingestNext).
// The partition cap is lifted at the parse (parseSettings), since the worker
// forms the INSERT blocks. A body chtypes reports no InputSpan for, or whose
// container is not the one guessed, is read in one call from where the
// cursor stands, under wholeMemory. No supported build is known to do either.
type cursor struct {
	format Format
	opts   IngestOptions
	body   []byte
	lim    Limits
	first  map[string]string // the first window's settings
	later  map[string]string // every later window's
	off    int               // where the next window starts in body
	rows   int               // records earlier windows answered
	array  bool              // a JSONEachRow body that is one JSON array
	opens  int               // the offset just past its `[`
	prefix []byte            // repeated before every later window
	grow   int               // multiplies lim.Bytes, for a window read again
	tried  int               // the end of the window being grown, 0 when none is
	head   int               // where the first record of a CSV or TSV body starts, -1 until read
	shared bool              // the record at off is not read by itself (single)
	whole  bool              // read the rest in one call
	done   bool
	keyed  bool // the body's keys have been through literalKeys
	left   bool // and it left one as it is
	header *bodyHeader

	rereads   int  // of maxRereads in this window
	unsettled bool // whether settle left most of the rows it compared, and is not worth its time
	naming    int  // of maxNaming
}

// newCursor validates format and opts and builds the walk over body.
func newCursor(format Format, opts IngestOptions, body []byte) (*cursor, error) {
	settings, ok := parseSettings(format, opts)
	if !ok {
		return nil, fmt.Errorf(
			"typelayer: Ingest cannot parse format %d; use FormatJSONEachRow, FormatCSV, FormatTSV, FormatCSVWithNames or FormatTSVWithNames",
			int(format))
	}
	c := &cursor{format: format, opts: opts, body: body, lim: defaultLimits, grow: 1, head: -1}
	if opts.Window != (Limits{}) {
		c.lim = opts.Window
	}
	c.lim.Records = max(c.lim.Records, 2)
	c.lim.Bytes = max(c.lim.Bytes, 1)
	if !opts.Now.IsZero() {
		// A 19-digit nanosecond epoch, as a string: a double cannot hold it.
		settings["chtypes_now_epoch_nanos"] = strconv.FormatInt(opts.Now.UnixNano(), 10)
	}
	c.first = settings
	c.later = settings
	// Only these two read a first line as a header, and only a JSON body can be an array.
	//exhaustive:ignore
	switch format {
	case FormatCSV, FormatTSV:
		c.later = make(map[string]string, len(settings)+1)
		for k, v := range settings {
			c.later[k] = v
		}
		c.later[detectSetting(format)] = "0"
	case FormatJSONEachRow:
		c.opens = arrayAt(body)
		c.array = c.opens > 0
	}
	return c, nil
}

// detectSetting is the setting that has format, FormatCSV or FormatTSV, read a first line
// of column names as a header.
func detectSetting(format Format) string {
	if format == FormatTSV {
		return "input_format_tsv_detect_header"
	}
	return "input_format_csv_detect_header"
}

// arrayAt is the offset just past b's `[` when that is its first byte past a
// UTF-8 BOM and whitespace, else 0; chtypes' own Framing confirms it after the
// first window.
func arrayAt(b []byte) int {
	bom := len(b) - len(bytes.TrimPrefix(b, byteOrderMark))
	for i, x := range b[bom:] {
		switch x {
		case ' ', '\t', '\n', '\r', '\f', '\v':
			continue
		case '[':
			return bom + i + 1
		}
		return 0
	}
	return 0
}

// fit caps a window's records at the limits' values over a table of columns
// columns; a window still holds two.
func (c *cursor) fit(columns int) {
	if c.lim.Cells > 0 && columns > 0 {
		c.lim.Records = max(min(c.lim.Records, c.lim.Cells/columns), 2)
	}
}

// limit is how far the next window may reach into body. What precedes an array's `[`
// does not count: a window without it reads as no array.
func (c *cursor) limit() int {
	return min(len(c.body), max(c.off, c.opens)+max(c.lim.Bytes*c.grow-len(c.prefix), 1))
}

// next is the end of the next window in body, and whether it is the last.
func (c *cursor) next() (int, bool) {
	if c.whole {
		return len(c.body), true
	}
	end := c.scan(c.limit())
	if end <= c.tried {
		// The window was already full of records and the reader stopped in the
		// first two, so what it needs is more bytes after that point, which
		// the reader does not read.
		end = min(len(c.body), c.tried+tailMargin*c.grow)
	}
	// A JSON body of exactly a window's records is one window, its closing
	// newline or `]` included.
	if rest := c.body[end:]; c.format == FormatJSONEachRow && len(rest) <= 8 && len(bytes.Trim(rest, " \t\r\n]")) == 0 {
		end = len(c.body)
	}
	return end, end >= len(c.body)
}

// scan counts records from c.off and returns the offset just past the one that
// fills the window, or, at limit, past the last record end it saw when it saw
// two, else limit.
func (c *cursor) scan(limit int) int {
	last, seen := c.ends(c.off, limit, c.lim.Records)
	if seen == c.lim.Records || limit < len(c.body) && seen >= 2 {
		return last
	}
	return limit
}

// ends counts up to most records from one's start at from to limit, and returns how
// many end there and the offset just past the last of them. It follows the reader's own
// framing, since a miscount either way breaks the record cap or leaves a window that
// cannot be cut.
func (c *cursor) ends(from, limit, most int) (last, seen int) {
	b := c.body
	full := func(end int) bool {
		seen, last = seen+1, end
		return seen == most
	}
	// Every other format is refused by parseSettings.
	//exhaustive:ignore
	switch c.format {
	case FormatJSONEachRow:
		base, depth := 0, 0
		if c.array {
			base = 1
			if c.off > 0 {
				depth = 1
			}
		}
		inStr := false
		for i := from; i < limit; i++ {
			x := b[i]
			switch {
			case inStr && x == '\\':
				i++
			case x == '"':
				inStr = !inStr
			case inStr:
			case x == '{' || x == '[':
				depth++
			case x == '}' || x == ']':
				depth--
				if x == '}' && depth == base && full(i+1) {
					return last, seen
				}
			}
		}
	case FormatCSV, FormatCSVWithNames:
		// A field is quoted when `"` is its first byte past spaces and tabs,
		// and `""` inside one is a quote.
		start, quoted := true, false
		for i := from; i < limit; i++ {
			x := b[i]
			switch {
			case quoted && x == '"' && i+1 < len(b) && b[i+1] == '"':
				i++
			case quoted:
				quoted = x != '"'
			case x == '\n':
				if full(i + 1) {
					return last, seen
				}
				start = true
			case x == ',':
				start = true
			case start && (x == ' ' || x == '\t'):
			default:
				quoted, start = start && x == '"', false
			}
		}
	default: // TSV, where `\` takes the next byte, a newline included, and `\x` two more
		for i := from; i < limit; i++ {
			switch b[i] {
			case '\\':
				i++
				if i < len(b) && b[i] == 'x' {
					i += 2
				}
			case '\n':
				if full(i + 1) {
					return last, seen
				}
			}
		}
	}
	return last, seen
}

// single is the window that holds the next record by itself, and where the one after it
// starts: where that record or the next does not fit into a window. end is 0 where both
// do, or where the record cannot be told from its neighbors: the next one starts with a
// byte that only the middle of a body may hold (a BOM, an empty line), or something other
// than a separator lies between them.
func (c *cursor) single() (end, next int) {
	from, limit := c.off, c.limit()
	if c.off == 0 && c.format != FormatJSONEachRow {
		from = c.head
	}
	if c.whole || c.shared || from < 0 || limit == len(c.body) {
		return 0, 0
	}
	end, seen := c.ends(from, limit, 2)
	if seen == 0 {
		end, seen = c.ends(from, len(c.body), 1)
	}
	if seen != 1 {
		return 0, 0
	}
	next = end
	if c.format != FormatJSONEachRow {
		if rest := c.body[end:]; len(rest) > 0 && (rest[0] == '\n' || rest[0] == '\r' || bytes.HasPrefix(rest, byteOrderMark)) {
			return 0, 0
		}
		return end, next
	}
	space := func() {
		for next < len(c.body) && strings.IndexByte(" \t\r\n", c.body[next]) >= 0 {
			next++
		}
	}
	space()
	if c.array {
		switch {
		case next == len(c.body):
			return 0, 0 // it never closes
		case c.body[next] == ']' && len(bytes.Trim(c.body[next+1:], " \t\r\n")) == 0:
			return len(c.body), len(c.body)
		case c.body[next] != ',':
			return 0, 0
		}
		next++
		space()
	}
	switch {
	case next == len(c.body) && !c.array:
		return next, next
	case next == len(c.body) || c.body[next] != '{':
		return 0, 0
	}
	return end, next
}

// settings are the ones the next window is read with.
func (c *cursor) settings() map[string]string {
	if c.off > 0 {
		return c.later
	}
	return c.first
}

// window is the bytes one call reads for body[c.off:end], with how many
// bytes of our own lead them.
func (c *cursor) window(end int, final bool) (win []byte, lead int) {
	var suffix []byte
	if c.array && !final {
		suffix = []byte("]")
	}
	if c.off == 0 && len(suffix) == 0 {
		return c.body[:end], 0
	}
	win = make([]byte, 0, len(c.prefix)+end-c.off+len(suffix))
	win = append(append(append(win, c.prefix...), c.body[c.off:end]...), suffix...)
	return win, len(c.prefix)
}

// at is the body offset of offset x in a window led by lead bytes of ours.
func (c *cursor) at(x uint64, lead int) int { return c.off + offset(x) - lead }

// offset is a span's field as an int. A window is at most the 16 MiB body
// plus a few bytes, so a larger value is no offset in it: it saturates, and
// the cut that reads it lands past the window and is refused.
func offset(x uint64) int {
	if x > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(x)
}

// advance moves the cursor past kept records, to body offset next. t has the columns that a
// header of our own names.
func (c *cursor) advance(kept, next int, t *Table) {
	if c.off == 0 {
		switch {
		case c.array:
			c.prefix = []byte("[")
		case c.header != nil:
			c.prefix, c.later = c.header.again, c.first
		case c.format == FormatTSV && bytes.IndexByte(c.body, '\r') >= 0:
			columns := t.listedColumns(c.format)
			c.prefix = t.tsvHeader(columns)
			c.header = &bodyHeader{again: c.prefix, columns: columns}
			c.later["input_format_tsv_detect_header"] = "1"
		}
	}
	c.off, c.rows, c.grow, c.tried, c.shared = next, c.rows+kept, 1, 0, false
}

// tsvHeader is a header of our own for the columns names, with their types. Under one, no
// line of a TSV body is the first that the reader reads, which may have no carriage return
// where it should end.
func (t *Table) tsvHeader(names []string) []byte {
	fields := make([]string, len(names))
	for i, name := range names {
		fields[i] = tsvField.Replace(name)
	}
	return slices.Concat([]byte(strings.Join(fields, "\t")+"\n"), t.typesRow(FormatTSV, names), []byte("\n"))
}

// underHeader is body, TSV records that are read again, and the settings to read it with:
// under a header of our own where the first of them may have a carriage return at its end.
// It moves starts, where they start, by that.
func (t *Table) underHeader(body []byte, names []string, settings map[string]string, starts []int) ([]byte, map[string]string) {
	if bytes.IndexByte(body, '\r') < 0 {
		return body, settings
	}
	settings = maps.Clone(settings)
	settings["input_format_tsv_detect_header"] = "1"
	header := t.tsvHeader(names)
	for i := range starts {
		starts[i] += len(header)
	}
	return slices.Concat(header, body), settings
}

// separated is FormatTSV for a TSV format and FormatCSV for a CSV one.
func separated(format Format) Format {
	if format == FormatTSV || format == FormatTSVWithNames {
		return FormatTSV
	}
	return FormatCSV
}

// bodyHeader is the header that a CSV or TSV body starts with.
type bodyHeader struct {
	again   []byte   // it, to be read again before other records of the body; nil where it is too large
	columns []string // that its names are for
}

// maxPadding is how many bytes more than its names and types a header can have that is
// read again, before every later window and every record that is judged by itself: what a
// client pads it with must not take longer to read than they do.
const maxPadding = 4 << 10

var padded = fmt.Sprintf("the body's header has more than %d bytes beside its names, too many to be read again", maxPadding)

// byteOrderMark is what some clients, Excel among them, begin a UTF-8 text with.
var byteOrderMark = []byte("\xEF\xBB\xBF")

// markedHeader reports whether win, a body's first window that res read, begins with a
// byte order mark and a header that ClickHouse has to detect. The type of the table's
// first column decides there whether the mark belongs to the first name, and so which
// column that is, or whether the line is a record.
func (t *Table) markedHeader(c *cursor, win []byte, res chtypes.BatchResult) bool {
	if c.format != FormatCSV && c.format != FormatTSV || c.first[detectSetting(c.format)] == "0" || !bytes.HasPrefix(win, byteOrderMark) {
		return false
	}
	before := func(record int) [][]textField { // what stands before a record; the window where there is none
		end := len(win)
		if record < len(res.Rows) && res.Rows[record].InputSpan != nil {
			end = min(offset(res.Rows[record].InputSpan.Off), len(win))
		}
		return fieldRows(c.format, bytes.TrimPrefix(win[:end], byteOrderMark))
	}
	rows := before(0)
	if len(rows) > 0 && len(res.Rows) > 0 && res.Rows[0].InputSpan != nil {
		return true // ClickHouse took the line for a header
	}
	if len(rows) == 0 {
		rows = before(1)
	}
	if len(rows) == 0 {
		return false
	}
	names := t.listedColumns(c.format)
	for i, field := range rows[0] {
		if !slices.Contains(names, field.text) && (i > 0 || !slices.Contains(names, string(byteOrderMark)+field.text)) {
			return false
		}
	}
	return true
}

// headerOf is the header before the first record of win, a body's first window, which res
// read; nil for a body with none. What is read again is the client's own bytes, in which
// ClickHouse finds the same columns each time. Our types go after names that it took for a
// header by themselves: it would take a record of type names for them, and it refuses
// those of other columns. unclear is the first name that is not plainly a column's: one
// with an escape or a quote in it, of no column or of one that another names too.
func (t *Table) headerOf(c *cursor, win []byte, res chtypes.BatchResult) (h *bodyHeader, unclear string) {
	if c.format == FormatJSONEachRow || len(res.Rows) == 0 || res.Rows[0].InputSpan == nil {
		return nil, ""
	}
	head := win[:min(offset(res.Rows[0].InputSpan.Off), len(win))]
	lines := bytes.TrimPrefix(head, byteOrderMark)
	rows := fieldRows(separated(c.format), lines)
	if len(rows) == 0 {
		return nil, ""
	}
	h = &bodyHeader{}
	size, names := 0, t.names(c.format)
	for i, field := range rows[0] {
		column := names.of(field.text)
		if field.coded || column == "" || names[column] != column || slices.Contains(h.columns, column) {
			name := field.text
			if separated(c.format) == FormatTSV {
				line, _, _ := strings.Cut(strings.TrimLeft(string(lines), "\n"), "\n")
				name = strings.Split(line, "\t")[i]
			}
			return nil, cmp.Or(name, `""`)
		}
		h.columns = append(h.columns, column)
		size += len(`"",`) + len(field.text)
	}
	last := rows[len(rows)-1]
	quoted := last[len(last)-1].quoted
	if c.format == FormatCSV || c.format == FormatTSV {
		types := t.typesRow(c.format, h.columns)
		if size += len(types); len(rows) == 1 {
			head, quoted = slices.Concat(bytes.TrimRight(head, "\r\n"), []byte("\n"), types, []byte("\n")), true
		}
	}
	if separated(c.format) == FormatCSV {
		// The reader takes a carriage return after a line feed as a part of the line end, and
		// it can be the first byte of the record that comes next. These ends take no more.
		end := "\n\r"
		if quoted {
			end = "\r\n"
		}
		head = slices.Concat(bytes.TrimRight(head, "\r\n"), []byte(end))
	}
	if len(head) <= size+maxPadding {
		h.again = head
	}
	return h, ""
}

// typesRow is a line of the types of columns, without its end.
func (t *Table) typesRow(format Format, columns []string) []byte {
	types := make(map[string]string, len(t.c.desc))
	for _, col := range t.c.desc {
		types[col.Name] = col.Type
	}
	fields, separator := make([]string, len(columns)), ","
	for i, name := range columns {
		fields[i] = `"` + strings.ReplaceAll(types[name], `"`, `""`) + `"`
		if format == FormatTSV {
			fields[i], separator = tsvField.Replace(types[name]), "\t"
		}
	}
	return []byte(strings.Join(fields, separator))
}

// misplaced reports whether the first records that res read of a CSV or TSV body do not start
// at starts, where we put them: one before that is a line of the header that we put there,
// read as a record, and one further on was read without what stands before it, a record that
// was read as a line of a header or a byte that went with the line before.
func misplaced(res chtypes.BatchResult, starts ...int) bool {
	if len(res.Rows) == 0 {
		return res.Outcome == chtypes.Accepted
	}
	for i, at := range starts {
		if i == len(res.Rows) || res.Rows[i].InputSpan == nil || offset(res.Rows[i].InputSpan.Off) != at {
			return true
		}
	}
	return false
}

// textField is a field of a CSV or TSV line, without its quotes and escapes.
type textField struct {
	text   string
	quoted bool // in CSV
	coded  bool // it has an escape in it, or a quote that is not one of the two around it
}

// fieldRows splits the lines of a CSV or TSV text that are not empty into fields, as
// the reader reads them (CSV: `"` quoting with `""`, unquoted fields trimmed
// of spaces and tabs, as is what follows a closing quote, a line ending at LF or
// CRLF, with a CR right after the LF, and any other CR a part of the field; TSV:
// backslash escapes, a line ending at LF).
func fieldRows(format Format, b []byte) (rows [][]textField) {
	var row []textField
	var field []byte
	quoted, inQuote, coded := false, false, false
	end := func(last bool) {
		f := string(field)
		if format == FormatCSV && !quoted {
			f = strings.Trim(f, " \t")
		}
		row = append(row, textField{f, quoted, coded || inQuote})
		if last {
			if len(row) > 1 || f != "" || quoted {
				rows = append(rows, row)
			}
			row = nil
		}
		field, quoted, coded = field[:0], false, false
	}
	for i := 0; i < len(b); i++ {
		x := b[i]
		switch {
		case inQuote:
			switch {
			case x == '"' && i+1 < len(b) && b[i+1] == '"':
				field, coded = append(field, '"'), true
				i++
			case x == '"':
				inQuote = false
			default:
				field = append(field, x)
			}
		case format == FormatCSV && x == '"' && len(bytes.Trim(field, " \t")) == 0:
			field, inQuote, quoted = field[:0], true, true
		case format == FormatTSV && x == '\\' && i+1 < len(b):
			i++
			field, coded = append(field, tsvUnescape(b[i])...), true
		case x == ',' && format == FormatCSV, x == '\t' && format == FormatTSV:
			end(false)
		case format == FormatCSV && x == '\r' && i+1 < len(b) && b[i+1] != '\n':
			field, coded = append(field, x), true
		case format == FormatCSV && x == '\r': // the line feed comes next, or nothing
			if i++; !quoted && i+1 < len(b) && b[i+1] == '\r' {
				i++
			}
			end(true)
		case x == '\n':
			if format == FormatCSV && i+1 < len(b) && b[i+1] == '\r' {
				i++
			}
			end(true)
		case quoted && (x == ' ' || x == '\t'):
		default:
			field, coded = append(field, x), coded || quoted || format == FormatCSV && (x == '"' || x == '\'')
		}
	}
	if len(field) > 0 || len(row) > 0 {
		end(true)
	}
	return rows
}

// tsvUnescape is the byte a TSV `\x` escape stands for.
func tsvUnescape(x byte) string {
	switch x {
	case 't':
		return "\t"
	case 'n':
		return "\n"
	case 'r':
		return "\r"
	case '0':
		return "\x00"
	case 'b':
		return "\b"
	case 'f':
		return "\f"
	}
	return string(x)
}

// spansKnown reports whether every row of res carries its InputSpan.
func spansKnown(res chtypes.BatchResult) bool {
	for _, r := range res.Rows {
		if r.InputSpan == nil {
			return false
		}
	}
	return true
}

// firstOpen is the index of the first row res did not accept, len(res.Rows)
// when it accepted every one.
func firstOpen(res chtypes.BatchResult) int {
	for i, r := range res.Rows {
		if r.Outcome != chtypes.Accepted {
			return i
		}
	}
	return len(res.Rows)
}

// ingestNext parses the next window of c on t and returns its verdicts,
// advancing c. A refusal or decline is the body's answer and ends the walk.
func (t *Table) ingestNext(c *cursor, checks []Predicate) (Batch, error) {
	if t.c == nil {
		return Batch{}, t.unavailable()
	}
	if c.off > 0 && c.header != nil && c.header.again == nil {
		c.done = true
		return Batch{Declined: padded + " for a later part of the body"}, nil
	}
	c.fit(len(t.cols))
	if !c.keyed && c.format == FormatJSONEachRow && len(t.c.keyed) > 0 {
		fields := 1
		if c.array {
			fields = 2
		}
		var left string
		c.body, left = literalKeys(c.body, fields, t.names(c.format), t.c.keyed)
		c.left = left != ""
	}
	c.keyed = true
	chk := t.checkFilter(checks)
	for {
		if end, next := c.single(); end > 0 {
			if b, answered, err := t.ingestSingle(c, end, next, chk); answered {
				return b, err
			}
			c.shared = true
		}
		end, final := c.next()
		win, lead := c.window(end, final)
		res, err := t.parse(c, win, t.withInference(c.settings(), false), chk)
		if err != nil {
			return t.callAnswer(err)
		}
		if !final && (!spansKnown(res) || (c.off == 0 && c.format == FormatJSONEachRow && res.Framing != nil &&
			(res.Framing.Container == "array") != c.array)) {
			c.whole = true
			continue
		}
		if final {
			c.done = true
			return t.batch(c, win, res, chk, len(res.Rows)), nil
		}
		content := len(win)
		if c.array {
			content--
		}
		accepted, n, j := res.Outcome == chtypes.Accepted, len(res.Rows), firstOpen(res)
		switch {
		case accepted && n >= 2:
			next := c.at(res.Rows[n-1].InputSpan.Off, lead)
			if next <= c.off || next > end {
				c.whole = true
				continue
			}
			b := t.batch(c, win, res, chk, n-1)
			if b.Refused != nil || b.Declined != "" {
				c.done = true
				return b, nil
			}
			c.advance(n-1, next, t)
			return b, nil
		case !accepted && j < n && offset(res.Rows[j].InputSpan.Off)+offset(res.Rows[j].InputSpan.Len)+tailMargin <= content:
			// Refused well before the cut: the cut cannot be why.
			c.done = true
			return t.batch(c, win, res, chk, n), nil
		case !accepted && j >= 2 && j < n:
			// The next window starts at the last record accepted, never at the
			// refused one: a window's start reads a UTF-8 BOM or a `[` that
			// one call refuses mid-body.
			return t.closeAt(c, res, lead, j-1, chk)
		case !accepted && j == n && n >= 2:
			// Refused with every record read: an insert step over the block,
			// such as a merge engine's check (a CollapsingMergeTree sign) or a
			// partition key over a value, not a record. The last record may be
			// the cut's, shortened (a CSV or TSV line cut at the byte limit
			// still parses), so the window is read again without it; a refusal
			// of complete records is the body's. Never grown: a bigger window
			// holds the same rows and more, up to the whole body in one call.
			return t.closeAt(c, res, lead, n-1, chk)
		}
		if c.off == 0 && c.head < 0 && n > 0 {
			c.head = c.at(res.Rows[0].InputSpan.Off, lead)
			if end, _ := c.single(); end > 0 {
				continue
			}
		}
		// Too few records to cut at: grow the window until it holds two, or
		// is the rest of the body.
		c.tried = end
		c.grow *= 2
	}
}

// readsOn reports whether ClickHouse may read the last of lines, which are CSV's, on into the
// line that follows: it skips white space before an element of a Tuple, line ends included, so
// an empty last one does not end with its line. A Point's are numbers, which are never empty.
func (t *Table) readsOn(format Format, lines []byte) bool {
	return (format == FormatCSV || format == FormatCSVWithNames) && bytes.HasSuffix(bytes.TrimRight(lines, " \t\n\v\f\r"), []byte(",")) &&
		slices.ContainsFunc(t.schema.Columns, func(col discovery.Column) bool { return strings.Contains(col.Type, "Tuple(") })
}

// ingestSingle reads the record that single found by itself. It does not answer where the
// reader found something other than that one record, nor where it refused the record while
// reading it, since its message quotes the bytes that follow, nor where it may read on.
func (t *Table) ingestSingle(c *cursor, end, next int, chk *checkState) (Batch, bool, error) {
	final := next == len(c.body)
	if !final && t.readsOn(c.format, c.body[c.off:end]) {
		return Batch{}, false, nil
	}
	win, _ := c.window(end, final)
	res, err := t.parse(c, win, t.withInference(c.settings(), false), chk)
	if err != nil {
		b, err := t.callAnswer(err)
		return b, true, err
	}
	if !final && (len(res.Rows) != 1 || !spansKnown(res) || res.Framing != nil && (res.Framing.Container == "array") != c.array ||
		res.Outcome == chtypes.Rejected && firstOpen(res) == 0) {
		return Batch{}, false, nil
	}
	b := t.batch(c, win, res, chk, len(res.Rows))
	if c.done = final || b.Refused != nil || b.Declined != ""; !c.done {
		c.advance(1, next, t)
	}
	return b, true, nil
}

// closeAt reads the window again up to record j's start, every record in it
// finished, and starts the next window at record j, one the window accepted.
func (t *Table) closeAt(c *cursor, res chtypes.BatchResult, lead, j int, chk *checkState) (Batch, error) {
	next := c.at(res.Rows[j].InputSpan.Off, lead)
	end := next
	var suffix []byte
	if c.array {
		// The `,` before record j cannot end an array; close it after j-1.
		prev := res.Rows[j-1].InputSpan
		end, suffix = c.at(prev.Off, lead)+offset(prev.Len), []byte("]")
	}
	if next <= c.off || end <= c.off || next > len(c.body) || end > next {
		c.done = true
		return Batch{Declined: fmt.Sprintf("chtypes placed record %d outside the window it read", c.rows+j+1)}, nil
	}
	win := make([]byte, 0, len(c.prefix)+end-c.off+len(suffix))
	if c.off > 0 {
		win = append(win, c.prefix...)
	}
	win = append(append(win, c.body[c.off:end]...), suffix...)
	closed, err := t.parse(c, win, t.withInference(c.settings(), false), chk)
	if err != nil {
		return t.callAnswer(err)
	}
	b := t.batch(c, win, closed, chk, len(closed.Rows))
	c.done = b.Refused != nil || b.Declined != ""
	if c.done {
		return b, nil
	}
	if len(closed.Rows) != j || !spansKnown(closed) {
		// The same bytes read twice must give the same records.
		c.done = true
		return Batch{Declined: fmt.Sprintf("chtypes read %d records up to record %d's start, where it had read %d",
			len(closed.Rows), c.rows+j+1, j)}, nil
	}
	c.advance(j, next, t)
	return b, nil
}

// ErrBusy is Engine.IngestRole's answer when no parse slot frees in time: the
// request should be retried shortly, as backpressure, not as an outage.
var ErrBusy = errors.New("typelayer: ingest validation is busy")

// ErrLongBusy is ErrBusy for a body of more than one window, when as many of
// those as there are parse slots are being read, or when the body waited
// between its windows for as long as IngestOptions.TimeLimit in all. Each
// takes seconds, so a retry should wait longer than one after ErrBusy alone.
var ErrLongBusy = fmt.Errorf("%w with other long bodies", ErrBusy)

// ErrTimeLimit is Engine.IngestRole's answer for a body whose windows took
// longer than IngestOptions.TimeLimit to parse: the verdicts of the windows
// read are dropped.
var ErrTimeLimit = errors.New("typelayer: ingest validation took longer than its time limit")

// parseSlots is how many windows Engine.IngestRole parses at once when
// Config.ParseSlots is 0: one per processor, at most eight. A parse is CPU in
// C, so more than one per processor only queues. Eight default windows in
// flight come to at most 0.2 GiB on ClickHouse 26.8 and 1.4 GiB on 26.10, and
// the process settles at about twice that, since every thread a parse has run
// on keeps a window's worth (Limits): measured at 0.45 GiB and 2 to 3 GiB.
func parseSlots() int { return min(runtime.GOMAXPROCS(0), 8) }

// slotWait is how long IngestRole waits for its first parse slot before
// ErrBusy, and a long body for its place before ErrLongBusy: about two
// default windows' parse (some 40 to 55 ms each, measured). A slot is held
// for one window, so a body waits this long only behind a queue.
const slotWait = 100 * time.Millisecond

// take takes a place in sem, in arrival order: Go's runtime serves a full
// channel's blocked senders first come, first served.
// It waits up to wait, then returns busy; a wait of 0 lasts until ctx ends.
func take(ctx context.Context, sem chan struct{}, wait time.Duration, busy error) error {
	select {
	case sem <- struct{}{}:
		return nil
	default:
	}
	var expired <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}
	select {
	case sem <- struct{}{}:
		return nil
	case <-expired:
		return busy
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TakeParseSlot takes one of the slots IngestRole holds for each window,
// waiting up to slotWait for one to free: ErrBusy when none does, the
// context's error when it ends first. release frees it.
func (e *Engine) TakeParseSlot(ctx context.Context) (release func(), err error) {
	if err := take(ctx, e.slots, slotWait, ErrBusy); err != nil {
		return nil, err
	}
	return func() { <-e.slots }, nil
}

// IngestRole parses body as the role's view of table (RoleTable), a window
// at a time, re-acquiring the view for each window and releasing it between
// them, so a rebind waits on one window rather than the whole body. Every
// window must come from the one compiled handle opts.Schema names, or the
// first did: a rebind before or between them is ErrRecompiled, for the client
// to send the body again.
//
// A parse slot is held for one window and given back, so one-window bodies
// take turns with long ones instead of waiting for them to end. A body of
// more than one window also holds one of e.long, of which there are as many
// as slots, from before its first window to its end: at most that many long
// bodies hold results between windows or queue for a slot, and one refused
// has cost no parse. A body that has started waits for its next slot instead
// of being refused after slotWait. A context that ends stops a wait and the
// walk between windows; with a slot free at once, the first window runs
// whatever its state, as one call did.
//
// opts.TimeLimit counts the time inside windows, checked between them, and
// apart from that the waits for a slot (ErrLongBusy), so a body is answered,
// and gives its place back, within about twice the limit however busy the
// process is.
func (e *Engine) IngestRole(ctx context.Context, id tenant.ID, table string, shape RoleShape, format Format, opts IngestOptions, body []byte, checks ...Predicate) (Batch, error) {
	c, err := newCursor(format, opts, body)
	if err != nil {
		return Batch{}, err
	}
	long, err := e.isLong(id, table, shape, opts.Schema, c)
	if err != nil {
		return Batch{}, err
	}
	if long {
		if err := take(ctx, e.long, slotWait, ErrLongBusy); err != nil {
			return Batch{}, err
		}
		defer func() { <-e.long }()
	}

	var out Batch
	schema, started := opts.Schema, false
	var spent, waited time.Duration
	window := func() (Batch, error) {
		wait, busy := slotWait, ErrBusy
		if started {
			wait, busy = 0, ErrLongBusy
			if opts.TimeLimit > 0 {
				wait = max(opts.TimeLimit-waited, 1)
			}
		}
		queued := time.Now()
		err := take(ctx, e.slots, wait, busy)
		waited += time.Since(queued)
		if err != nil {
			return Batch{}, err
		}
		defer func() { <-e.slots }()
		tbl, err := e.roleTableOf(id, table, shape, schema)
		if err != nil {
			return Batch{}, err
		}
		defer tbl.Release()
		schema, started = tbl.schema, true
		start := time.Now()
		defer func() { spent += time.Since(start) }()
		return tbl.ingestNext(c, checks)
	}
	for !c.done {
		if started {
			if err := ctx.Err(); err != nil {
				return Batch{}, err
			}
			if opts.TimeLimit > 0 && spent >= opts.TimeLimit {
				return Batch{}, ErrTimeLimit
			}
		}
		w, err := window()
		if err != nil {
			return Batch{}, err
		}
		if out.merge(w) {
			break
		}
	}
	return out, nil
}

// isLong reports whether c's body takes more than one window of the table.
func (e *Engine) isLong(id tenant.ID, table string, shape RoleShape, schema *discovery.TableSchema, c *cursor) (bool, error) {
	tbl, err := e.roleTableOf(id, table, shape, schema)
	if err != nil {
		return false, err
	}
	defer tbl.Release()
	c.fit(len(tbl.cols))
	_, last := c.next()
	return !last, nil
}
