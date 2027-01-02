package typelayer

import (
	"bytes"
	"encoding/json"
	"iter"
	"maps"
	"slices"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// typeComparison compares columns of a window's rows as ClickHouse reads them from what
// the client sent and as it will read what is stored.
type typeComparison struct {
	table   *Table
	cursor  *cursor
	schema  *compiled // the table's columns, without their expressions
	format  Format    // of what the client sent
	fields  []string  // the columns that are in it
	apart   bool      // the rows were judged by themselves, and are read so
	texts   bool      // they are read without looking for dates in a text
	columns []string  // the ones to compare

	win      []byte // the records, and their answer
	res      chtypes.BatchResult
	own      []map[string]clientText // their fields, nil for a table that needs none
	defaults map[string]bool         // the columns with a DEFAULT
	settled  map[int]bool            // the records that settle accepted
	filled   bool                    // a DEFAULT or the role's check can give a value of columns

	judged, stores map[int]hashedRow // the records judged alone, as sent and as they are stored
}

// hashedRow is a row as exported, with the hashes of its typed columns by hashOf.
type hashedRow struct {
	line   []byte
	hashes map[string]json.RawMessage
}

// typedRow is a record, or some of its columns, to compare.
type typedRow struct {
	at     int               // the record's place in the batch
	sent   []byte            // the client's record, or its text of columns
	judged []json.RawMessage // columns as exported, nil when all of them were sent
	stored []json.RawMessage // columns as they are stored
	filled []bool            // columns whose field is empty, so that a DEFAULT can fill them
}

// comparison compares, in the records of win that res answered, the columns with a Dynamic,
// a Variant or a JSON in another type. ClickHouse can read a value there as one type from a
// CSV or TSV field and store it as another: (1,2) is a tuple there, and the INSERT gets
// [1,2], an array. Their text is the same, so readStored cannot tell. It has no columns where
// there is nothing to compare: a JSON record's value reaches the INSERT as the JSON value it was.
func (t *Table) comparison(c *cursor, win []byte, res chtypes.BatchResult, own []map[string]clientText) *typeComparison {
	cmp := &typeComparison{
		table: t, cursor: c, win: win, res: res, own: own, defaults: map[string]bool{}, settled: map[int]bool{},
		judged: map[int]hashedRow{}, stores: map[int]hashedRow{},
	}
	if c.format == FormatJSONEachRow || len(t.c.source.typed)+len(t.c.source.jsons) == 0 {
		return cmp
	}
	cmp.format, cmp.fields = separated(c.format), t.fieldNames(c)
	for _, col := range t.c.desc {
		cmp.defaults[col.Name] = col.DefaultKind != ""
	}
	for _, name := range t.WireColumns {
		if t.c.source.typed[name] && slices.Contains(cmp.fields, name) {
			cmp.columns = append(cmp.columns, name)
			cmp.filled = cmp.filled || cmp.defaults[name] || t.role.fills(name)
		}
	}
	if len(cmp.columns) > 0 {
		cmp.schema = t.c.alone.typedOnly(t.c.source.typed)
	}
	return cmp
}

// withHashes is the table's own answer to body, each record a body of its own, and the
// hashes of the values it read, so that hashed needs no read of them. It has no hashes
// where only the table's own call answers: when a value can be another than the one in
// body, for a role's check, and when ClickHouse does not take every record.
func (cmp *typeComparison) withHashes(format Format, body []byte, settings map[string]string, insert []chtypes.RowsOption, filter *chtypes.Filter) (chtypes.BatchResult, []hashedRow) {
	if cmp == nil || len(cmp.columns) == 0 || cmp.filled || filter != nil {
		return chtypes.BatchResult{}, nil
	}
	t := cmp.table
	on := t.c.withHashes()
	if on == nil {
		return chtypes.BatchResult{}, nil
	}
	if format != FormatCSVWithNames && format != FormatTSVWithNames && (format == chtypes.JSONCompactEachRow || t.columnList(format) == nil) {
		insert = append(insert, chtypes.WithColumns(t.WireColumns)) // not the hashes
	}
	res, err := exportFrom(on, format, body, settings, insert, nil)
	n := len(t.WireColumns)
	if err != nil || !exportedAll(res, len(res.Rows)) || len(res.ExportColumns) < n || !slices.Equal(res.ExportColumns[:n], t.WireColumns) {
		return chtypes.BatchResult{}, nil
	}
	rows := make([]hashedRow, len(res.Rows))
	for i := range rows {
		line := span(res, i)
		rows[i].hashes = make(map[string]json.RawMessage, len(res.ExportColumns)-n)
		for _, name := range slices.Backward(res.ExportColumns[n:]) { // no hash has a comma in it
			at := bytes.LastIndexByte(line, ',')
			if at < 0 {
				return chtypes.BatchResult{}, nil
			}
			rows[i].hashes[name] = bytes.TrimSpace(bytes.TrimSuffix(line[at+1:], []byte("]")))
			line = line[:at]
		}
		line = append(line, ']') // in place of the comma
		rows[i].line, res.Spans[i] = line, &chtypes.Span{Off: res.Spans[i].Off, Len: uint64(len(line))}
	}
	res.ExportColumns = t.WireColumns
	return res, rows
}

// cells is the row's cells and hashes by column, as exportedCells has them.
func (row hashedRow) cells(columns []string) map[string]json.RawMessage {
	named := cellsByName(row.line, columns)
	if named != nil {
		maps.Copy(named, row.hashes)
	}
	return named
}

// row is record i, judged as line, and source the cells that the INSERT gets as the
// client's text. It has no columns when line is not a row.
func (cmp *typeComparison) row(i int, line []byte, source map[string]json.RawMessage) typedRow {
	row := typedRow{at: i, sent: inputOf(cmp.win, cmp.res.Rows[i])}
	cells := cmp.table.cells(line)
	if cells == nil {
		return row
	}
	var fields map[string]clientText
	if cmp.own != nil {
		fields = cmp.own[i]
	}
	for _, name := range cmp.columns {
		judged := cells[slices.Index(cmp.table.WireColumns, name)]
		stored, sourced := source[name]
		if !sourced {
			stored = judged
		}
		_, sent := fields[name]
		row.judged, row.stored = append(row.judged, judged), append(row.stored, stored)
		row.filled = append(row.filled, fields != nil && !sent && cmp.defaults[name] && cmp.table.c.source.fields[name] == nil)
	}
	return row
}

// groups yields rows as they were judged and have to be read: beside each other, and those
// in alone each by itself.
func (cmp *typeComparison) groups(rows []typedRow, alone map[int]bool) iter.Seq[[]typedRow] {
	return func(yield func([]typedRow) bool) {
		var together, apart []typedRow
		for _, row := range rows {
			if alone[row.at] {
				apart = append(apart, row)
			} else {
				together = append(together, row)
			}
		}
		cmp.apart = false
		if len(together) > 0 && !yield(together) {
			return
		}
		cmp.apart = true
		for part := range parts(apart, func(row typedRow) int { return len(row.sent) }) {
			if !yield(part) {
				return
			}
		}
	}
}

// settle answers the rows that need not be read back, and returns the others. What a row
// stores is known when its cells read as the same values, of the same types, as the record
// that was judged: accepted then, or, when only a type is another one, declined. A JSON
// also depends on the rows beside it, and a time at the end of its range is moved.
func (cmp *typeComparison) settle(rows []*insertRow, alone map[int]bool, out Batch) (rest []*insertRow) {
	if len(cmp.columns) == 0 {
		return rows
	}
	src := cmp.table.c.source
	for name := range src.texts {
		if src.jsons[name] || !src.typed[name] || cmp.defaults[name] && !slices.Contains(cmp.columns, name) {
			return rows
		}
	}
	var compared []typedRow
	at := map[int]*insertRow{}
	for _, row := range rows {
		if typed := cmp.row(row.at, row.judged, row.source); len(typed.judged) == 0 || atRangeEnd(row.judged) {
			rest = append(rest, row)
		} else {
			compared, at[row.at] = append(compared, typed), row
		}
	}
	for group := range cmp.groups(compared, alone) {
		answers := make([]told, len(group))
		if !cmp.cursor.unsettled {
			copy(answers, cmp.hashed(group))
		}
		left := 0
		for n, told := range answers {
			i := group[n].at
			switch told.answer {
			case sameValue:
				if cmp.settled[i] = true; len(at[i].source) > 0 {
					out.Rows[i].Source = at[i].source
				}
			case otherValue:
				out.Rows[i] = otherType(cmp.table.columnName(told.column))
			default:
				rest, left = append(rest, at[i]), left+1
			}
		}
		cmp.cursor.unsettled = cmp.cursor.unsettled || left > len(group)/2
	}
	return rest
}

// compareTypes declines the rows of out that would not be stored as what the client sent.
func (cmp *typeComparison) compareTypes(alone map[int]bool, out Batch) {
	if len(cmp.columns) == 0 {
		return
	}
	var rows []typedRow
	for i, v := range out.Rows {
		if row := cmp.row(i, v.Line, v.Source); len(row.judged) > 0 && !cmp.settled[i] {
			rows = append(rows, row)
		}
	}
	for group := range cmp.groups(rows, alone) {
		cmp.decline(group, "", out)
	}
}

// same reports whether rows hold the same types and values both ways: ClickHouse's
// Native format gives each value with its type.
func (cmp *typeComparison) same(rows []typedRow) bool {
	if len(rows) == 0 {
		return true
	}
	sent := cmp.sent(cmp.schema, rows, chtypes.Native).Payload
	return sent != nil && bytes.Equal(sent, cmp.stored(cmp.schema, rows, chtypes.Native).Payload)
}

// told is what the hashes of a row's cells tell.
type told struct {
	answer byte
	column string // of otherText and otherValue, the first one
}

const (
	notTold byte = iota
	sameValue
	otherText  // read as another value, which is written in another way
	otherValue // written the same, of another type
)

// hashed tells the rows in which a value is another one, or of another type, by the hashes
// of both. It cannot tell where there is no hash, where an INSERT can store a DEFAULT for a
// null, where a path of a JSON can be kept in another place (cappedAt), and where a cell is
// not the one judged, as a value of the role's check is not: the table compared with reads
// something else, which row gets as stored. A DEFAULT that filled an empty field has only
// to read back as it was judged.
//
// It is nil when ClickHouse does not read one of the rows.
func (cmp *typeComparison) hashed(rows []typedRow) []told {
	sent, stored := cmp.withHash(rows, cmp.judged, cmp.sent), cmp.withHash(rows, cmp.stores, cmp.stored)
	if sent == nil || stored == nil {
		return nil
	}
	out := make([]told, len(rows))
	for r, row := range rows {
		read, back, unsure := sent[r], stored[r], false
		for i, name := range cmp.columns {
			switch cell, hash := read[name], read[hashOf(name)]; {
			case cell == nil || hash == nil:
				unsure = true
			case row.judged != nil && !bytes.Equal(cell, row.judged[i]):
				unsure = unsure || !row.filled[i] || !bytes.Equal(back[name], row.judged[i])
				row.stored[i] = cell
			case cmp.defaults[name] && string(cell) == "null":
				unsure = true
			case !bytes.Equal(cell, back[name]):
				out[r] = told{otherText, name}
			case !bytes.Equal(hash, back[hashOf(name)]):
				out[r] = told{otherValue, name}
			case cmp.table.c.source.cappedAt(name, cell):
				unsure = true
			}
			if out[r].answer != notTold {
				break
			}
		}
		if out[r].answer == notTold && !unsure {
			out[r].answer = sameValue
		}
	}
	return out
}

// withHash is the cells of rows with their hashes: from known, the calls that have read all
// of them before, or from a call of read. It is nil when ClickHouse does not read one.
func (cmp *typeComparison) withHash(rows []typedRow, known map[int]hashedRow, read func(*compiled, []typedRow, Format) chtypes.BatchResult) []map[string]json.RawMessage {
	out := make([]map[string]json.RawMessage, len(rows))
	if !slices.ContainsFunc(rows, func(row typedRow) bool { return known[row.at].line == nil }) {
		for i, row := range rows {
			out[i] = known[row.at].cells(cmp.table.WireColumns)
		}
		return out
	}
	res := read(cmp.table.c.alone.hashes(cmp.table.c.source), rows, chtypes.JSONCompactEachRow)
	if res.Rows == nil {
		return nil
	}
	for i := range rows {
		out[i] = exportedCells(res, i)
	}
	return out
}

// decline declines the rows that would not be stored as what the client sent. The hashes
// tell nearly all of them. Among the others it looks for them by halves, and when maxRereads
// calls have not told some rows apart, it declines them all. column is the one compared, ""
// for several.
func (cmp *typeComparison) decline(rows []typedRow, column string, out Batch) {
	capped := slices.ContainsFunc(cmp.columns, func(name string) bool { return cmp.table.c.source.cappedAt(name, nil) })
	if len(rows) == 0 || capped && cmp.same(rows) {
		return
	}
	c := cmp.cursor
	answers := cmp.hashed(rows)
	var left []typedRow
	if answers == nil {
		left = rows
	}
	for i, told := range answers {
		switch told.answer {
		case notTold:
			left = append(left, rows[i])
		case otherText, otherValue:
			out.Rows[rows[i].at] = otherType(cmp.table.columnName(told.column))
		}
	}
	what := "the row"
	if column != "" {
		what = cmp.table.columnName(column)
	}
	var search func(rows []typedRow)
	search = func(rows []typedRow) {
		switch {
		case cmp.same(rows):
		case len(rows) > 1 && c.rereads < maxRereads:
			c.rereads += 2
			search(rows[:len(rows)/2])
			search(rows[len(rows)/2:])
		default:
			for _, row := range rows {
				if out.Rows[row.at] = otherType(what); len(rows) > 1 {
					out.Rows[row.at].Message = "the row was not checked by itself: too many rows of the body hold a value that would be stored as another type"
				}
			}
		}
	}
	search(left)
}

// alike compares columns, of which the client's own text is sent.
func (t *Table) alike(c *cursor, columns ...string) *typeComparison {
	return &typeComparison{table: t, cursor: c, schema: t.c.alone.schema(""), format: chtypes.JSONCompactEachRow, fields: columns, columns: columns}
}

// textRow is a row to compare, texts the client's own of cells.
func textRow(at int, texts, cells []json.RawMessage) typedRow {
	sent := []byte{'['} // not by EncodeCells: a space in it can be in a String
	for i, text := range texts {
		if i > 0 {
			sent = append(sent, ',')
		}
		sent = append(sent, text...)
	}
	return typedRow{at: at, sent: append(sent, ']'), stored: cells}
}

// declineStored declines the rows of cells, of the column named, that the INSERT would not
// store as it would the client's text.
func (t *Table) declineStored(c *cursor, column string, cells []givenUp, out Batch) {
	var rows []typedRow
	for _, g := range cells {
		rows = append(rows, textRow(g.row.at, []json.RawMessage{g.text}, []json.RawMessage{g.cell}))
	}
	t.alike(c, column).decline(rows, column, out)
}

// otherTimes returns the ones of cells, by column, with a freeTime that the client wrote in
// another way: ClickHouse stores that as a String, as it was sent, when a row beside it has
// a text at the same path. So ClickHouse reads the record once more without looking for
// dates in it, and the text of each such time has to be the one it exported. A CSV or TSV
// record is read once for all of its columns, and a JSON one's columns each by itself.
func (cmp *typeComparison) otherTimes(cells map[string][]givenUp) map[string][]givenUp {
	c, src, other := cmp.cursor, cmp.table.c.source, map[string][]givenUp{}
	if c.format == FormatJSONEachRow {
		for name, some := range cells {
			other[name] = cmp.table.alike(c, name).timesOfOthers(map[string][]givenUp{name: some})[name]
		}
		return other
	}
	read := cmp.table.alike(c)
	read.format, read.fields, read.win, read.res = cmp.format, cmp.fields, cmp.win, cmp.res
	untyped := func(name string) bool { return !src.typed[name] }
	if !slices.ContainsFunc(slices.Collect(maps.Keys(cells)), untyped) {
		read.schema = cmp.schema
	}
	return read.timesOfOthers(cells)
}

// timesOfOthers is otherTimes for the columns that one read of cmp has.
func (cmp *typeComparison) timesOfOthers(cells map[string][]givenUp) map[string][]givenUp {
	c, src, other := cmp.cursor, cmp.table.c.source, map[string][]givenUp{}
	given, alone := map[int]map[string]givenUp{}, map[int]bool{} // by record
	for name, some := range cells {
		for _, g := range some {
			leaves, _ := readLeaves(g.cell, true)
			src.places[name].mark(g.cell, leaves)
			if leaves != nil && !slices.ContainsFunc(leaves, func(leaf jsonLeaf) bool { return freeTime(g.cell, leaf) }) {
				continue
			}
			if given[g.row.at] == nil {
				given[g.row.at] = map[string]givenUp{}
			}
			given[g.row.at][name], alone[g.row.at] = g, g.row.alone
		}
	}
	var rows []typedRow
	for _, at := range slices.Sorted(maps.Keys(given)) {
		row := typedRow{at: at}
		if cmp.win != nil {
			row.sent = inputOf(cmp.win, cmp.res.Rows[at])
		} else {
			row = textRow(at, []json.RawMessage{given[at][cmp.fields[0]].text}, nil)
		}
		rows = append(rows, row)
	}
	cmp.texts = true
	var compare func(rows []typedRow)
	compare = func(rows []typedRow) {
		texts := cmp.sent(cmp.schema, rows, chtypes.JSONCompactEachRow)
		if texts.Rows == nil && len(rows) > 1 && c.rereads < maxRereads {
			c.rereads += 2
			compare(rows[:len(rows)/2])
			compare(rows[len(rows)/2:])
			return
		}
		for i, row := range rows {
			var read map[string]json.RawMessage
			if texts.Rows != nil {
				read = exportedCells(texts, i)
			}
			for name, g := range given[row.at] {
				if read == nil || !src.sameTimes(name, g.cell, read[name]) {
					other[name] = append(other[name], g)
				}
			}
		}
	}
	for group := range cmp.groups(rows, alone) {
		compare(group)
	}
	return other
}

func otherType(what string) RowVerdict {
	return RowVerdict{Declined: true, Message: what + " holds a value that would be stored as another type"}
}

// sent reads what the client sent of rows, a record as the window was read.
func (cmp *typeComparison) sent(schema *compiled, rows []typedRow, export Format) chtypes.BatchResult {
	var body []byte
	starts := make([]int, len(rows))
	for i, row := range rows {
		body, starts[i] = appendRecord(cmp.format, body, row.sent)
	}
	return cmp.read(schema, cmp.format, body, len(rows), cmp.fields, export, starts...)
}

// stored reads the cells of rows as the INSERT will.
func (cmp *typeComparison) stored(schema *compiled, rows []typedRow, export Format) chtypes.BatchResult {
	lines := make([][]json.RawMessage, len(rows))
	for i, row := range rows {
		lines[i] = row.stored
	}
	return cmp.read(schema, chtypes.JSONCompactEachRow, encodeRows(lines), len(rows), cmp.columns, export)
}

// encodeRows is rows as JSONCompactEachRow, nil when a cell is not JSON.
func encodeRows(rows [][]json.RawMessage) (body []byte) {
	for _, cells := range rows {
		line, err := EncodeCells(cells)
		if err != nil {
			return nil
		}
		body = append(append(body, line...), '\n')
	}
	return body
}

// read is an empty result when ClickHouse did not take every record of body, each where starts
// has it.
func (cmp *typeComparison) read(schema *compiled, format Format, body []byte, records int, columns []string, export Format, starts ...int) chtypes.BatchResult {
	if schema == nil {
		return chtypes.BatchResult{}
	}
	settings := cmp.table.withInference(cmp.cursor.later, records == 1)
	if cmp.apart {
		settings = cmp.table.apart(cmp.cursor.later, records)
	}
	settings["input_format_csv_detect_header"], settings["input_format_tsv_detect_header"] = "0", "0" // sent leaves it out
	if format == FormatTSV {
		body, settings = cmp.table.underHeader(body, columns, settings, starts)
	}
	if cmp.texts {
		settings["input_format_try_infer_dates"], settings["input_format_try_infer_datetimes"] = "0", "0"
	}
	insert := []chtypes.RowsOption{chtypes.WithColumns(columns)}
	if cmp.cursor.whole {
		insert = append(insert, chtypes.WithMemoryLimit(wholeMemory))
	}
	var res chtypes.BatchResult
	var err error
	if export == chtypes.Native {
		if cmp.table.c.written != nil { // as the rows were judged
			maps.Copy(settings, exportSettings)
		}
		res, err = previewRows(schema.schema, format, body, settings, export, insert)
	} else {
		res, err = exportFrom(schema, format, body, settings, insert, nil)
	}
	if err != nil || !exportedAll(res, records) || misplaced(res, starts...) {
		return chtypes.BatchResult{}
	}
	return res
}

// exportedCells is the i-th row of res as its cells by column.
func exportedCells(res chtypes.BatchResult, i int) map[string]json.RawMessage {
	return cellsByName(span(res, i), res.ExportColumns)
}

func cellsByName(line []byte, columns []string) map[string]json.RawMessage {
	var cells []json.RawMessage
	line, _ = literalKeys(line, 0, nil, nil)
	if json.Unmarshal(line, &cells) != nil || len(cells) != len(columns) {
		return nil
	}
	named := make(map[string]json.RawMessage, len(cells))
	for n, name := range columns {
		named[name] = cells[n]
	}
	return named
}

// typedOnly is the table with the types of the typed columns, and with the others as
// ones that are read and not kept; nil when it does not compile. See schema.
func (a *alone) typedOnly(typed map[string]bool) *compiled {
	return a.lazy(&a.typed, func() []colDecl {
		cols := typesOnly(a.cols)
		for i, c := range cols {
			if !typed[c.Name] {
				cols[i].DefaultKind = "EPHEMERAL"
			}
		}
		return cols
	})
}

// hashes is typedOnly with a column after each typed one, and each JSON, that has the hash
// of its value, in which the types of all that it holds count, but for those of one value
// whose bytes are the same: an Int64 and a UInt64, or a type and its Nullable.
func (a *alone) hashes(src *sourceColumns) *compiled {
	return a.lazy(&a.hashed, func() (cols []colDecl) {
		for _, c := range typesOnly(a.cols) {
			if !src.typed[c.Name] && !src.jsons[c.Name] {
				c.DefaultKind = "EPHEMERAL"
				cols = append(cols, c)
				continue
			}
			cols = append(cols, c, colDecl{Name: hashOf(c.Name), Type: "Nullable(String)", DefaultKind: "DEFAULT", DefaultExpression: hashExpression(c.Name)})
		}
		return cols
	})
}

// hashOf names the column with the hash of the one named column.
func hashOf(column string) string { return "hash of " + column }

func hashExpression(column string) string {
	return "hex(sipHash128(" + chsql.QuoteIdent(column) + "))"
}
