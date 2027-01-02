package typelayer

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"iter"
	"maps"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

var (
	// inferredType is a type whose value ClickHouse types by its text, so its
	// own JSON output, which writes the float 20.0 as 20, can read back as
	// another type.
	inferredType = regexp.MustCompile(`\b(JSON|Dynamic|Variant)\b`)
	storesType   = regexp.MustCompile(`\b(Dynamic|Variant|Geometry)\b`)
	floatType    = regexp.MustCompile(`\bB?Float(16|32|64)\b|\b(Point|Ring|LineString|MultiLineString|Polygon|MultiPolygon|Geometry)\b`)
	timeType     = regexp.MustCompile(`\b(DateTime64|Date32|Time|Time64)\b`)
	clockType    = regexp.MustCompile(`\b(Date|Date32|DateTime|DateTime64|Time|Time64)\b`)

	// timeText matches a JSON string that starts as ClickHouse writes a time or date.
	timeText = regexp.MustCompile(`^"(\d{4}-\d\d-\d\d|-?\d+:\d\d:\d\d)`)

	// readBeside matches a type in which nothing keeps the values of a JSON apart from the
	// ones before them: a Map's are rows of one JSON column, and so is a path of a JSON
	// that is declared as Dynamic.
	readBeside = regexp.MustCompile(`Map\(|JSON\(.*Dynamic`)

	// dropsType matches a type that can store nothing for a value: at a path it skips, a
	// key it does not have, or a place past its last.
	dropsType = regexp.MustCompile(`\b(SKIP|Tuple|Nested|Point|Ring|(Multi)?(Point|LineString|Polygon))\b`)

	// timeZeros matches the zeros after the last digit of a time's fraction.
	timeZeros = regexp.MustCompile(`(:\d\d(?:\.\d*[1-9])?)\.?0*(Z?"$)`)
)

// rangeEnds start the text ClickHouse writes for a time or date at an end of
// its type's range, where the INSERT may store another one than was judged. One
// before the year 1 in UTC is refused (beforeYearOne).
var rangeEnds = [][]byte{[]byte(`"0000-01-01`), []byte(`"1900-01-01`), []byte(`"2299-12-31`), []byte(`"9999-12-31`), []byte(`999:59:59`)}

func atRangeEnd(line []byte) bool {
	return slices.ContainsFunc(rangeEnds, func(end []byte) bool { return bytes.Contains(line, end) })
}

// maxSourced bounds a row with the client's text in it, its column names included:
// about what a NATS server takes by default.
const maxSourced = 1000 << 10

// sourceColumns are the columns of a table whose exported cell the INSERT can
// store as something else than the value chtypes judged.
type sourceColumns struct {
	texts    map[string]bool            // stored by the text of the value: of an inferred type or, on 26.3, holding a float
	variants map[string]bool            // of those, the ones with a Variant, which picks a member by the text of any value
	places   map[string]*declared       // of those, where a type declares times and JSON
	clocks   map[string]bool            // of those, the ones that declare a time or date type
	jsons    map[string]bool            // of those, the ones with a JSON type
	times    map[string]bool            // only where a time is at an end of its range
	dynamics map[string]bool            // of texts on 26.3, the ones with a Dynamic (besideOthers)
	typed    map[string]bool            // with a Dynamic, a Variant or a JSON in another type, which keep the type of each value
	inexact  bool                       // 26.3, which does not read back every float it writes
	coarse   map[string]bool            // of a type with a BFloat16, whose last digit is the third
	beside   map[string]bool            // of jsons, the ones read by what is before a value in any case (readBeside)
	mixable  map[string][]uint64        // of beside, where the JSON types itself declare a Dynamic: its paths (mixedRecords)
	capped   map[string]bool            // of jsons, the ones with max_dynamic_paths
	docs     bool                       // jsons has any
	arrays   map[string]bool            // of texts, the arrays
	drops    map[string]map[string]bool // of texts, the ones whose type stores no value at some keys: the names it declares
	tuples   map[string]*elements       // of drops, where the type has Tuples with names
	fields   map[string]*csvTuple       // the Tuples, which CSV has in several fields
	fielded  map[string]bool            // with a Dynamic, and whether one is in another type's text in CSV too (typedByOthers)
	names    int                        // the bytes all the wire columns' names take in an event
}

func newSourceColumns(clickhouse string, desc []chtypes.Column) *sourceColumns {
	m := &sourceColumns{
		texts: map[string]bool{}, variants: map[string]bool{}, places: map[string]*declared{}, clocks: map[string]bool{}, jsons: map[string]bool{}, beside: map[string]bool{}, mixable: map[string][]uint64{}, capped: map[string]bool{}, typed: map[string]bool{},
		times: map[string]bool{}, dynamics: map[string]bool{}, coarse: map[string]bool{}, arrays: map[string]bool{}, drops: map[string]map[string]bool{},
		tuples: map[string]*elements{}, fields: map[string]*csvTuple{}, fielded: map[string]bool{},
		inexact: chversion.Line(clickhouse) == "26.3",
	}
	for _, c := range desc {
		m.names += len(c.Name) + len(`"",`)
		if strings.Contains(c.Type, "Dynamic") {
			m.fielded[c.Name] = dynamicInText(c.Type)
		}
		if tuple := csvTupleOf(c.Type, m.inexact); tuple != nil {
			m.fields[c.Name] = tuple
		}
		if storesType.MatchString(c.Type) {
			m.typed[c.Name] = true
		}
		switch {
		case inferredType.MatchString(c.Type), m.inexact && floatType.MatchString(c.Type):
			m.texts[c.Name] = true
			m.variants[c.Name] = strings.Contains(c.Type, "Variant(")
			m.places[c.Name] = placesOf(c.Type, false)
			m.clocks[c.Name] = clockType.MatchString(c.Type)
			m.jsons[c.Name] = strings.Contains(c.Type, "JSON")
			if m.jsons[c.Name] && !strings.HasPrefix(chsql.BaseType(c.Type), "JSON") {
				m.typed[c.Name] = true
			}
			m.beside[c.Name] = m.jsons[c.Name] && readBeside.MatchString(c.Type)
			if base := chsql.BaseType(c.Type); m.beside[c.Name] && strings.HasPrefix(base, "JSON(") && !strings.Contains(base, "Map(") {
				m.mixable[c.Name] = dynamicPaths(base)
			}
			m.capped[c.Name] = m.jsons[c.Name] && strings.Contains(c.Type, "max_dynamic_paths")
			m.docs = m.docs || m.jsons[c.Name]
			m.dynamics[c.Name] = m.inexact && strings.Contains(c.Type, "Dynamic")
			m.coarse[c.Name] = strings.Contains(c.Type, "BFloat16")
			m.arrays[c.Name] = strings.HasPrefix(c.Type, "Array(")
			if dropsType.MatchString(c.Type) {
				m.drops[c.Name] = map[string]bool{}
				declaredNames(c.Type, m.drops[c.Name])
				m.tuples[c.Name] = elementsOf(c.Type)
			}
		case timeType.MatchString(c.Type):
			m.times[c.Name] = true
		}
	}
	return m
}

// dynamicPaths is the paths that typ, a JSON type, declares with a Dynamic in their type.
func dynamicPaths(typ string) (paths []uint64) {
	for _, arg := range typeArgs(strings.TrimSuffix(strings.TrimPrefix(typ, "JSON("), ")")) {
		if path, of := elementName(arg); path != "" && strings.Contains(of, "Dynamic") {
			paths = append(paths, pathBelow(0, path))
		}
	}
	return paths
}

// declaredNames puts in names the ones of a Tuple's elements and of a JSON's paths in typ.
func declaredNames(typ string, names map[string]bool) {
	of, args, ok := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	if !ok {
		return
	}
	for _, arg := range typeArgs(args) {
		name, element := elementName(arg)
		if of == "JSON" && strings.HasPrefix(arg, "SKIP ") {
			continue
		}
		for part := range strings.SplitSeq(name, ".") {
			names[part] = true
		}
		declaredNames(element, names)
	}
}

// csvTuple is a Tuple, which a CSV line has a field for each element of.
type csvTuple struct {
	elements []*csvTuple // nil for one that is no Tuple
	oldNull  bool        // read by ClickHouse 26.3
}

// csvTupleOf is typ as a csvTuple, nil when it is none. ClickHouse 26.3, which old is
// for, reads a Nullable Tuple as one too, later ones as one field.
func csvTupleOf(typ string, old bool) *csvTuple {
	name, args, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	all := typeArgs(args)
	switch {
	case name == "Point":
		return &csvTuple{elements: make([]*csvTuple, 2), oldNull: old}
	case name == "Nullable" && old, name == "SimpleAggregateFunction":
		return csvTupleOf(all[len(all)-1], old)
	case name == "Tuple":
		tuple := &csvTuple{oldNull: old}
		for _, arg := range all {
			_, element := elementName(arg)
			tuple.elements = append(tuple.elements, csvTupleOf(element, old))
		}
		return tuple
	}
	return nil
}

// width is how many fields of record t is read from, starting at at: one when a column is
// left empty, or when \N stands for one in another or, on 26.3, for any.
func (t *csvTuple) width(record []textField, at int, inner bool) (n int) {
	if t == nil {
		return 1
	}
	if at < len(record) && !record[at].quoted && (!inner && record[at].text == "" || (inner || t.oldNull) && record[at].text == `\N`) {
		return 1
	}
	for _, element := range t.elements {
		n += element.width(record, at+n, true)
	}
	return n
}

// dynamicInText reports whether typ has a Dynamic whose value is a part of a CSV field.
func dynamicInText(typ string) bool {
	name, args, _ := strings.Cut(strings.TrimSuffix(chsql.BaseType(typ), ")"), "(")
	if name == "Tuple" {
		return slices.ContainsFunc(typeArgs(args), func(arg string) bool {
			_, element := elementName(arg)
			return dynamicInText(element)
		})
	}
	return name != "Dynamic" && strings.Contains(args, "Dynamic")
}

// elements is where a type has Tuples with names. A JSON takes a key with a dot in it as
// a path, and each path once; such a Tuple takes a key only as its element is named, and
// the first of two values. It is nil for a type without one.
type elements struct {
	names  map[string]*elements // a Tuple's elements by name, nil for one whose type has none
	places []*elements          // and in order
	each   *elements            // what an Array or a Map holds
	paths  map[uint64]*elements // the paths that a JSON declares (pathBelow)
}

// takesObjects matches a type that keeps an object's keys, or has a part that does.
var takesObjects = regexp.MustCompile(`\b(?:Map|JSON|Dynamic)\b`)

func elementsOf(typ string) *elements {
	name, args, _ := strings.Cut(strings.TrimSuffix(chsql.BaseType(typ), ")"), "(")
	all := typeArgs(args)
	switch name {
	case "Array":
		if each := elementsOf(args); each != nil {
			return &elements{each: each}
		}
	case "Map":
		if each := elementsOf(all[len(all)-1]); each != nil {
			return &elements{each: each}
		}
	case "Nested":
		return &elements{each: elementsOf("Tuple(" + args + ")")}
	case "Variant":
		var one *elements
		for _, member := range all {
			of := elementsOf(member)
			if of != nil && one != nil || of == nil && takesObjects.MatchString(member) {
				return nil // whichever the value is of
			}
			one = cmp.Or(one, of)
		}
		return one
	case "Tuple":
		tuple, some := &elements{names: map[string]*elements{}}, false
		for _, arg := range all {
			element, typ := elementName(arg)
			of := elementsOf(typ)
			if element != "" {
				tuple.names[element] = of
			}
			tuple.places, some = append(tuple.places, of), some || element != "" || of != nil
		}
		if some {
			return tuple
		}
	case "JSON":
		declared := map[uint64]*elements{}
		for _, arg := range all {
			if path, typ := elementName(arg); path != "" && !strings.HasPrefix(arg, "SKIP ") {
				if of := elementsOf(typ); of != nil {
					declared[pathBelow(0, path)] = of
				}
			}
		}
		if len(declared) > 0 {
			return &elements{paths: declared}
		}
	}
	return nil
}

// notTaken is the places of the ones of leaves, the values of text, that a Tuple of e's
// type does not take when it reads the object they are in.
func (e *elements) notTaken(text []byte, leaves []jsonLeaf) map[int]bool {
	if e == nil {
		return nil
	}
	type box struct {
		end  int
		of   *elements
		path uint64 // in the JSON that it is in
		seen map[string]bool
	}
	var open []box
	not := map[int]bool{}
	for i, leaf := range leaves {
		for len(open) > 0 && leaf.start >= open[len(open)-1].end {
			open = open[:len(open)-1]
		}
		in := box{end: leaf.end, of: e}
		if len(open) > 0 {
			out := &open[len(open)-1]
			in.of = nil
			switch of := out.of; {
			case of == nil:
			case leaf.element && of.each == nil && leaf.place <= len(of.places):
				in.of = of.places[leaf.place-1]
			case leaf.element, of.each != nil:
				in.of = of.each
			case len(of.names) > 0:
				key := keyOf(text, leaf)
				element, ok := of.names[key]
				if not[i] = !ok || out.seen[key]; out.seen == nil {
					out.seen = map[string]bool{}
				}
				in.of, out.seen[key] = element, true
			case of.paths != nil:
				in.of, in.path = of, pathBelow(out.path, keyOf(text, leaf))
				if declared, ok := of.paths[in.path]; ok {
					in.of, in.path = declared, 0
				}
			}
		}
		if leaf.kind == '[' || leaf.kind == '{' {
			open = append(open, in)
		}
	}
	return not
}

// storedChecks is the part of checks whose answer can be another on the stored
// row than on the record. A computed column is taken to read every other one.
func (t *Table) storedChecks(checks []Predicate) (stored []Predicate) {
	source := t.c.source
	for _, p := range checks {
		moves := source.texts[p.Column] || source.times[p.Column]
		i := slices.IndexFunc(t.c.desc, func(c chtypes.Column) bool { return c.Name == p.Column })
		if i >= 0 && (t.c.desc[i].DefaultKind == chtypes.KindMaterialized || t.c.desc[i].DefaultKind == chtypes.KindAlias) {
			moves = len(source.texts) > 0 || len(source.times) > 0
		}
		if moves {
			stored = append(stored, p)
		}
	}
	return stored
}

// insertRow is a row of a window in the form the INSERT would get it in.
type insertRow struct {
	at     int                        // the record's place in the batch
	judged []byte                     // the exported row, which the INSERT has to read line as
	line   []byte                     // the row in this form
	source map[string]json.RawMessage // the cells of line that are the client's own text
	own    map[string]clientText      // that text of each cell a source column has
	other  map[string]bool            // the columns whose cell is not source's, though the client wrote it in another way
	whole  map[string]json.RawMessage // the client's text of a Variant's cell with what own leaves out (withoutDropped)
	alone  bool                       // read as a body of its own (judgeAlone)
	moved  bool                       // judged has become what line was read as
}

// clientText is a cell as the client wrote it. One that is not JSON to encoding/json, a
// tuple in a CSV field or a -inf in a JSON record, cannot go to the worker as it is.
type clientText struct {
	text json.RawMessage // nil for a Tuple in several CSV fields
	json bool
}

// givenUp is a cell of row that the INSERT gets as exported, though text, the client's,
// is written in another way.
type givenUp struct {
	row        *insertRow
	text, cell json.RawMessage
}

// readStored reads rows of out, whose client's text is own and of which alone holds
// the ones judged by judgeAlone, a second time as the INSERT will: every row of a
// table with a column whose value ClickHouse types by its text, or whose float it
// may read as another. Such a column is sent the client's own text of the value
// wherever ClickHouse writes another one, so that the INSERT stores what it would
// store of the client's body. A cell keeps that text only if ClickHouse's own reader
// exports it as the very value its verdict was given for; else the exported cell is
// sent, and a row that is read as another one then, or not at all, is declined. So
// nothing rests on the cuts Go makes in the client's text, and no row is accepted
// that ClickHouse cannot read.
//
// A row that cmp settles is not read here: its cells were compared with the record's.
//
// A time that the INSERT moves to the end of its range is published as moved.
//
// A role's check has to hold for the stored row too, with the client's text and
// without: an event can still lose it (a queue that takes smaller events only),
// or reach a worker that does not know the field.
func (t *Table) readStored(c *cursor, own []map[string]clientText, alone map[int]bool, cmp *typeComparison, chk *checkState, out Batch) {
	every := len(t.c.source.texts) > 0
	if !every && len(t.c.source.times) == 0 {
		return
	}
	var rows []*insertRow
	for i, v := range out.Rows {
		if v.Line == nil || !every && !atRangeEnd(v.Line) {
			continue
		}
		row := &insertRow{at: i, judged: v.Line, line: v.Line, alone: alone[i]}
		if every {
			if declined := t.takeOwn(c, cmp, row, own[i]); declined != "" {
				out.Rows[i] = RowVerdict{Declined: true, Message: declined}
				continue
			}
		}
		rows = append(rows, row)
	}
	if every && chk.stored == nil {
		rows = cmp.settle(rows, alone, out)
	}
	defer t.declineOther(c, cmp, slices.Clone(rows), out)
	var sourced []*insertRow
	for len(rows) > 0 {
		var again, unread []*insertRow
		for i, read := range t.readRows(c, rows, chk.stored, cmp) {
			row, v := rows[i], &out.Rows[rows[i].at]
			switch {
			case read.CheckReason != "" || chk.stored != nil && !read.refused && read.Line == nil:
				failCheck(v, read)
				continue
			case read.Line == nil && !read.refused:
				*v = RowVerdict{Declined: true, Message: "the row could not be read back as it would be stored"}
				continue
			case read.Line == nil && len(row.source) > 0:
				unread = append(unread, row)
				continue
			case !bytes.Equal(read.Line, row.judged):
				next, declined := t.reform(c, row, read.Line)
				if declined != "" {
					*v = RowVerdict{Declined: true, Message: declined}
					continue
				}
				if next {
					again = append(again, row)
					continue
				}
			}
			if chk.stored != nil && t.c.source.besideOthers(t.WireColumns, row.line) {
				failCheck(v, readBack{})
				continue
			}
			v.Line = row.judged
			if len(row.source) > 0 {
				v.Source = row.source
				sourced = append(sourced, row)
			}
		}
		rows = slices.Concat(again, t.dropUnread(c, unread, out))
	}
	if chk.stored == nil || len(sourced) == 0 {
		return
	}
	for _, row := range sourced {
		row.line = row.judged
	}
	for i, read := range t.readRows(c, sourced, chk.stored, cmp) {
		if v := &out.Rows[sourced[i].at]; read.Line == nil || t.c.source.besideOthers(t.WireColumns, read.Line) {
			failCheck(v, read)
		}
	}
}

// declineOther declines the accepted ones of rows with a cell that the INSERT gets as
// exported, though the client wrote it in another way, if it would store that as another
// type, and with one of a Variant that it gets without a value the member does not store,
// if it would pick another member then. In a JSON type that can depend on the rows beside
// it in the INSERT, for a time where none is declared: ClickHouse stores that as a String
// when one of them has a text there (otherTimes). A CSV or TSV body's types are for
// compareTypes to compare.
func (t *Table) declineOther(c *cursor, cmp *typeComparison, rows []*insertRow, out Batch) {
	src := t.c.source
	given, times := map[string][]givenUp{}, map[string][]givenUp{} // by column
	for _, row := range rows {
		if len(row.other)+len(row.whole) == 0 || out.Rows[row.at].Line == nil {
			continue
		}
		cells := t.cells(row.judged)
		for i, name := range t.WireColumns {
			own := row.own[name]
			if row.other[name] && src.jsons[name] {
				times[name] = append(times[name], givenUp{row, own.text, cells[i]})
			}
			switch {
			case row.whole[name] != nil && c.format == FormatJSONEachRow:
				cell, own := out.Rows[row.at].Source[name]
				if !own {
					cell = cells[i]
				}
				given[name] = append(given[name], givenUp{row, row.whole[name], cell})
			case !row.other[name]:
			case own.text != nil && (c.format == FormatJSONEachRow || !src.typed[name] && (own.json || src.jsons[name])):
				given[name] = append(given[name], givenUp{row, own.text, cells[i]})
			}
		}
	}
	others := cmp.otherTimes(times)
	for _, name := range t.WireColumns {
		t.declineStored(c, name, given[name], out)
		for _, g := range others[name] {
			out.Rows[g.row.at] = otherType(t.columnName(name))
		}
	}
}

// judgeAlone judges again, each as if it were a body of its own, the records of out
// that hold a value whose type can depend on the ones before it (onOthers), and
// returns which they are. The setting that keeps the records of a window apart
// (withInference) also keeps the elements of an array apart, which an INSERT of the
// record does not. own is the client's text of each record, and res its answer to the
// bytes win. cmp keeps what their values are read as.
func (t *Table) judgeAlone(c *cursor, win []byte, res chtypes.BatchResult, own []map[string]clientText, cmp *typeComparison, chk *checkState, out Batch) map[int]bool {
	var some []int
	alone, mixed := map[int]bool{}, t.mixedRecords(own, out)
	for i, v := range out.Rows {
		if len(own) > 0 && v.Accepted && (mixed[i] || t.typedByOthers(c.format, own[i]) || t.onOthers(own[i], v.Line)) {
			some, alone[i] = append(some, i), true
		}
	}
	unread := "the record could not be read as it would be stored"
	if c.header != nil && c.header.again == nil {
		unread = padded
	}
	judge := func(some []int) bool { return t.judgeApart(c, win, res, some, cmp, chk, out) }
	for part := range parts(some, func(i int) int { return len(inputOf(win, res.Rows[i])) }) {
		if len(part) > 1 && judge(part) {
			continue
		}
		for few := range slices.Chunk(part, fewApart) {
			if len(few) > 1 && len(few) < len(part) && judge(few) {
				continue
			}
			for i := range few {
				if !judge(few[i : i+1]) {
					out.Rows[few[i]] = RowVerdict{Declined: true, Message: unread}
				}
			}
		}
	}
	return alone
}

// mixedRecords returns the records of out with a value at one of mixable's paths, or in
// it, where another record has one that ClickHouse can read as another type: there
// nothing keeps a record apart from the ones before it. own is the client's text of them.
func (t *Table) mixedRecords(own []map[string]clientText, out Batch) map[int]bool {
	mixed := map[int]bool{}
	if len(own) == 0 {
		return mixed
	}
	for n, name := range t.WireColumns {
		paths := t.c.source.mixable[name]
		if paths == nil {
			continue
		}
		texts := make([][]byte, len(own))
		for i := range own {
			if texts[i] = own[i][name].text; texts[i] == nil {
				if cells := t.cells(out.Rows[i].Line); cells != nil {
					texts[i] = cells[n]
				}
			}
		}
		forms, several := map[uint64]string{}, map[uint64]bool{} // by the shape of a path
		told := true
		for i, text := range texts {
			told = told && own[i] != nil && formsAt(text, paths, func(at uint64, form string) {
				was, seen := forms[at]
				several[at] = several[at] || form == pastInt64 || seen && was != form
				forms[at] = form
			})
		}
		if told && !slices.Contains(slices.Collect(maps.Values(several)), true) {
			continue
		}
		for i, text := range texts {
			mixed[i] = mixed[i] || !told
			formsAt(text, paths, func(at uint64, _ string) { mixed[i] = mixed[i] || several[at] })
		}
	}
	return mixed
}

// formsAt calls form for each value of text, a JSON column's, at one of paths or in it,
// with how it is written if that decides its type. It is false for a text whose values
// it cannot tell apart, and none is empty.
func formsAt(text []byte, paths []uint64, form func(at uint64, form string)) bool {
	if len(text) == 0 {
		return true
	}
	leaves, ok := readLeaves(text, true)
	if !ok {
		return false
	}
	in := map[uint64]bool{} // the arrays and objects below one
	for _, leaf := range leaves {
		if !in[leaf.in] && !slices.Contains(paths, leaf.path) {
			continue
		}
		if leaf.kind == '[' || leaf.kind == '{' {
			in[leaf.path] = true
		}
		if leaf.kind == 'n' && !leaf.element {
			continue // of no type
		}
		leaf.element = true // an integer is no float
		how := formOf(leaf, text[leaf.start:leaf.end])
		if how != pastInt64 {
			how = string(leaf.kind) + how
		}
		form(cmp.Or(leaf.shape, leaf.path), how)
	}
	return true
}

// maxApart and maxApartBytes bound a call that reads each of its records as a body of
// its own: a tenth of a second or so, and no more than that to do again where one is
// not accepted, which takes calls of fewApart first, and then one for each record.
const (
	maxApart      = 512
	maxApartBytes = 4 << 20
	fewApart      = 32
)

// parts cuts some into calls of at most maxApart records and maxApartBytes, the size
// of each given by size. A larger record is a call of its own.
func parts[T any](some []T, size func(T) int) iter.Seq[[]T] {
	return func(yield func([]T) bool) {
		from, bytes := 0, 0
		for n, i := range some {
			if bytes += size(i); n > from && (n-from == maxApart || bytes > maxApartBytes) {
				if !yield(some[from:n]) {
					return
				}
				from, bytes = n, size(i)
			}
		}
		if from < len(some) {
			yield(some[from:])
		}
	}
}

// judgeApart is judgeAlone for the records some names, in one call. Where it is false,
// one of them was not accepted there, and out is as it was.
func (t *Table) judgeApart(c *cursor, win []byte, res chtypes.BatchResult, some []int, cmp *typeComparison, chk *checkState, out Batch) bool {
	var body []byte
	base := c.settings()
	if c.header != nil {
		if body = slices.Clone(c.header.again); body == nil {
			return false
		}
	}
	starts := make([]int, len(some))
	for n, i := range some {
		body, starts[n] = appendRecord(c.format, body, inputOf(win, res.Rows[i]))
	}
	if c.header == nil {
		base = c.later // which takes no record for a header
		if c.format == FormatTSV {
			body, base = t.underHeader(body, t.listedColumns(c.format), base, starts)
		}
	}
	settings := t.apart(base, len(some))
	read, hashes := cmp.withHashes(c.format, body, settings, t.parseOptions(c), chk.filter)
	if hashes == nil || len(read.Rows) != len(some) {
		var err error
		if read, err = t.parse(c, body, settings, chk); err != nil || !exportedAll(read, len(some)) || !slices.Equal(read.ExportColumns, t.WireColumns) {
			return false
		}
		hashes = nil
	}
	if c.format != FormatJSONEachRow && misplaced(read, starts...) {
		return false
	}
	for n, row := range hashes {
		cmp.judged[some[n]] = row
	}
	// A record that failed its check beside the others was not asked for its id then.
	ask := Batch{Rows: make([]RowVerdict, len(some)), Columns: out.Columns}
	for n, i := range some {
		was := out.Rows[i]
		out.Rows[i] = t.verdict(c, body, read, n, chk)
		out.Rows[i].Unsent = was.Unsent
		if was.Line == nil {
			ask.Rows[n] = out.Rows[i]
		}
	}
	err := t.markUnsent(c, body, read, settings, ask)
	for n, i := range some {
		switch {
		case ask.Rows[n].Line == nil:
		case err != nil:
			out.Rows[i] = RowVerdict{Declined: true, Message: c.unsentCause(err)}
		default:
			out.Rows[i].Unsent = ask.Rows[n].Unsent
		}
	}
	return true
}

// typedByOthers reports whether a CSV or TSV record, own the client's text of its fields,
// is judged by itself, so that its answer does not depend on the records before it: one
// with a value of a Dynamic column, or of a Dynamic in one, that is not written plainly.
func (t *Table) typedByOthers(format Format, own map[string]clientText) bool {
	if format == FormatJSONEachRow || own == nil {
		return false
	}
	_, one := own[""]
	for name, inText := range t.c.source.fielded {
		sent, some := own[name]
		spread := t.c.source.fields[name] != nil && separated(format) == FormatCSV
		switch {
		case spread:
			if one || inText {
				return true
			}
		case inText && some && !writtenValues.Match(bytes.TrimSpace(sent.text)), !plain(sent.text):
			return true
		}
	}
	return false
}

// plain reports whether text, of a CSV or TSV field, is one value that is not NULL, or an
// array, a tuple or a Map that writtenValues matches.
func plain(text []byte) bool {
	text = bytes.TrimSpace(text)
	if len(text) > 0 && strings.IndexByte("[({", text[0]) >= 0 {
		return writtenValues.Match(text)
	}
	return !bytes.EqualFold(text, []byte("null"))
}

// writtenValues matches a number, a bool or a quoted string, and an array, a tuple or a
// Map that holds only values, and keys, of one of these kinds.
var writtenValues = func() *regexp.Regexp {
	const text = `'(?:[^'\\]|\\.)*'`
	const number = `-?\d{1,18}(?:\.\d+)?`
	list := func(of string) string { return `\s*` + of + `(?:\s*,\s*` + of + `)*\s*` }
	var forms []string
	for _, kind := range []string{number, `(?:true|false)`, text} {
		forms = append(forms, kind, `\[`+list(kind)+`\]`, `\(`+list(kind)+`\)`)
		for _, key := range []string{number, text} {
			forms = append(forms, `\{`+list(key+`\s*:\s*`+kind)+`\}`)
		}
	}
	return regexp.MustCompile(`^(?:` + strings.Join(forms, `|`) + `)$`)
}()

// onOthers reports whether the type ClickHouse gives a value of the row can depend
// on the values it read before: one in an array of a JSON column (elementsDiffer), one
// of a type that readBeside matches (but see mixedRecords) or, on 26.3, an integer past 64 bits in a Dynamic
// column. The value is the client's text where own has it, else that in line, the
// exported row.
func (t *Table) onOthers(own map[string]clientText, line []byte) bool {
	src := t.c.source
	if !src.docs && len(src.dynamics) == 0 {
		return false
	}
	var cells []json.RawMessage
	for i, name := range t.WireColumns {
		if !src.jsons[name] && !src.dynamics[name] {
			continue
		}
		if src.beside[name] && src.mixable[name] == nil {
			return true
		}
		text := own[name].text
		if text == nil {
			if cells == nil {
				if cells = t.cells(line); cells == nil {
					return false // a row with none has failed its check
				}
			}
			text = cells[i]
		}
		if src.jsons[name] && elementsDiffer(text) || src.dynamics[name] && longInteger.Match(text) {
			return true
		}
	}
	return false
}

// inputOf is the bytes of win that row's record was read from.
func inputOf(win []byte, row chtypes.RowResult) []byte {
	s := row.InputSpan
	if s == nil || offset(s.Off)+offset(s.Len) > len(win) {
		return nil
	}
	return win[s.Off : s.Off+s.Len]
}

// appendRecord appends record to body and returns where it starts. What is before it gets
// the line end that it can lack, and record none: ClickHouse keeps the blanks after a CSV
// field that the body ends with. In CSV a carriage return after the line feed is a part of
// the line end, so a blank record is appended without the one before it, and the line before
// a record that starts with one is given an end that takes no more.
func appendRecord(format Format, body, record []byte) (joined []byte, start int) {
	if len(body) > 0 && !bytes.HasSuffix(body, []byte("\n")) && !bytes.HasSuffix(body, []byte("\n\r")) {
		body = append(body, '\n')
	}
	if separated(format) == FormatCSV {
		leads := bytes.HasPrefix(record, []byte("\r"))
		switch {
		case string(record) == "\r\n":
			record = record[1:]
		case leads && bytes.HasSuffix(body, []byte("\r\n")) && !bytes.HasSuffix(body, []byte("\r\r\n")):
			body = append(body[:len(body)-2], '\n', '\r')
		case leads && bytes.HasSuffix(body, []byte("\n")):
			body = append(body, '\r')
		}
	}
	return append(body, record...), len(body)
}

// failCheck refuses v's row for what became of the check when it was read.
func failCheck(v *RowVerdict, read readBack) {
	*v = RowVerdict{Accepted: true, Unsent: v.Unsent, CheckReason: read.CheckReason, Message: read.Message}
	if v.CheckReason == "" {
		v.CheckReason, v.Message = ReasonDecline, "the row as it would be stored cannot be checked"
	}
}

// reform puts row, which ClickHouse reads as read (nil when it cannot), in the next
// form to try. Without one, the row is accepted as judged, or declined says why not.
func (t *Table) reform(c *cursor, row *insertRow, read []byte) (again bool, declined string) {
	judged, cells := t.cells(row.judged), t.cells(read)
	switch {
	case judged == nil:
		return false, "the row is not one JSON array of its columns"
	case cells == nil:
		return false, t.unreadColumn(c, judged) + notReadBack
	}
	kept, changed, moved := map[string]json.RawMessage{}, false, false
	maps.Copy(kept, row.source)
	for i, name := range t.WireColumns {
		if bytes.Equal(cells[i], judged[i]) {
			continue
		}
		same, moves := t.c.source.sameValue(name, judged[i], cells[i])
		switch _, own := row.source[name]; {
		case own && (!moves || row.moved):
			delete(kept, name)
			row.other[name], changed = true, true
		case !own && t.sendOwn(c, row, kept, name, judged[i]):
			changed = true
		case !same || moves && row.moved:
			return false, t.columnName(name) + " holds a value that would be stored as another one"
		case moves:
			judged[i], moved = cells[i], true
			delete(kept, name)
			t.sendOwn(c, row, kept, name, cells[i])
		}
	}
	if !moved && !changed {
		return false, ""
	}
	if moved {
		row.moved = true
		if line, err := EncodeCells(judged); err == nil {
			row.judged = line
		}
	}
	t.setSource(row, judged, kept)
	return true, ""
}

const notReadBack = " holds a value whose text ClickHouse did not read back, so the record is not accepted"

// dropUnread takes the client's texts that ClickHouse refuses out of rows, none of which
// it reads with them, and returns the rows to read again. It declines a row in which no
// text is refused by itself, and one whose exported cell could be stored as another type
// with nothing to tell: compareTypes compares a typed column's, of a CSV or TSV body.
func (t *Table) dropUnread(c *cursor, rows []*insertRow, out Batch) (again []*insertRow) {
	if len(rows) == 0 {
		return nil
	}
	src := t.c.source
	dropped := map[*insertRow]bool{}
	for _, name := range t.WireColumns {
		var with []*insertRow
		var texts []json.RawMessage
		for _, row := range rows {
			if text, own := row.source[name]; own {
				with, texts = append(with, row), append(texts, text)
			}
		}
		compared := src.typed[name] && c.format != FormatJSONEachRow
		for _, i := range t.refusedTexts(c, name, texts) {
			dropped[with[i]] = true
			delete(with[i].source, name)
			with[i].own[name], with[i].other[name] = clientText{}, true
			if !compared && (src.typed[name] || src.jsons[name]) {
				out.Rows[with[i].at] = otherType(t.columnName(name))
			}
		}
	}
	for _, row := range rows {
		switch cells := t.cells(row.judged); {
		case out.Rows[row.at].Declined:
		case !dropped[row]:
			out.Rows[row.at] = RowVerdict{Declined: true, Message: t.unreadColumn(c, cells) + notReadBack}
		default:
			t.setSource(row, cells, row.source)
			again = append(again, row)
		}
	}
	return again
}

// refusedTexts returns which of texts, cells of column, ClickHouse does not read.
func (t *Table) refusedTexts(c *cursor, column string, texts []json.RawMessage) []int {
	if len(texts) == 0 {
		return nil
	}
	schema := t.c.alone.schema("")
	if schema == nil {
		return nil
	}
	lines := make([][]byte, len(texts))
	for i, text := range texts {
		lines[i] = encodeRows([][]json.RawMessage{{text}})
	}
	settings, only := t.withInference(c.later, false), []chtypes.RowsOption{chtypes.WithColumns([]string{column})}
	return readLines(lines, func(body []byte) (chtypes.BatchResult, error) {
		return exportFrom(schema, chtypes.JSONCompactEachRow, body, settings, only, nil)
	}, nil)
}

// readLines reads lines, a row each, and returns the ones that ClickHouse refuses, each
// in a call for it alone. took is called for the rows of every call that it takes: row n
// of res is line i. Every call reads as the INSERT does, which skips no row it cannot
// read. After a refused call the next one has half the lines, and twice as many after one
// that is taken.
func readLines(lines [][]byte, read func(body []byte) (chtypes.BatchResult, error), took func(i int, res chtypes.BatchResult, n int)) (refused []int) {
	var body []byte
	starts := make([]int, 0, len(lines)+1)
	for _, line := range lines {
		starts = append(starts, len(body))
		body = append(append(body, bytes.TrimSuffix(line, []byte("\n"))...), '\n')
	}
	starts = append(starts, len(body))
	for from, size := 0, len(lines); from < len(lines); {
		size = min(size, len(lines)-from)
		res, err := read(body[starts[from]:starts[from+size]])
		switch {
		case err != nil:
			return refused
		case res.Outcome != chtypes.Accepted && size > 1:
			size /= 2
			continue
		case res.Outcome == chtypes.Rejected:
			refused = append(refused, from)
		case res.Outcome == chtypes.Accepted && took != nil:
			for n, r := range res.Rows {
				if r.InputSpan == nil {
					continue
				}
				if i, ok := slices.BinarySearch(starts, starts[from]+offset(r.InputSpan.Off)); ok {
					took(i, res, n)
				}
			}
		}
		from += size
		if res.Outcome == chtypes.Accepted {
			size *= 2
		}
	}
	return refused
}

// cells is line, a row, as its columns' cells, nil when it is not that.
func (t *Table) cells(line []byte) []json.RawMessage {
	var cells []json.RawMessage
	if json.Unmarshal(line, &cells) != nil || len(cells) != len(t.WireColumns) {
		return nil
	}
	return cells
}

// maxNaming bounds the parses of one body that only name a column in a message.
const maxNaming = 256

// unreadColumn names the column whose cell ClickHouse cannot read.
func (t *Table) unreadColumn(c *cursor, cells []json.RawMessage) string {
	for i, name := range t.WireColumns {
		if !t.c.source.texts[name] {
			continue
		}
		if c.naming == maxNaming {
			break
		}
		c.naming++
		only := []chtypes.RowsOption{chtypes.WithColumns([]string{name})}
		res, err := exportFrom(t.c.schema, chtypes.JSONCompactEachRow, slices.Concat([]byte("["), cells[i], []byte("]")), t.withInference(c.later, true), only, nil)
		if err == nil && res.Outcome == chtypes.Rejected {
			return t.columnName(name)
		}
	}
	return "the row"
}

// readBack is what ClickHouse's reader makes of a row's text: the row it reads
// (Line), a failed check, or refused when it does not take the row. None of them
// is no answer.
type readBack struct {
	RowVerdict
	refused bool
}

// maxRereads bounds the parses of a window that only look for the cells whose exported
// text would be stored as another type. It is enough for 64 of 4,096 rows, in about a
// second.
const maxRereads = 1024

// readRows reads the lines of rows as the INSERT will. cmp, if any, keeps what the values of
// the ones judged alone are read as.
func (t *Table) readRows(c *cursor, rows []*insertRow, filter *chtypes.Filter, cmp *typeComparison) []readBack {
	out := make([]readBack, len(rows))
	var alone, others []int
	for i, row := range rows {
		if row.alone {
			alone = append(alone, i)
		} else {
			others = append(others, i)
		}
	}
	t.readBlock(rows, others, t.withInference(c.later, false), filter, nil, out)
	for part := range parts(alone, func(i int) int { return len(rows[i].line) }) {
		t.readBlock(rows, part, t.apart(c.later, len(part)), filter, cmp, out)
	}
	return out
}

// readBlock reads the lines of the rows that some names, into out.
func (t *Table) readBlock(rows []*insertRow, some []int, settings map[string]string, filter *chtypes.Filter, cmp *typeComparison, out []readBack) {
	lines := make([][]byte, len(some))
	for n, i := range some {
		if lines[n] = rows[i].line; cmp != nil {
			delete(cmp.stores, rows[i].at)
		}
	}
	var hashes []hashedRow // of the call before
	refused := readLines(lines, func(body []byte) (res chtypes.BatchResult, err error) {
		if res, hashes = cmp.withHashes(chtypes.JSONCompactEachRow, body, settings, nil, filter); hashes != nil {
			return res, nil
		}
		cmp = nil // the next call is not tried twice either
		// No column list: it is the wire columns, and naming them costs more than the parse.
		return exportFrom(t.c.schema, chtypes.JSONCompactEachRow, body, settings, nil, filter)
	}, func(i int, res chtypes.BatchResult, n int) {
		if hashes != nil {
			cmp.stores[rows[some[i]].at] = hashes[n]
		}
		out[some[i]] = readBack{RowVerdict: rowVerdict(res.Rows[n], span(res, n), filter != nil)}
	})
	for _, i := range refused {
		out[some[i]].refused = true
	}
}

// ownText is the client's text of the cells of the first keep records of res, which
// read win: a JSON record's values, or the fields of a CSV or TSV line. It has none for a
// field that was left empty or sent as null, for which ClickHouse stores the column's
// DEFAULT if it does not store a NULL, and one for "" when an element of a Tuple is not
// plain. It is nil for a table that needs none.
func (t *Table) ownText(c *cursor, win []byte, res chtypes.BatchResult, keep int) []map[string]clientText {
	if len(t.c.source.texts) == 0 || keep == 0 {
		return nil
	}
	own := make([]map[string]clientText, keep)
	if c.format == FormatJSONEachRow {
		names := t.names(c.format)
		for i := range own {
			own[i] = recordFields(inputOf(win, res.Rows[i]), names, t.c.source.texts)
		}
		return own
	}
	format, names := separated(c.format), t.fieldNames(c)
	for i := range own {
		record := inputOf(win, res.Rows[i])
		lines := fieldRows(format, record)
		if len(names) == 1 && len(lines) == 0 && record != nil {
			lines = [][]textField{{{}}}
		}
		if len(lines) != 1 {
			continue
		}
		columns := t.c.source.columnsOf(format, names, lines[0])
		if columns == nil {
			continue
		}
		own[i] = map[string]clientText{}
		for n, name := range columns {
			field := lines[0][n].text
			element := format == FormatCSV && t.c.source.fields[name] != nil
			if element && !plain([]byte(field)) {
				own[i][""] = clientText{}
			}
			if !t.c.source.texts[name] || field == "" || field == `\N` || format == FormatTSV && field == "N" { // \N unescaped
				continue
			}
			if element {
				if t.c.source.jsons[name] {
					own[i][name] = clientText{}
				}
				continue
			}
			if t.c.source.arrays[name] && !strings.HasPrefix(strings.TrimSpace(field), "[") {
				field = "[" + field + "]" // which a field may leave out
			}
			text, left := json.RawMessage(field), ""
			strict := json.Valid(text)
			if strict {
				text, left = literalKeys(text, 0, nil, nil)
			}
			null := string(text) == "null" // which ClickHouse reads as one, or as a text
			if _, dynamic := t.c.source.fielded[name]; !null || dynamic {
				own[i][name] = clientText{text: text, json: strict && left == "" && !null}
			}
		}
	}
	return own
}

// columnsOf is the column that each field of a CSV or TSV record is for, the same one for
// all those of a Tuple in CSV, and nil when the record has more fields than names, the columns it
// holds, take, or fewer. A CSV line may end in one more comma, whose field is for none.
func (m *sourceColumns) columnsOf(format Format, names []string, record []textField) []string {
	columns := make([]string, 0, len(record))
	for _, name := range names {
		if tuple := m.fields[name]; tuple != nil && format == FormatCSV {
			columns = append(columns, slices.Repeat([]string{name}, tuple.width(record, len(columns), false))...)
		} else {
			columns = append(columns, name)
		}
	}
	extra := format == FormatCSV && len(record) == len(columns)+1 && record[len(columns)] == textField{}
	if len(columns) != len(record) && !extra {
		return nil
	}
	return columns
}

// fieldNames is the columns that the fields of a CSV or TSV record are for, as the body's
// header names them or else in the table's order.
func (t *Table) fieldNames(c *cursor) []string {
	if c.header != nil {
		return c.header.columns
	}
	return t.listedColumns(c.format)
}

// takeOwn puts own, the client's text of the row's cells, in place of each
// exported one that differs. A column the role's check fills keeps the exported
// cell, and so does one whose times withTimes cannot place. A row that would be too
// large with that text goes as exported, or is declined, with the reason, when the
// INSERT would store that as something else.
func (t *Table) takeOwn(c *cursor, cmp *typeComparison, row *insertRow, own map[string]clientText) (declined string) {
	cells := t.cells(row.judged)
	if cells == nil {
		return ""
	}
	if own == nil {
		return "the record's fields cannot be told apart, so how it would be stored cannot be checked"
	}
	src := t.c.source
	size := len(row.judged) + src.names
	var columns []string
	var texts, exported []json.RawMessage
	row.own, row.other, row.whole = map[string]clientText{}, map[string]bool{}, map[string]json.RawMessage{}
	kept := map[string]bool{} // whose cell has a value that withoutDropped left out
	for i, name := range t.WireColumns {
		sent, ok := own[name]
		if !ok || !src.texts[name] || t.role.fills(name) {
			continue
		}
		row.own[name] = sent
		switch text := sent.text; {
		case !sent.json:
			row.other[name] = true
		case !bytes.Equal(text, cells[i]):
			if names := src.drops[name]; names != nil {
				text, kept[name] = withoutDropped(cells[i], text, names, src.tuples[name])
				row.own[name] = clientText{text: text, json: true}
				if src.variants[name] && len(text) < len(sent.text) {
					row.whole[name] = sent.text
				}
			}
			columns, texts, exported = append(columns, name), append(texts, text), append(exported, cells[i])
			size += max(0, len(text)-len(cells[i]))
		}
	}
	if size > maxSourced {
		times := map[string][]givenUp{}
		for n, name := range columns {
			if src.jsons[name] && !src.sameText(name, exported[n], texts[n]) {
				times[name] = []givenUp{{row, texts[n], exported[n]}}
			}
		}
		other := len(slices.Concat(slices.Collect(maps.Values(cmp.otherTimes(times)))...)) > 0
		maps.DeleteFunc(row.own, func(name string, _ clientText) bool { return !row.other[name] })
		if other || len(columns) > 0 && !t.alike(c, columns...).same([]typedRow{textRow(0, texts, exported)}) {
			return fmt.Sprintf("the record is too large to be stored as sent: %d bytes, of at most %d", size, maxSourced)
		}
		return ""
	}
	source := map[string]json.RawMessage{}
	for n, name := range columns {
		if kept[name] || !src.sameText(name, exported[n], texts[n]) {
			t.sendOwn(c, row, source, name, exported[n])
		}
	}
	t.setSource(row, cells, source)
	return ""
}

// withoutDropped is own, the client's text of cell, without what the column's type drops,
// such as a value at a path that a JSON skips or at a key that a Tuple does not have:
// what ClickHouse does not store is not kept in the queue or in the history either.
// declares has the names in the type, and tuples the Tuples. A text that cannot be taken
// apart is cell's. kept is whether cell has a value at the place of one that a Tuple does
// not take, so that only reading the text can tell what is stored.
func withoutDropped(cell, own []byte, declares map[string]bool, tuples *elements) (text []byte, kept bool) {
	ours, ok := readLeaves(cell, true)
	if !ok {
		return cell, false
	}
	leaves, ok := readLeaves(own, true)
	if !ok {
		return cell, false
	}
	read, not := pairLeaves(cell, own, ours, leaves), tuples.notTaken(own, leaves)
	var out []byte
	done, open := 0, []int{} // the arrays and objects that are stored as such, one in the other
	for i, leaf := range leaves {
		if leaf.start < done {
			continue // in one that is gone
		}
		for len(open) > 0 && leaf.start >= leaves[open[len(open)-1]].end {
			open = open[:len(open)-1]
		}
		if i > 0 && (len(open) == 0 || leaf.in != leaves[open[len(open)-1]].path) {
			continue // in one that is stored as a text
		}
		at := read[i].leaf
		switch {
		case at == nil || not[i] || read[i].renamed && declares[keyOf(cell, *at)]: // a path that the column fills in, no Map's key
			kept = kept || not[i] && at != nil && !read[i].renamed
			out = append(out, own[done:leaf.key]...)
			if done = leaf.end + spaces(own[leaf.end:]); own[done] == ',' {
				done++
			} else {
				out = bytes.TrimSuffix(bytes.TrimRight(out, " \t\r\n"), []byte(","))
			}
		case (leaf.kind == '[' || leaf.kind == '{') && (at.kind == '[' || at.kind == '{'):
			open = append(open, i)
		}
	}
	return append(out, own[done:]...), kept
}

func spaces(text []byte) int { return len(text) - len(bytes.TrimLeft(text, " \t\r\n")) }

// sendOwn puts the client's text of cell, row's exported one of column, in source, with
// the times that withTimes places, and reports whether it did: not without such a text or
// with the same bytes, nor once the column is one of row.other.
func (t *Table) sendOwn(c *cursor, row *insertRow, source map[string]json.RawMessage, column string, cell []byte) bool {
	own := row.own[column]
	if !own.json || row.other[column] {
		return false
	}
	placed, ok := t.c.source.withTimes(c.format, column, cell, own.text)
	switch {
	case !ok:
		row.other[column] = true
	case !bytes.Equal(placed, cell):
		source[column] = placed
		return true
	}
	return false
}

// setSource puts row in the form with source in place of cells, its exported ones.
func (t *Table) setSource(row *insertRow, cells []json.RawMessage, source map[string]json.RawMessage) {
	row.line, row.source = row.judged, nil
	if len(source) == 0 {
		return
	}
	line := slices.Clone(cells)
	for i, name := range t.WireColumns {
		if cell, ok := source[name]; ok {
			line[i] = cell
		}
	}
	if joined, err := EncodeCells(line); err == nil {
		row.line, row.source = joined, source
	}
}

// sameText reports whether cell, an exported one of column, has the client's own
// text for every value that own does, so that the INSERT reads both as the same
// whatever the rows beside it. In a Variant the bytes have to be the same, since
// a member is picked by them, and in a JSON column with many paths the order too.
func (m *sourceColumns) sameText(column string, cell, own []byte) bool {
	if bytes.Equal(cell, own) {
		return true
	}
	ours, ok := jsonLeaves(cell)
	if !ok {
		return false
	}
	leaves, ok := jsonLeaves(own)
	if !ok {
		return false
	}
	exported := make(map[uint64]jsonLeaf, len(ours))
	for _, leaf := range ours {
		if _, taken := exported[leaf.path]; !taken || leaf.kind != '{' {
			exported[leaf.path] = leaf
		}
	}
	last, sorted := 0, true
	for _, leaf := range leaves {
		at, found := exported[leaf.path]
		if !found {
			if !m.variants[column] && (leaf.kind == 'n' || leaf.kind == '{') {
				continue // a JSON column stores neither
			}
			return false
		}
		if leaf.kind != '{' {
			last, sorted = at.start, sorted && at.start >= last
		}
		text, wrote := own[leaf.start:leaf.end], cell[at.start:at.end]
		switch {
		case m.variants[column] && !bytes.Equal(bytes.TrimRight(own[leaf.key:leaf.start], " \t\r\n:"), bytes.TrimRight(cell[at.key:at.start], " \t\r\n:")):
			return false // the key of a Map, which picks a member too
		case at.kind != leaf.kind, leaf.kind == '[' && at.size != leaf.size:
			return false
		case leaf.kind == '[' || leaf.kind == '{' || bytes.Equal(text, wrote):
		case leaf.kind != 's' || m.variants[column]:
			return false
		default:
			var a, b string
			if json.Unmarshal(text, &a) != nil || json.Unmarshal(wrote, &b) != nil || a != b {
				return false
			}
		}
	}
	return sorted || !m.capped[column] && (!m.jsons[column] || len(leaves) <= manyPaths)
}

// manyPaths is up to how many paths the order of a JSON's keys is not looked at.
const manyPaths = 250

// cappedAt reports whether cell, one of column, can have more paths than its JSON gives a
// place of their own. The first ones get it, so the order of its keys counts.
func (m *sourceColumns) cappedAt(column string, cell []byte) bool {
	return m.capped[column] || m.jsons[column] && bytes.Count(cell, []byte(`":`)) > manyPaths
}

// declared is where a type declares a time or date type, and where, in a JSON, it
// declares none: for the value itself or for values in it.
type declared struct {
	value  bool                 // the value itself is a time
	below  bool                 // and every value and key in it
	free   bool                 // the value itself and all in it can be of any type, in a JSON
	box    byte                 // what an Array or Map is exported as, '[' or '{'
	keys   bool                 // a Map's keys
	each   *declared            // in each element of an Array or value of a Map
	places []*declared          // in the elements of a Tuple
	paths  map[string]*declared // by key, in a JSON object, whose other paths are free
	typed  bool                 // the path of a JSON has a type of its own
	object bool                 // which takes an object
	either []*declared          // in the types of a Variant, any of which it can be
}

// placesOf is where typ, one in a JSON or not, declares a time type or none, nil for a
// type that does neither.
func placesOf(typ string, inJSON bool) *declared {
	clock := clockType.MatchString(typ)
	if !clock && !strings.Contains(typ, "JSON") && (!inJSON || !strings.Contains(typ, "Dynamic")) {
		return nil
	}
	name, args, _ := strings.Cut(strings.TrimSuffix(typ, ")"), "(")
	of := func(elements []string) (times []*declared) {
		for _, element := range elements {
			_, typ := elementName(element)
			times = append(times, placesOf(typ, inJSON))
		}
		return times
	}
	switch name {
	case "Nullable", "LowCardinality":
		return placesOf(args, inJSON)
	case "Array":
		return &declared{box: '[', each: placesOf(args, inJSON)}
	case "Nested":
		return &declared{box: '[', each: &declared{places: of(typeArgs(args))}}
	case "Tuple":
		return &declared{places: of(typeArgs(args))}
	case "Variant":
		return &declared{either: of(typeArgs(args)), free: enumOfTimes.MatchString(args)}
	case "Map":
		pair := of(typeArgs(args))
		return &declared{box: '{', keys: pair[0] != nil, each: pair[1]}
	case "Dynamic":
		return &declared{free: true}
	case "JSON":
		times := &declared{paths: map[string]*declared{}}
		for _, arg := range typeArgs(args) {
			path, typ := elementName(arg)
			if path == "" || strings.HasPrefix(arg, "SKIP ") {
				continue // max_dynamic_paths=…
			}
			at := times
			for key := range strings.SplitSeq(path, ".") {
				if at.paths[key] == nil {
					at.paths[key] = &declared{paths: map[string]*declared{}}
				}
				at = at.paths[key]
			}
			at.typed, at.object = true, objectType.MatchString(typ)
			at.either = append(at.either, placesOf(typ, true))
		}
		return times
	}
	// A time type, or one that this does not know, of which everything counts as one.
	return &declared{value: clock, below: clock && args != "" && !timeType.MatchString(name), free: !clock}
}

// enumOfTimes matches an Enum with a name that can be a time's text.
var enumOfTimes = regexp.MustCompile(`\bEnum\w*\(.*'(\d{4}-\d\d-\d\d|-?\d+:\d\d:\d\d)`)

// objectType matches the type of a path of a JSON that takes an object sent there.
var objectType = regexp.MustCompile(`^(Nullable\()?(Tuple|Map|JSON)`)

// in appends to all the places that d and its Variant's types declare times at.
func (d *declared) in(all []*declared) []*declared {
	if d == nil {
		return all
	}
	all = append(all, d)
	for _, one := range d.either {
		all = one.in(all)
	}
	return all
}

// path returns what d, an object of a JSON, declares at key, which can be a path.
func (d *declared) path(key string) *declared {
	at := d
	for key := range strings.SplitSeq(key, ".") {
		if at = at.paths[key]; at == nil {
			return &declared{free: !d.object, typed: true}
		}
	}
	return at
}

// mark sets for each of leaves, the values of the exported text cell, whether d
// declares a time type for it and for its key, and whether it can be of any type. In a
// Variant it can be both.
func (d *declared) mark(cell []byte, leaves []jsonLeaf) {
	if d == nil {
		return
	}
	places := make([][]*declared, len(leaves)) // of the arrays and objects
	outer := map[uint64]int{}                  // by its path, the one that is open
	var at []*declared
	for i := range leaves {
		leaf := &leaves[i]
		if at = at[:0]; i == 0 {
			at = d.in(at)
		} else {
			box := outer[leaf.in]
			for _, in := range places[box] {
				switch {
				case in.below:
					at, leaf.timeKey = append(at, in), true
				case in.free:
					at = append(at, in)
				case in.places != nil:
					if leaf.place <= len(in.places) {
						at = in.places[leaf.place-1].in(at)
					}
				case in.paths != nil && leaves[box].kind == '{':
					next := in.path(keyOf(cell, *leaf))
					if leaf.kind == '[' && !next.typed {
						next = &declared{free: true} // where only a part of a path is declared
					}
					at, leaf.untyped = next.in(at), leaf.untyped || !next.typed && leaf.kind != '{'
				case in.box == leaves[box].kind:
					at, leaf.timeKey = in.each.in(at), leaf.timeKey || in.keys
				}
			}
		}
		for _, d := range at {
			leaf.time = leaf.time || d.value
			leaf.untyped = leaf.untyped || d.free
		}
		if leaf.kind == '[' || leaf.kind == '{' {
			outer[leaf.path], places[i] = i, slices.Clone(at)
		}
	}
}

// withTimes is own, the client's text of cell, with every value of a time type that the
// column declares as ClickHouse exported it, the instant it read. The INSERT can read
// another one from the client's text: a day without its year is this year's, whichever
// that is by then, a number is a time under a setting of the INSERT's user, and one
// without its zone is, in a JSON type, in the zone that the server holds the table in.
// Where none is declared ClickHouse reads only a whole date as a time, and beside a text
// it stores that as the client wrote it. An array or object that it read as a text goes
// as that text when there is space in it, which EncodeCells would leave out, or when it
// is in a CSV or TSV field, where the INSERT could read more in it than the field's
// reader did. A time that the client wrote as the exported one, but for its escapes, stays
// as it is, and so does such a key: a Variant takes a text with escapes for its String,
// not for its time. It reports false when it cannot say which of cell's times own's is,
// for a key that is in cell twice, or whether one is of a declared type.
func (m *sourceColumns) withTimes(format Format, column string, cell, own []byte) ([]byte, bool) {
	clocks, texts := m.clocks[column], format != FormatJSONEachRow && !m.jsons[column]
	if !clocks && !bytes.Contains(cell, []byte(`"[`)) && !bytes.Contains(cell, []byte(`"{`)) {
		return own, true
	}
	ours, ok := readLeaves(cell, true)
	leaves, also := readLeaves(own, true)
	if !ok || !also {
		return own, !clocks
	}
	m.places[column].mark(cell, ours)
	if timeAtTwo(cell, ours) {
		return nil, false
	}
	read := pairLeaves(cell, own, ours, leaves)
	var out []byte
	done := 0
	put := func(from, to int, text []byte) {
		out = append(append(out, own[done:from]...), text...)
		done = to
	}
	for i, leaf := range leaves {
		at := read[i].leaf
		if at == nil {
			continue
		}
		if key := cell[at.key:at.start]; at.timeKey && read[i].renamed && timeText.Match(key) && keyOf(cell, *at) != keyOf(own, leaf) {
			put(leaf.key, leaf.start, key)
		}
		text := cell[at.start:at.end]
		clock := at.kind == 's' && at.time && timeText.Match(text) &&
			(leaf.kind == '0' || leaf.kind == 's' && !sameString(text, own[leaf.start:leaf.end]))
		switch {
		case clock && at.untyped:
			return nil, false // of a Variant's JSON or of another of its types
		case clock, at.kind == 's' && (leaf.kind == '[' || leaf.kind == '{') && (texts || spacedText(own[leaf.start:leaf.end], text)):
			put(leaf.start, leaf.end, text)
		}
	}
	return append(out, own[done:]...), true
}

// sameString reports whether the JSON strings a and b differ in nothing but escapes.
func sameString(a, b []byte) bool {
	var x, y string
	return bytes.Equal(a, b) || json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && x == y
}

// timeAtTwo reports whether cell has a declared time at a path that two of leaves, its
// values, have, or below one.
func timeAtTwo(cell []byte, leaves []jsonLeaf) bool {
	type place struct {
		path   uint64
		object bool // which can have a value beside it in a JSON column
	}
	at, in := map[place]int{}, map[uint64]uint64{}
	for _, leaf := range leaves {
		at[place{leaf.path, leaf.kind == '{'}]++
		in[leaf.path] = leaf.in
	}
	if len(at) == len(leaves) {
		return false
	}
	return slices.ContainsFunc(leaves, func(leaf jsonLeaf) bool {
		value := leaf.time && timeText.Match(cell[leaf.start:leaf.end])
		if key := leaf.timeKey && timeText.Match(cell[leaf.key:leaf.start]); !value && !key {
			return false
		}
		twice := at[place{leaf.path, leaf.kind == '{'}] > 1
		for path := leaf.in; path != 0 && !twice; path = in[path] {
			twice = at[place{path, true}] > 1 || at[place{path, false}] > 1
		}
		return twice
	})
}

// spacedText reports whether text, a JSON string, is what own, an array or object with
// space between its values, is as a string.
func spacedText(own, text []byte) bool {
	var read string
	var dense bytes.Buffer
	return json.Unmarshal(text, &read) == nil && read == string(own) && json.Compact(&dense, own) == nil && dense.Len() < len(own)
}

// freeTime reports whether leaf, one of cell, is a time at a path of a JSON that has no
// type.
func freeTime(cell []byte, leaf jsonLeaf) bool {
	return leaf.kind == 's' && leaf.untyped && timeText.Match(cell[leaf.start:leaf.end])
}

// sameTimes reports whether every freeTime of cell, an exported one of column, is at its
// place in read too, the cell as ClickHouse reads it without looking for dates.
func (m *sourceColumns) sameTimes(column string, cell, read []byte) bool {
	ours, ok := readLeaves(cell, true)
	texts, also := readLeaves(read, true)
	if !ok || !also || len(ours) != len(texts) {
		return false
	}
	m.places[column].mark(cell, ours)
	for i, leaf := range ours {
		if text := texts[i]; freeTime(cell, leaf) && (text.path != leaf.path || !bytes.Equal(cell[leaf.start:leaf.end], read[text.start:text.end])) {
			return false
		}
	}
	return true
}

// readLeaf is the exported value that ClickHouse read a client's as, and whether its
// key is written in another way.
type readLeaf struct {
	leaf    *jsonLeaf
	renamed bool
}

// pairLeaves finds for each of leaves, the values of the client's text own, the one of
// ours, those of cell, that ClickHouse read it as, or none for one that it did not
// store: the value at the same key, or in a Map, which keeps its order, the one at the
// same place where the key is written in another way; and in an array the one at the
// same place, as in a Tuple that a JSON column took from an array or, if its elements
// have no names, from an object. Of two at one path it is the last, unless cell has both
// (repeatedKeys).
func pairLeaves(cell, own []byte, ours, leaves []jsonLeaf) []readLeaf {
	type place struct {
		in *jsonLeaf // not its path, which an array and an object can share
		at int
	}
	values, objects, places := map[uint64]*jsonLeaf{}, map[uint64]*jsonLeaf{}, make(map[place]*jsonLeaf, len(ours))
	open := map[uint64]*jsonLeaf{} // by its path, the array or object of cell that is open
	twice := false
	for i := range ours {
		leaf := &ours[i]
		twice = twice || values[leaf.path] != nil || objects[leaf.path] != nil
		switch {
		case leaf.kind != '{':
			values[leaf.path] = leaf
		default:
			objects[leaf.path] = leaf // which can have a value of its own in a JSON column
		}
		places[place{open[leaf.in], leaf.place}] = leaf
		if leaf.kind == '[' || leaf.kind == '{' {
			open[leaf.path] = leaf
		}
	}
	sent := make(map[uint64]bool, len(leaves))
	for _, leaf := range leaves {
		sent[leaf.path] = true
		if bytes.ContainsAny(own[leaf.key:leaf.start], `.\`) { // and the objects its key goes through
			path := leaf.in
			for part := range strings.SplitSeq(keyOf(own, leaf), ".") {
				path = pathBelow(path, part)
				sent[path] = true
			}
		}
	}
	var both *repeatedKeys
	if twice {
		both = repeatedOf(ours, leaves)
	}
	read := make([]readLeaf, len(leaves))
	read[0].leaf = &ours[0]
	outer := map[uint64]int{} // by its path, the array or object of own that is open
	for i, leaf := range leaves {
		if leaf.kind == '[' || leaf.kind == '{' {
			outer[leaf.path] = i
		}
		if i == 0 {
			continue
		}
		in, box := leaves[outer[leaf.in]], read[outer[leaf.in]].leaf
		switch {
		case box == nil || box.kind != '[' && box.kind != '{':
			continue // in one that is not stored, or as the text of a String
		case box.kind == '{' && in.kind == '{':
			path := leaf.path
			if box.path != in.path {
				path = pathBelow(box.path, keyOf(own, leaf))
			}
			at := cmp.Or(values[path], objects[path])
			if leaf.kind == '{' {
				at = cmp.Or(objects[path], values[path])
			}
			if twice {
				at = cmp.Or(both.at(i, box, path), at)
			}
			if at == nil && box.size == in.size {
				at = places[place{box, leaf.place}]
				if at != nil {
					if own := pathBelow(in.path, keyOf(cell, *at)); sent[own] && (!twice || !both.more(i, box, at.path, own)) {
						at = nil // no Map: the one there has its own key in own
					}
				}
				read[i].renamed = at != nil
			}
			read[i].leaf = at
		default: // none for the ones past a Tuple's, which are not stored
			read[i].leaf = places[place{box, leaf.place}]
		}
	}
	return read
}

// repeatedKeys tells apart the values that an object of an exported cell, or of the
// client's text, has at one path. A Map keeps two values of one key, in their order, and
// a JSON column a value beside an object.
type repeatedKeys struct {
	leaves []jsonLeaf  // the client's
	in     []*jsonLeaf // the array or object that each of them is in
	nth    []int       // which it is of the ones at its path there
	stored map[boxPath][]*jsonLeaf
	sent   map[boxPath][]*jsonLeaf
}

// boxPath is a path in an array or object, not told by its own path, which two can have.
type boxPath struct {
	box  *jsonLeaf
	path uint64
}

func repeatedOf(ours, leaves []jsonLeaf) *repeatedKeys {
	k := &repeatedKeys{leaves: leaves}
	_, _, k.stored = byBox(ours)
	k.in, k.nth, k.sent = byBox(leaves)
	return k
}

// byBox returns, for each of leaves, the array or object it is in and how many come
// before it at its path there, and the ones at each path.
func byBox(leaves []jsonLeaf) (in []*jsonLeaf, nth []int, at map[boxPath][]*jsonLeaf) {
	in, nth, at = make([]*jsonLeaf, len(leaves)), make([]int, len(leaves)), make(map[boxPath][]*jsonLeaf, len(leaves))
	open := map[uint64]*jsonLeaf{}
	for i := range leaves {
		leaf := &leaves[i]
		in[i] = open[leaf.in]
		place := boxPath{in[i], leaf.path}
		nth[i], at[place] = len(at[place]), append(at[place], leaf)
		if leaf.kind == '[' || leaf.kind == '{' {
			open[leaf.path] = leaf
		}
	}
	return in, nth, at
}

// more reports whether box, which holds what the client's value i is in, has more values
// at path than the client sent at own, the same key: another spelling of it was sent too.
func (k *repeatedKeys) more(i int, box *jsonLeaf, path, own uint64) bool {
	return len(k.stored[boxPath{box, path}]) > len(k.sent[boxPath{k.in[i], own}])
}

// at is the value at path in box that the client's value i is, nil where it has none.
func (k *repeatedKeys) at(i int, box *jsonLeaf, path uint64) *jsonLeaf {
	values, leaf, n := k.stored[boxPath{box, path}], k.leaves[i], k.nth[i]
	if len(values) == 0 {
		return nil
	}
	if box.size == k.in[i].size {
		if v, ok := slices.BinarySearchFunc(values, leaf.place, func(value *jsonLeaf, place int) int { return cmp.Compare(value.place, place) }); ok {
			n = v
		}
	}
	own := k.sent[boxPath{k.in[i], leaf.path}]
	if len(values) == 2 && len(own) == 2 && (values[0].kind == '{') != (values[1].kind == '{') && (own[0].kind == '{') != (own[1].kind == '{') {
		if n = 0; (values[0].kind == '{') != (leaf.kind == '{') {
			n = 1 // of a JSON column, which has the value first
		}
	}
	return values[min(n, len(values)-1)]
}

// keyOf is the key of leaf, a value in text.
func keyOf(text []byte, leaf jsonLeaf) (key string) {
	_ = json.Unmarshal(bytes.TrimRight(text[leaf.key:leaf.start], " \t\r\n:"), &key)
	return key
}

// elementsDiffer reports whether text, a JSON column's, has an array in which the type
// ClickHouse gives a value can depend on the ones before it. That takes two of three:
// at one path of the array, whichever its elements, values of several JSON kinds; values
// of one kind it can read as several types, such as a word and a date; and elements that
// are arrays or objects. A large text with an array is taken to: judging its record once
// more takes less memory than a list of its values.
func elementsDiffer(text []byte) bool {
	if bytes.IndexByte(text, '[') < 0 {
		return false
	}
	if len(text) > maxSourced {
		return true
	}
	leaves, ok := jsonLeaves(text)
	if !ok {
		return true
	}
	type of struct {
		shape uint64
		kind  byte
	}
	kinds, forms := make(map[uint64]byte, len(leaves)), make(map[of]string, len(leaves))
	var several, spelled, deep bool // of the outermost array the leaf is in
	for _, leaf := range leaves {
		if leaf.shape == 0 {
			several, spelled, deep = false, false, false
			continue
		}
		if leaf.kind == 'n' && !leaf.element {
			continue // a JSON column drops it
		}
		kind, form := leaf.kind, formOf(leaf, text[leaf.start:leaf.end])
		if form == pastInt64 {
			kind = 0
		}
		if was, seen := kinds[leaf.shape]; seen {
			if was == 0 || kind == 0 {
				return true
			}
			several = several || was != kind
		}
		kinds[leaf.shape] = kind
		at := of{leaf.shape, kind}
		if was, seen := forms[at]; seen && was != form {
			spelled = true
		}
		forms[at] = form
		deep = deep || leaf.kind == '{' || leaf.kind == '['
		if several && spelled || deep && (several || spelled) {
			return true
		}
	}
	return false
}

// pastInt64 is the form of a number that ClickHouse reads as another type than an
// Int64 or a Float64: as a UInt64, or as text.
const pastInt64 = "past"

// formOf tells apart the ways to write a value of leaf's kind that ClickHouse can read
// as different types.
func formOf(leaf jsonLeaf, value []byte) string {
	switch leaf.kind {
	case '0':
		return numberForm(string(value), leaf.element)
	case '[':
		if leaf.size == 0 {
			return "empty"
		}
	case 's':
		return timeLayout(value)
	}
	return ""
}

// numberForm is formOf a number. An array of floats is not one of integers; at a path
// of objects, a float makes an integer one, which matters where that loses digits.
func numberForm(number string, element bool) string {
	if strings.ContainsAny(number, ".eE") {
		if _, err := strconv.ParseFloat(number, 64); err != nil {
			return pastInt64
		}
		if element {
			return "float"
		}
		return ""
	}
	if _, err := strconv.ParseInt(number, 10, 64); err != nil {
		return pastInt64
	}
	if element || exactAsFloat([]byte(number)) {
		return ""
	}
	return "long"
}

// exactAsFloat reports whether number, a JSON number, has at most 15 digits, which
// a Float64 gives back as they are.
func exactAsFloat(number []byte) bool {
	digits := 0
	for _, b := range number {
		if b >= '0' && b <= '9' {
			digits++
		}
	}
	return digits <= 15
}

// timeLayout is how text, a JSON string, is written if ClickHouse can read it as a
// time or a date with its year: 0 for every digit, and "" when it cannot be one.
// Two texts of one layout are read as one type, but for years at which the type
// changes, whose own digits stay.
func timeLayout(text []byte) string {
	digits := 0
	layout := bytes.Clone(text)
	for i, b := range text {
		if b >= '0' && b <= '9' {
			digits++
			layout[i] = '0'
		}
	}
	if digits < 4 || !timeWords(text) {
		return ""
	}
	for _, at := range anyYear.FindAllIndex(text, -1) {
		if year := string(text[at[0]:at[1]]); year < "1971" || year > "2105" {
			copy(layout[at[0]:], year)
		}
	}
	return string(layout)
}

// timeWords reports whether each word of text can be one of a time.
func timeWords(text []byte) bool {
	word := 0
	for i := 0; i <= len(text); i++ {
		if i < len(text) && text[i]|0x20 >= 'a' && text[i]|0x20 <= 'z' {
			word++
			continue
		}
		if word > 0 && !timeWord.Match(text[i-word:i]) {
			return false
		}
		word = 0
	}
	return true
}

var (
	timeWord = regexp.MustCompile(`(?i)^(t|z|am|pm|utc|gmt|msk|msd|u|(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec|mon|tue|wed|thu|fri|sat|sun)[a-z]*|st|nd|rd|th)$`)
	anyYear  = regexp.MustCompile(`\d{4}`)
)

// besideOthers reports whether line has an integer past 64 bits in a Dynamic
// column on 26.3, whose type then depends on the rows beside it in the INSERT.
func (m *sourceColumns) besideOthers(names []string, line []byte) bool {
	if !m.inexact || !longInteger.Match(line) {
		return false
	}
	var cells []json.RawMessage
	if json.Unmarshal(line, &cells) != nil || len(cells) != len(names) {
		return true
	}
	for i, name := range names {
		if m.dynamics[name] && longInteger.Match(cells[i]) {
			return true
		}
	}
	return false
}

// longInteger matches an integer of 19 digits or more, the least past Int64.
var longInteger = regexp.MustCompile(`(^|[\[:, ])-?\d{19,}($|[\], }])`)

// sameValue reports whether two of ClickHouse's own texts of a cell of column hold
// one value, that is the same text at each path, but for a time at an end of its
// range or with zeros after its last digit and, on 26.3, the last digit of a float;
// and whether they differ in such a time, which moves to the one that was read. A
// number that is read as a string is another value, though its digits are the same.
func (m *sourceColumns) sameValue(column string, judged, read []byte) (same, moves bool) {
	ours, ok := jsonLeaves(judged)
	theirs, also := jsonLeaves(read)
	if !ok || !also || len(ours) != len(theirs) {
		return false, false
	}
	nested := func(kind byte) bool { return kind == '[' || kind == '{' }
	for i, a := range ours {
		b := theirs[i]
		x, y := judged[a.start:a.end], read[b.start:b.end]
		switch {
		case a.path != b.path, (nested(a.kind) || nested(b.kind)) && a.kind != b.kind:
			return false, false
		case nested(a.kind), bytes.Equal(x, y), m.sameNumber(column, x, y):
		case timeText.Match(x) && timeText.Match(y) && (atRangeEnd(x) || atRangeEnd(y) || timeZeros.ReplaceAllString(string(x), "$1$2") == timeZeros.ReplaceAllString(string(y), "$1$2")):
			moves = true
		default:
			return false, false
		}
	}
	return true, moves
}

// sameNumber reports whether x and y are one number or, on 26.3, two that differ in
// the last digit of a float of column's type. A number with more digits than a float
// is written with, such as a Decimal's, is no float, and has to be the same.
func (m *sourceColumns) sameNumber(column string, x, y []byte) bool {
	a, err := strconv.ParseFloat(string(x), 64)
	b, also := strconv.ParseFloat(string(y), 64)
	if err != nil || also != nil {
		return false
	}
	if sameDecimal(string(x), string(y)) {
		return true
	}
	if !m.inexact || !sameDecimal(string(x), strconv.FormatFloat(a, 'g', -1, 64)) {
		return false
	}
	apart := 1e-6
	if m.coarse[column] {
		apart = 1e-2
	}
	return math.Abs(a-b) <= apart*math.Abs(a)
}

// sameDecimal reports whether x and y, each a number's text, are one number.
func sameDecimal(x, y string) bool {
	a, ok := new(big.Rat).SetString(x)
	b, also := new(big.Rat).SetString(y)
	return ok && also && a.Cmp(b) == 0
}

// jsonLeaf is a value in a JSON text.
type jsonLeaf struct {
	path       uint64 // see jsonStep
	shape      uint64 // the path below its outermost array, whichever elements it goes through, 0 in none
	element    bool   // an array's own
	kind       byte   // '0' a number, 's' a string, 'b' a bool, 'n' a null, '[' or '{'
	size       int    // how many an array or object has of its own
	in         uint64 // the path of the array or object it is in
	place      int    // which of its values it is, from 1
	start, end int    // its place
	key        int    // the place of its key, start for a value that has none
	time       bool   // of a time type that the column declares (declared.mark)
	timeKey    bool   // its key is
	untyped    bool   // at a path of a JSON that has no type
}

// jsonStep is one key, or one place in an array, below a path. A path is the
// hash of its last step, so that a long one costs no more than a short one.
type jsonStep struct {
	parent uint64
	key    string
	place  int // from 1 in an array, 0 for a key
}

var jsonPaths = maphash.MakeSeed()

// pathBelow is the path of key in the object at path. A key with a dot in it is the
// path of nested keys, which it is to a JSON column.
func pathBelow(path uint64, key string) uint64 {
	for part := range strings.SplitSeq(key, ".") {
		path = maphash.Comparable(jsonPaths, jsonStep{parent: path, key: part})
	}
	return path
}

// jsonLeaves is every value of text, in order, false when text is not one JSON
// value or has two values at one path, of which an object is none: a JSON column
// has room for a value and for the keys below it.
func jsonLeaves(text []byte) ([]jsonLeaf, bool) { return readLeaves(text, false) }

// readLeaves is jsonLeaves, and with twice also of a text with two values at one path.
func readLeaves(text []byte, twice bool) ([]jsonLeaf, bool) {
	type level struct {
		leaf  int // the array's or object's own
		array bool
	}
	var leaves []jsonLeaf
	var open []level
	seen := map[uint64]struct{}{}
	dec := json.NewDecoder(bytes.NewReader(text))
	dec.UseNumber()
	path, shape := uint64(0), uint64(0)
	add := func(leaf jsonLeaf) bool {
		if n := len(open) - 1; n >= 0 {
			in := &leaves[open[n].leaf]
			in.size++
			leaf.in, leaf.place = in.path, in.size
			if leaf.element = open[n].array; leaf.element {
				path = maphash.Comparable(jsonPaths, jsonStep{parent: in.path, place: in.size})
				shape = maphash.Comparable(jsonPaths, jsonStep{parent: cmp.Or(in.shape, in.path), place: 1})
			}
		}
		if leaf.kind != '{' {
			if _, was := seen[path]; was && !twice {
				return false
			}
			seen[path] = struct{}{}
		}
		leaf.path, leaf.shape = path, shape
		leaves = append(leaves, leaf)
		return true
	}
	start := func() int {
		at := int(dec.InputOffset())
		for at < len(text) && strings.IndexByte(" \t\r\n:,", text[at]) >= 0 {
			at++
		}
		return at
	}
	for {
		at := start()
		key := at
		token, err := dec.Token()
		if err != nil {
			return leaves, errors.Is(err, io.EOF) && len(open) == 0 && len(leaves) > 0
		}
		if n := len(open) - 1; n >= 0 && !open[n].array && token != json.Delim('}') {
			name, _ := token.(string)
			path = pathBelow(leaves[open[n].leaf].path, name)
			if shape = leaves[open[n].leaf].shape; shape != 0 {
				shape = pathBelow(shape, name)
			}
			at = start()
			if token, err = dec.Token(); err != nil {
				return nil, false
			}
		}
		leaf := jsonLeaf{kind: 's', start: at, end: int(dec.InputOffset()), key: key}
		switch x := token.(type) {
		case json.Delim:
			if x == ']' || x == '}' {
				leaves[open[len(open)-1].leaf].end = leaf.end
				open = open[:len(open)-1]
				continue
			}
			if leaf.kind = '['; x == '{' {
				leaf.kind = '{'
			}
		case json.Number:
			leaf.kind = '0'
		case bool:
			leaf.kind = 'b'
		case nil:
			leaf.kind = 'n'
		}
		if !add(leaf) {
			return nil, false
		}
		if leaf.kind == '[' || leaf.kind == '{' {
			open = append(open, level{leaf: len(leaves) - 1, array: leaf.kind == '['})
		}
	}
}

// fills reports whether the role's check supplies column's value.
func (v *roleView) fills(column string) bool {
	return v != nil && slices.ContainsFunc(v.defaults, func(d roleDefault) bool { return d.name == column })
}

// recordFields is the ones of a JSON record's fields that columns has and that are not
// null. It cuts them out itself, since ClickHouse's reader takes more than encoding/json
// does. It is nil for a record that is not an object of fields, or that names one of them
// twice: which of the two ClickHouse stores depends on the fields around them.
func recordFields(record []byte, names columnNames, columns map[string]bool) map[string]clientText {
	fields, at := map[string]clientText{}, 0
	next := func() byte {
		for ; at < len(record); at++ {
			if x := record[at]; x != ' ' && x != '\t' && x != '\r' && x != '\n' {
				return x
			}
		}
		return 0
	}
	text := func() []byte {
		from := at
		at = textEnd(record, at)
		return bytes.TrimRight(record[from:at], " \t\r\n")
	}
	if next() != '{' {
		return nil
	}
	for at++; next() != '}'; {
		if next() == ',' {
			at++
			continue
		}
		var name string
		if next() != '"' || json.Unmarshal(escapeControls(text()), &name) != nil || next() != ':' {
			return nil
		}
		at++
		next()
		value := text()
		if name = names.of(name); !columns[name] {
			continue
		}
		if _, twice := fields[name]; twice {
			return nil
		}
		value = bytes.Clone(escapeControls(value)) // not the window it is in
		fields[name] = clientText{text: value, json: json.Valid(value)}
	}
	maps.DeleteFunc(fields, func(_ string, value clientText) bool { return string(value.text) == "null" })
	return fields
}

// textEnd is the end of the JSON value or key that starts at from in text: the first
// byte after it that ends one and is in no string, array or object of its own.
func textEnd(text []byte, from int) int {
	depth, quoted := 0, false
	for at := from; at < len(text); at++ {
		switch x := text[at]; {
		case quoted && x == '\\':
			at++
		case x == '"':
			quoted = !quoted
		case quoted:
		case depth == 0 && (x == ',' || x == ':' || x == '}' || x == ']'):
			return at
		case x == '{' || x == '[':
			depth++
		case x == '}' || x == ']':
			depth--
		}
	}
	return len(text)
}

// escapeControls is text, JSON, with the control characters in its strings escaped:
// ClickHouse reads them as they are, and JSON does not allow that.
func escapeControls(text []byte) []byte {
	var out []byte
	done, quoted := 0, false
	for at := 0; at < len(text); at++ {
		switch x := text[at]; {
		case quoted && x == '\\':
			at++
		case x == '"':
			quoted = !quoted
		case quoted && x < ' ':
			escaped, _ := json.Marshal(string(x))
			out = append(append(out, text[done:at]...), escaped[1:len(escaped)-1]...)
			done = at + 1
		}
	}
	if done == 0 {
		return text
	}
	return append(out, text[done:]...)
}
