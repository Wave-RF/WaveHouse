package discovery

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

var (
	// asked is a closed list of engines. Only a table of one of them is asked for its columns'
	// zone, or named as the table that a materialized view reads from.
	asked    = regexp.MustCompile(`^(\w*MergeTree|(Stripe|Tiny)?Log|Memory|Null)$`)
	engineOf = regexp.MustCompile("\\bENGINE = `?(\\w+)")
)

// innerEngine is the engine of a materialized view's own table, from the view's DDL, and ""
// for a view that writes to another table.
func innerEngine(ddl string) string {
	var b strings.Builder
	from := 0
	for _, text := range chsql.Opaque(ddl) { // a name or a comment can hold anything
		b.WriteString(ddl[from:text.Start])
		if from = text.End; strings.HasSuffix(b.String(), "ENGINE = ") { // `Null`
			b.WriteString(ddl[text.Start:text.End])
		}
	}
	view, _, _ := strings.Cut(b.String()+ddl[from:], " AS ")
	if engine := engineOf.FindStringSubmatch(view); engine != nil {
		return engine[1]
	}
	return ""
}

// attachZones fills each table's ColumnsTimezone. A column whose type names no zone keeps the
// session_timezone of whoever created it until ClickHouse restarts, and nothing but the column
// shows it, so each table with such a column is asked. ZoneCause is set where there is no one
// answer: a guess would compute the table's expressions in another zone than an INSERT does.
func attachZones(ctx context.Context, conn driver.Conn, database, serverTZ string, tables map[string]*TableSchema) error {
	const (
		accessDenied = 497
		wayOut       = "give each time in its columns' types a time zone"
	)
	for name, ts := range tables {
		var times, states []string
		for _, c := range ts.Columns {
			in, inState := zoneless(chsql.QuoteIdent(c.Name), c.Type)
			times = append(times, in...)
			if inState {
				states = append(states, chsql.QuoteIdent(c.Name))
			}
		}
		engine := ts.engine
		if inner := innerEngine(ts.DDL); engine == "MaterializedView" && inner != "" {
			engine = inner
		}
		switch {
		case len(times) == 0 && len(states) == 0:
			continue
		case !asked.MatchString(engine):
			ts.ZoneCause = fmt.Sprintf("a table of the engine %q is not asked for the time zone of its time columns: %s", engine, wayOut)
			continue
		case len(times) == 0:
			ts.ZoneCause = "ClickHouse does not tell the time zone of an AggregateFunction's times (" + strings.Join(states, ", ") + "): " + wayOut
			continue
		}
		var zones []string
		err := conn.QueryRow(ctx, "SELECT [timezoneOf(any("+strings.Join(times, ")), timezoneOf(any(")+"))] FROM "+
			chsql.QuoteIdent(database)+"."+chsql.QuoteIdent(name)+" WHERE 0 SETTINGS empty_result_for_aggregation_by_empty_set = 0").Scan(&zones)
		code, answered := chconn.ExceptionCode(err)
		switch {
		case answered && chconn.ClassOfCode(code) != chconn.Unavailable:
			grant := ""
			if code == accessDenied {
				grant = "grant SELECT on them to this tenant's ClickHouse user, or "
			}
			ts.ZoneCause = fmt.Sprintf("ClickHouse refused to tell the time zone of its time columns (code %d): %s%s", code, grant, wayOut)
		case err != nil:
			return fmt.Errorf("query the time zones of a table's columns: %w", err)
		case slices.ContainsFunc(zones, func(zone string) bool { return zone != zones[0] }):
			for i := range zones {
				zones[i] = times[i] + " " + zones[i]
			}
			ts.ZoneCause = "its time columns are in different time zones (" + strings.Join(zones, ", ") + "): " + wayOut
		case zones[0] != serverTZ:
			ts.ColumnsTimezone = zones[0]
		}
	}
	return nil
}

// zoneless lists an expression for each time in expr, a value of type typ, whose type names
// no zone. inState is true for one in an AggregateFunction, which no expression reads.
func zoneless(expr, typ string) (times []string, inState bool) {
	in := func(expr, typ string) {
		more, state := zoneless(expr, typ)
		times, inState = append(times, more...), inState || state
	}
	name, args, _ := strings.Cut(strings.TrimSuffix(chsql.BaseType(typ), ")"), "(")
	switch name {
	case "DateTime", "DateTime64":
		if !strings.Contains(args, "'") {
			times = []string{expr}
		}
	case "AggregateFunction":
		for _, typ := range TypeArgs(args) {
			in(expr, typ)
		}
		return nil, inState || len(times) > 0
	case "Array":
		in(expr+"[1]", args)
	case "Nested":
		in(expr+"[1]", "Tuple("+args+")")
	case "Map":
		of := TypeArgs(args)
		in("mapKeys("+expr+")[1]", of[0])
		in("mapValues("+expr+")[1]", of[len(of)-1])
	case "Tuple":
		for i, element := range TypeArgs(args) {
			_, typ := ElementName(element)
			in(fmt.Sprintf("tupleElement(%s, %d)", expr, i+1), typ)
		}
	case "Variant":
		for _, typ := range TypeArgs(args) {
			in(subcolumn(expr, typ), typ)
		}
	case "JSON":
		for _, arg := range TypeArgs(args) {
			if path, typ := ElementName(arg); path != "" && path != "SKIP" {
				in(subcolumn(expr, path), typ)
			}
		}
	}
	return times, inState
}

func subcolumn(expr, name string) string {
	return "getSubcolumn(" + expr + ", '" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(name) + "')"
}

// TypeArgs splits a type's arguments at its own commas, not at those inside an
// argument's parentheses or quotes.
func TypeArgs(args string) (out []string) {
	depth, from := 0, 0
	var quote byte
	for i := 0; i < len(args); i++ {
		switch c := args[i]; {
		case quote != 0 && c == '\\':
			i++
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '`':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			out, from = append(out, strings.TrimSpace(args[from:i])), i+1
		}
	}
	return append(out, strings.TrimSpace(args[from:]))
}

// ElementName splits a tuple's element into its name, "" when it has none, and
// its type.
func ElementName(element string) (name, typ string) {
	if quoted, rest, ok := strings.Cut(strings.TrimPrefix(element, "`"), "` "); ok && element[0] == '`' {
		return strings.NewReplacer("\\`", "`", `\\`, `\`).Replace(quoted), rest
	}
	if name, typ, ok := strings.Cut(element, " "); ok && !strings.Contains(name, "(") {
		return name, typ
	}
	return "", element
}
