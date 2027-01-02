package discovery

import (
	"context"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
)

// ownZone matches the DDL of a table that is asked for its columns' zone: of the MergeTree
// family, or Null, which ClickHouse writes in backticks. Any other's expressions are
// computed in that of the server's tables.
var ownZone = regexp.MustCompile("\\bENGINE = (\\w*MergeTree\\b|`?Null\\b)")

// attachZones fills each table's ColumnsTimezone. A column whose type names no zone keeps the
// session_timezone of whoever created it until ClickHouse restarts, and nothing but the column
// shows it, so each table with such a column is asked.
func (sr *SchemaRegistry) attachZones(ctx context.Context, conn driver.Conn, database, serverTZ string, tables map[string]*TableSchema) error {
	for name, ts := range tables {
		var times []string
		for _, c := range ts.Columns {
			times = append(times, zoneless(chsql.QuoteIdent(c.Name), c.Type)...)
		}
		if len(times) == 0 || !ownZone.MatchString(ts.DDL) {
			continue
		}
		var zones []string
		err := conn.QueryRow(ctx, "SELECT [timezoneOf(any("+strings.Join(times, ")), timezoneOf(any(")+"))] FROM "+
			chsql.QuoteIdent(database)+"."+chsql.QuoteIdent(name)+" WHERE 0 SETTINGS empty_result_for_aggregation_by_empty_set = 0").Scan(&zones)
		code, answered := chconn.ExceptionCode(err)
		switch {
		case answered && chconn.ClassOfCode(code) != chconn.Unavailable:
			ts.zonesUnclear = fmt.Sprintf("ClickHouse refused to name them (code %d)", code)
		case err != nil:
			return fmt.Errorf("query the time zones of a table's columns: %w", err)
		case slices.ContainsFunc(zones, func(zone string) bool { return zone != zones[0] }):
			for i := range zones {
				zones[i] = times[i] + " " + zones[i]
			}
			ts.zonesUnclear = strings.Join(zones, ", ")
		case zones[0] != serverTZ:
			ts.ColumnsTimezone = zones[0]
		}
		if before := sr.Get(name); ts.zonesUnclear != "" && (before == nil || before.zonesUnclear != ts.zonesUnclear) {
			slog.WarnContext(ctx, "no one zone is known for the time columns of a table; its expressions are computed in the server's until ClickHouse names one, as it does once restarted",
				"tenant", sr.tenant, "table", name, "server_tz", serverTZ, "zones", ts.zonesUnclear)
		}
	}
	return nil
}

// zoneless lists an expression for each time in expr, a value of type typ, whose type names
// no zone.
func zoneless(expr, typ string) (times []string) {
	in := func(expr, typ string) { times = append(times, zoneless(expr, typ)...) }
	name, args, _ := strings.Cut(strings.TrimSuffix(chsql.BaseType(typ), ")"), "(")
	switch name {
	case "DateTime", "DateTime64":
		if !strings.Contains(args, "'") {
			times = []string{expr}
		}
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
	return times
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
