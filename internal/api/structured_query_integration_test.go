//go:build integration

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Wave-RF/WaveHouse/internal/chconn"
	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/query"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// filterCHImage is the server the differential runs against;
// WAVEHOUSE_TEST_CLICKHOUSE_IMAGE names another line to compare.
const filterCHImage = chversion.TestImage

// startFilterClickHouse runs a ClickHouse whose server zone is Europe/Berlin
// — not UTC, and different from every zone a test column declares — so a
// value read in the wrong zone lands on the wrong row.
func startFilterClickHouse(t *testing.T) chconn.Target {
	t.Helper()
	ctx := context.Background()
	image := filterCHImage
	if v := os.Getenv("WAVEHOUSE_TEST_CLICKHOUSE_IMAGE"); v != "" {
		image = v
	}
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        image,
			ExposedPorts: []string{"8123/tcp"},
			Env:          map[string]string{"CLICKHOUSE_PASSWORD": "test"},
			Files: []testcontainers.ContainerFile{{
				Reader:            strings.NewReader("<clickhouse><timezone>Europe/Berlin</timezone></clickhouse>"),
				ContainerFilePath: "/etc/clickhouse-server/config.d/timezone.xml",
				FileMode:          0o644,
			}},
			// The image's VOLUME would otherwise leave an anonymous volume behind.
			HostConfigModifier: func(hc *container.HostConfig) {
				hc.Tmpfs = map[string]string{"/var/lib/clickhouse": ""}
			},
			WaitingFor: wait.ForHTTP("/ping").WithPort("8123/tcp").WithStatusCodeMatcher(func(status int) bool {
				return status == http.StatusOK
			}).WithStartupTimeout(120 * time.Second),
		},
		Started: true,
	})
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	host, err := ctr.Host(ctx)
	require.NoError(t, err)
	port, err := ctr.MappedPort(ctx, "8123")
	require.NoError(t, err)
	return chconn.Target{URL: "http://" + net.JoinHostPort(host, port.Port()), Username: "default", Password: "test", Database: "default"}
}

// filterDB is one ClickHouse and the reader the read path uses on it.
type filterDB struct {
	t      *testing.T
	target chconn.Target
	ch     *chReader
	perms  *policy.ResolvedPermissions // the role bound queries as, nil for none
}

func (db *filterDB) exec(sql string) {
	db.t.Helper()
	_, err := db.ch.do(db.t.Context(), db.target, 1, chRequest{sql: sql, write: true})
	require.NoError(db.t, err, sql)
}

// schema is table's schema as ClickHouse reports it, the types discovery
// reads.
func (db *filterDB) schema(table string) *discovery.TableSchema {
	db.t.Helper()
	data, err := db.ch.do(db.t.Context(), db.target, 1, chRequest{
		sql:    "SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = {t:String} ORDER BY position",
		params: []query.Param{{Name: "t", Value: table}},
	})
	require.NoError(db.t, err)
	var cols []discovery.Column
	require.NoError(db.t, json.Unmarshal(data, &cols))
	return &discovery.TableSchema{Name: table, Columns: cols, Timezone: "Europe/Berlin"} // startFilterClickHouse's
}

// bound builds q the way the structured query handler does.
func (db *filterDB) bound(table string, q query.StructuredQuery) *query.Bound {
	db.t.Helper()
	res, err := query.Build(table, &q, db.schema(table), db.perms, 0, query.DefaultMaxRows)
	require.NoError(db.t, err)
	b, err := res.Bind()
	require.NoError(db.t, err)
	require.NoError(db.t, checkRequestSize(b))
	return b
}

func (db *filterDB) run(b *query.Bound, sql string) ([]byte, error) {
	return db.ch.do(db.t.Context(), db.target, 1, chRequest{sql: sql, params: b.Params, tables: b.Tables, settings: chReadSettings(chQueryLimits{ExecutionTime: 20 * time.Second})})
}

// ids runs q on table and returns the id of every row, sorted.
func (db *filterDB) ids(table string, filters []query.Filter, tr *query.TimeRange) ([]int, error) {
	db.t.Helper()
	b := db.bound(table, query.StructuredQuery{Columns: query.Columns{"id"}, Filters: filters, TimeRange: tr})
	data, err := db.run(b, b.SQL)
	if err != nil {
		return nil, err
	}
	var rows []struct {
		ID int `json:"id"`
	}
	require.NoError(db.t, json.Unmarshal(data, &rows))
	out := []int{}
	for _, r := range rows {
		out = append(out, r.ID)
	}
	slices.Sort(out)
	return out, nil
}

var granulesRe = regexp.MustCompile(`Granules: (\d+)/(\d+)`)

// granules runs EXPLAIN indexes = 1 over q and returns the primary key's
// selected and total granules.
func (db *filterDB) granules(table string, filters []query.Filter, tr *query.TimeRange) (int, int) {
	db.t.Helper()
	b := db.bound(table, query.StructuredQuery{Columns: query.Columns{"id"}, Filters: filters, TimeRange: tr})
	data, err := db.run(b, "EXPLAIN indexes = 1 "+b.SQL)
	require.NoError(db.t, err)
	var rows []struct {
		Explain string `json:"explain"`
	}
	require.NoError(db.t, json.Unmarshal(data, &rows))
	for _, r := range rows {
		if m := granulesRe.FindStringSubmatch(r.Explain); m != nil {
			sel, _ := strconv.Atoi(m[1])
			total, _ := strconv.Atoi(m[2])
			return sel, total
		}
	}
	db.t.Fatalf("no primary key granules in EXPLAIN of %s", b.SQL)
	return 0, 0
}

// as is db for a role whose row filter on table's col is f.
func (db *filterDB) as(table, col string, f policy.Filter, claims map[string]any) *filterDB {
	p := &policy.Policy{Tables: map[string]policy.TablePolicy{
		table: {"r": {Select: &policy.SelectPermissions{Filter: map[string]policy.Filter{col: f}}}},
	}}
	scoped := *db
	scoped.perms = policy.Evaluate(p, "r", table, "select", claims)
	return &scoped
}

func filterOn(col, op string, v any) []query.Filter {
	return []query.Filter{{Column: col, Op: op, Value: v}}
}

func idSpan(from, to int) []int {
	var out []int
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

// TestIntegration_FilterValuesAgainstClickHouse is the differential for the
// read path's filter binding: real rows, real primary keys, and a server zone
// that is not UTC. Each time table holds id k at 2026-06-21T00:00:00Z + k×30
// min (k = 0…47), so 04:00Z is id 8 and 05:00Z id 10; tn also holds id 1000
// at 04:00:00.500Z. A value parsed in the wrong zone lands hours away.
func TestIntegration_FilterValuesAgainstClickHouse(t *testing.T) {
	db := &filterDB{t: t, target: startFilterClickHouse(t), ch: newCHReader(readerHTTPClient)}
	for _, stmt := range []string{
		"CREATE TABLE tk (id UInt32, ts DateTime('Asia/Tokyo')) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 1",
		"INSERT INTO tk SELECT number, toDateTime('2026-06-21 00:00:00', 'UTC') + number * 1800 FROM numbers(48)",
		"CREATE TABLE tn (id UInt32, ts DateTime64(3, 'America/New_York')) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 1",
		"INSERT INTO tn SELECT number, toDateTime64('2026-06-21 00:00:00', 3, 'UTC') + toIntervalSecond(number * 1800) FROM numbers(48)",
		"INSERT INTO tn SELECT 1000, toDateTime64('2026-06-21 04:00:00.500', 3, 'UTC')",
		"OPTIMIZE TABLE tn FINAL",
		"CREATE TABLE tp (id UInt32, ts DateTime) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 1",
		"INSERT INTO tp SELECT number, toDateTime('2026-06-21 00:00:00', 'UTC') + number * 1800 FROM numbers(48)",
		"CREATE TABLE td (id UInt32, d Date) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1",
		"INSERT INTO td SELECT number, toDate('2026-06-15') + number FROM numbers(14)",
		"CREATE TABLE tv (id UInt32, s String, dec Decimal(10, 2), u8 UInt8) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1",
		`INSERT INTO tv VALUES (1, 'plain', 12.50, 1), (2, 'it''s', 3, 2), (3, 'a\\b', 0, 3), (4, 'a\tb', 0, 4), (5, 'a\nb', 0, 5), (6, '\\N', 0, 6), (7, '', 0, 7)`,
	} {
		db.exec(stmt)
	}

	// The column's zone, as each time table spells 04:00Z without one.
	local := map[string]string{"tk": "2026-06-21 13:00:00", "tn": "2026-06-21 00:00:00", "tp": "2026-06-21 06:00:00"}
	for _, table := range []string{"tk", "tn", "tp"} {
		t.Run(table, func(t *testing.T) {
			db := &filterDB{t: t, target: db.target, ch: db.ch}
			// tn's id 1000 sits at 04:00:00.500Z, between ids 8 and 9.
			half := func(ids ...int) []int {
				if table == "tn" {
					ids = append(ids, 1000)
				}
				return ids
			}
			cases := []struct {
				name    string
				filters []query.Filter
				tr      *query.TimeRange
				want    []int
			}{
				{"eq Z", filterOn("ts", "eq", "2026-06-21T04:00:00Z"), nil, []int{8}},
				{"eq offset", filterOn("ts", "eq", "2026-06-21T13:00:00+09:00"), nil, []int{8}},
				{"eq zone-less, read in the column's zone", filterOn("ts", "eq", local[table]), nil, []int{8}},
				{"eq unix seconds", filterOn("ts", "eq", json.Number("1782014400")), nil, []int{8}},
				{"gt a fraction", filterOn("ts", "gt", "2026-06-21T04:00:00.5Z"), nil, idSpan(9, 47)},
				{"gte a fraction", filterOn("ts", "gte", "2026-06-21T04:00:00.5Z"), nil, half(idSpan(9, 47)...)},
				{"lt a fraction", filterOn("ts", "lt", "2026-06-21T04:00:00.5Z"), nil, idSpan(0, 8)},
				{"eq a fraction", filterOn("ts", "eq", "2026-06-21T04:00:00.5Z"), nil, half()},
				{"in", filterOn("ts", "in", []any{"2026-06-21T04:00:00Z", "2026-06-21T14:00:00+09:00"}), nil, []int{8, 10}},
				{"in a fraction", filterOn("ts", "in", []any{"2026-06-21T04:00:00.5Z"}), nil, half()},
				{"time_range", nil, &query.TimeRange{Column: "ts", Since: "2026-06-21T04:00:00Z", Until: "2026-06-21T05:00:00Z"}, half(8, 9, 10)},
			}
			for _, c := range cases {
				got, err := db.ids(table, c.filters, c.tr)
				require.NoError(t, err, c.name)
				want := c.want
				slices.Sort(want)
				if want == nil {
					want = []int{}
				}
				assert.Equal(t, want, got, c.name)
			}

			// The primary key narrows every shape the builder emits.
			for _, c := range []struct {
				name    string
				filters []query.Filter
				tr      *query.TimeRange
			}{
				{"eq", filterOn("ts", "eq", "2026-06-21T04:00:00Z"), nil},
				{"time_range", nil, &query.TimeRange{Column: "ts", Since: "2026-06-21T04:00:00Z", Until: "2026-06-21T05:00:00Z"}},
				{"in", filterOn("ts", "in", []any{"2026-06-21T04:00:00Z", "2026-06-21T14:00:00+09:00"}), nil},
			} {
				sel, total := db.granules(table, c.filters, c.tr)
				assert.Less(t, sel, total/4, "%s: the primary key must narrow the read (%d/%d granules)", c.name, sel, total)
			}

			// A value ClickHouse cannot parse is its refusal, classed as one.
			for _, filters := range [][]query.Filter{filterOn("ts", "eq", "banana"), filterOn("ts", "in", []any{"2026-06-21T04:00:00Z", "banana"})} {
				_, err := db.ids(table, filters, nil)
				require.Error(t, err)
				assert.Equal(t, chconn.Rejected, chconn.Classify(err), "%v", err)
			}

			// An in list far past the 128 KiB a query parameter takes.
			big := make([]any, 0, 60048)
			for k := range 48 {
				big = append(big, time.Date(2026, 6, 21, 0, 0, 0, 0, time.UTC).Add(time.Duration(k)*30*time.Minute).Format(time.RFC3339))
			}
			for k := range 60000 {
				big = append(big, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(k)*time.Second).Format(time.RFC3339))
			}
			got, err := db.ids(table, filterOn("ts", "in", big), nil)
			require.NoError(t, err)
			assert.Equal(t, idSpan(0, 47), got)
		})
	}

	t.Run("Date", func(t *testing.T) {
		db := &filterDB{t: t, target: db.target, ch: db.ch}
		for _, c := range []struct {
			name string
			v    any
			want []int
		}{
			{"a date", "2026-06-21", []int{6}},
			{"an instant, on its date in the server's zone", "2026-06-21T04:00:00Z", []int{6}},
		} {
			got, err := db.ids("td", filterOn("d", "eq", c.v), nil)
			require.NoError(t, err, c.name)
			assert.Equal(t, c.want, got, c.name)
		}
		got, err := db.ids("td", filterOn("d", "in", []any{"2026-06-21", "2026-06-23T10:00:00Z"}), nil)
		require.NoError(t, err)
		assert.Equal(t, []int{6, 8}, got)
		sel, total := db.granules("td", filterOn("d", "in", []any{"2026-06-21", "2026-06-23T10:00:00Z"}), nil)
		assert.Less(t, sel, total/2, "%d/%d granules", sel, total)
	})

	t.Run("values arrive as written", func(t *testing.T) {
		db := &filterDB{t: t, target: db.target, ch: db.ch}
		values := map[int]string{1: "plain", 2: "it's", 3: `a\b`, 4: "a\tb", 5: "a\nb", 6: `\N`, 7: ""}
		var all []any
		for id, v := range values {
			got, err := db.ids("tv", filterOn("s", "eq", v), nil)
			require.NoError(t, err, "%q", v)
			assert.Equal(t, []int{id}, got, "eq %q", v)
			all = append(all, v)
		}
		got, err := db.ids("tv", filterOn("s", "in", all), nil)
		require.NoError(t, err)
		assert.Equal(t, idSpan(1, 7), got)

		// An in list compares under the column's type, not as text: 3.50 is
		// the Decimal 3.00's neighbour, 3 and 12.5 are its values; 256 is no
		// UInt8 and matches nothing.
		got, err = db.ids("tv", filterOn("dec", "in", []any{json.Number("12.5"), "3.00", "3.50"}), nil)
		require.NoError(t, err)
		assert.Equal(t, []int{1, 2}, got)
		got, err = db.ids("tv", filterOn("u8", "in", []any{json.Number("2"), json.Number("256")}), nil)
		require.NoError(t, err)
		assert.Equal(t, []int{2}, got)
		sel, total := db.granules("tv", filterOn("id", "in", []any{json.Number("2"), json.Number("5")}), nil)
		assert.Less(t, sel, total, "%d/%d granules", sel, total)

		big := make([]any, 0, 100000)
		for i := range 100000 {
			big = append(big, fmt.Sprintf("value-%d", i))
		}
		big = append(big, "a\tb")
		got, err = db.ids("tv", filterOn("s", "in", big), nil)
		require.NoError(t, err)
		assert.Equal(t, []int{4}, got)
	})
}

// TestIntegration_NumberFiltersAgainstClickHouse checks what a caller's number
// matches on each kind of number column against exact arithmetic. The server's
// own literals are no oracle: past 64 bits they are Float64, and quoted they
// wrap.
func TestIntegration_NumberFiltersAgainstClickHouse(t *testing.T) {
	t.Parallel()
	db := &filterDB{t: t, target: startFilterClickHouse(t), ch: newCHReader(readerHTTPClient)}
	rat := func(s string) *big.Rat {
		r, ok := new(big.Rat).SetString(s)
		require.True(t, ok, s)
		return r
	}
	pow := func(base, n int64) *big.Int { return new(big.Int).Exp(big.NewInt(base), big.NewInt(n), nil) }

	type column struct {
		typ  string
		rows []string // ids are positions
	}
	var columns []column
	for _, bits := range []int64{8, 16, 32, 64, 128, 256} {
		unsigned, signed := new(big.Int).Sub(pow(2, bits), big.NewInt(1)), new(big.Int).Sub(pow(2, bits-1), big.NewInt(1))
		columns = append(columns,
			column{fmt.Sprintf("UInt%d", bits), []string{"0", "1", "2", "100", unsigned.String()}},
			column{fmt.Sprintf("Int%d", bits), []string{"-" + pow(2, bits-1).String(), "-2", "-1", "0", "1", "2", signed.String()}})
	}
	nines := strings.Repeat("9", 56) + "." + strings.Repeat("9", 20)
	columns = append(columns,
		column{"Decimal(9, 2)", []string{"-9999999.99", "-1.50", "0", "0.01", "1", "1.50", "1.51", "9999999.99"}},
		column{"Decimal(38, 10)", []string{"-1.5", "0", "1", "1.5", "1.5000000001"}},
		column{"Decimal(76, 20)", []string{"-" + nines, "-1.5", "0", "1", "1.5", "1.50000000000000000001", nines}},
		column{"Nullable(Int64)", []string{"-9223372036854775808", "0", "1", "9223372036854775807", "NULL"}},
		column{"SimpleAggregateFunction(max, UInt64)", []string{"0", "1", "18446744073709551615"}},
		column{"Nullable(Decimal(18, 4))", []string{"-1.5", "1.5", "1.5001", "NULL"}},
	)
	numbers := []string{
		"0", "1", "-1", "1.0", "1.5", "-1.5", "1.505", "-1.505", "1e2", "1e-30", "-1e-30", "300", "3000000000",
		"9223372036854775807", "9223372036854775808", "-9223372036854775808", "-9223372036854775809",
		"18446744073709551615", "18446744073709551616", "18446744073709551617",
		pow(2, 255).String(), pow(2, 256).String(), "-" + pow(2, 256).String(), "1e76", "-1e76", "1e150", "-1e150", "1e-150",
	}
	ops := map[string]func(cmp int) bool{
		"eq": func(c int) bool { return c == 0 }, "neq": func(c int) bool { return c != 0 },
		"lt": func(c int) bool { return c < 0 }, "lte": func(c int) bool { return c <= 0 },
		"gt": func(c int) bool { return c > 0 }, "gte": func(c int) bool { return c >= 0 },
	}
	for i, col := range columns {
		t.Run(col.typ, func(t *testing.T) {
			t.Parallel()
			db := &filterDB{t: t, target: db.target, ch: db.ch}
			table, key := fmt.Sprintf("n%d", i), "c"
			if strings.HasPrefix(col.typ, "SimpleAggregateFunction") {
				key = "id" // it cannot be a key
			}
			db.exec(fmt.Sprintf("CREATE TABLE %s (id UInt32, c %s) ENGINE = MergeTree ORDER BY %s SETTINGS index_granularity = 1, allow_nullable_key = 1", table, col.typ, key))
			var rows []string
			for id, v := range col.rows {
				if v != "NULL" {
					v = "'" + v + "'"
				}
				rows = append(rows, fmt.Sprintf("(%d, %s)", id, v))
			}
			db.exec(fmt.Sprintf("INSERT INTO %s VALUES %s", table, strings.Join(rows, ", ")))

			for _, n := range numbers {
				for op, admits := range ops {
					want := []int{}
					for id, v := range col.rows {
						if v != "NULL" && admits(rat(v).Cmp(rat(n))) {
							want = append(want, id)
						}
					}
					// The answer follows the number, not its JSON kind.
					for _, v := range []any{json.Number(n), n} {
						got, err := db.ids(table, filterOn("c", op, v), nil)
						require.NoError(t, err, "c %s %v (%T)", op, v, v)
						assert.Equal(t, want, got, "c %s %v (%T)", op, v, v)
					}
				}
			}
			for _, text := range []string{"abc", "", " 1", "0x1"} {
				_, err := db.ids(table, filterOn("c", "eq", text), nil)
				require.Error(t, err, "%q", text)
				assert.Equal(t, chconn.Rejected, chconn.Classify(err), "%v", err)
			}
		})
	}

	for _, stmt := range []string{
		// An id is its u, and the row a day-numbered one from 2020-01-01.
		"CREATE TABLE nk (id UInt32, u UInt64, d Decimal(18, 2), f Nullable(Float64), b Bool, day Date, ts DateTime, bf BFloat16) ENGINE = MergeTree ORDER BY u SETTINGS index_granularity = 1",
		"INSERT INTO nk SELECT number, toUInt64(number), number / 2, toFloat64(number), number % 2, toDate('2020-01-01') + number, number * 20000000, toBFloat16(number) FROM numbers(40)",
		"CREATE TABLE ns (id UInt32, d Decimal(9, 2)) ENGINE = SummingMergeTree ORDER BY id",
		"INSERT INTO ns VALUES (1, 9999999.99), (2, 1.5)",
		"INSERT INTO ns VALUES (1, 9999999.99), (2, 1.5)",
		"OPTIMIZE TABLE ns FINAL",
	} {
		db.exec(stmt)
	}
	odd := []int{}
	for id := 1; id < 40; id += 2 {
		odd = append(odd, id)
	}
	n := func(s string) json.Number { return json.Number(s) }
	for _, c := range []struct {
		name, table string
		filters     []query.Filter
		want        []int
	}{
		{"a boolean on an integer is 1 or 0", "nk", filterOn("u", "eq", true), []int{1}},
		{"a boolean on a Decimal", "nk", filterOn("d", "lte", true), idSpan(0, 2)},
		{"a boolean on a Float", "nk", filterOn("f", "lt", true), []int{0}},
		{"a boolean on a Bool", "nk", filterOn("b", "eq", true), odd},
		{"a number on a Bool", "nk", filterOn("b", "gt", n("0.5")), odd},
		{"a number no Bool holds", "nk", filterOn("b", "lt", n("2")), idSpan(0, 39)},
		{"in drops what an integer cannot hold", "nk", filterOn("u", "in", []any{n("1"), n("1.5"), n("18446744073709551618")}), []int{1}},
		{"in drops what a Decimal cannot hold", "nk", filterOn("d", "in", []any{n("1.505"), n("2.50")}), []int{5}},
		{"in reads a number as eq does", "nk", filterOn("u", "in", []any{n("3.0"), n("2e0"), "4.0", true}), []int{1, 2, 3, 4}},
		{"in, a boolean on a Decimal", "nk", filterOn("d", "in", []any{true}), []int{2}},
		{"in, a boolean on a Float", "nk", filterOn("f", "in", []any{true}), []int{1}},
		{"a boolean on a BFloat16", "nk", filterOn("bf", "eq", true), []int{1}},
		{"in, a boolean on a BFloat16", "nk", filterOn("bf", "in", []any{true, n("2.0")}), []int{1, 2}},
		{"in, a boolean on a Bool", "nk", filterOn("b", "in", []any{true}), odd},
		{"in with nothing left matches nothing", "nk", filterOn("d", "in", []any{"1.505"}), []int{}},
		{"a day before Date's first", "nk", filterOn("day", "gte", "1950-01-01"), idSpan(0, 39)},
		{"a day after Date's last", "nk", filterOn("day", "lt", "2160-01-01"), idSpan(0, 39)},
		{"since the epoch, as a number", "nk", filterOn("ts", "gt", n("0")), idSpan(1, 39)},
		{"eight digits are seconds, as a number", "nk", filterOn("ts", "eq", n("20000000")), []int{1}},
		{"eight digits are seconds, as a number in a list", "nk", filterOn("ts", "in", []any{n("20000000")}), []int{1}},
		{"a sum past the Decimal's digits, below", "ns", filterOn("d", "gt", n("15000000")), []int{1}},
		{"a sum past the Decimal's digits, above", "ns", filterOn("d", "lt", n("20000000.001")), []int{1, 2}},
		{"a sum past the Decimal's digits, itself", "ns", filterOn("d", "eq", "19999999.98"), []int{1}},
		{"a sum past the Decimal's digits, between", "ns", filterOn("d", "eq", n("19999999.975")), []int{}},
	} {
		got, err := db.ids(c.table, c.filters, nil)
		require.NoError(t, err, c.name)
		assert.Equal(t, c.want, got, c.name)
	}

	// The primary key still narrows a comparison with a number between two of
	// its values, as it did when 0.3.0 bound a Float64.
	for _, op := range []string{"lt", "lte"} {
		sel, total := db.granules("nk", filterOn("u", op, n("3.5")), nil)
		assert.Less(t, sel, total/4, "%s: %d/%d granules", op, sel, total)
	}

	// A caller's number narrows a row filter and never widens it, and a claim
	// the column cannot hold still matches nothing.
	for claim, want := range map[string][]int{"5": {5}, "18446744073709551621": {}, "5.0": {}, "-1": {}} {
		scoped := db.as("nk", "u", policy.Filter{Eq: new(claim)}, nil)
		for op, all := range map[string]bool{"neq": true, "lt": true, "lte": true, "gt": false, "gte": false, "eq": false} {
			got, err := scoped.ids("nk", filterOn("u", op, n("1e30")), nil)
			require.NoError(t, err)
			admitted := want
			if !all {
				admitted = []int{}
			}
			assert.Equal(t, admitted, got, "claim %s, u %s 1e30", claim, op)
		}
	}
}

// TestIntegration_ClaimListsUseThePrimaryKey: a policy's _in over a claim's
// list reads only the granules that hold its values, at sizes ClickHouse
// takes no parameter per value for.
func TestIntegration_ClaimListsUseThePrimaryKey(t *testing.T) {
	t.Parallel()
	db := &filterDB{t: t, target: startFilterClickHouse(t), ch: newCHReader(readerHTTPClient)}
	for typ, value := range map[string]string{
		"UInt64": "toString(number)", "LowCardinality(UInt64)": "toString(number)", "Nullable(Int128)": "toString(number)", "String": "leftPad(toString(number), 9, '0')",
		"UUID": "concat('00000000-0000-0000-0000-', leftPad(toString(number), 12, '0'))", "DateTime": "toString(toDateTime(1700000000 + number, 'UTC'))", "Decimal(18, 2)": "toString(number)",
		"DateTime64(3, 'Asia/Tokyo')": "toString(toDateTime64(1700000000 + number, 3, 'Asia/Tokyo'))",
	} {
		table := "pk_" + strings.ToLower(regexp.MustCompile(`\W+`).ReplaceAllString(typ, "_"))
		db.exec("CREATE TABLE " + table + " (id UInt32, c " + typ + ") ENGINE = MergeTree ORDER BY c SETTINGS index_granularity = 1000, allow_nullable_key = 1, allow_suspicious_low_cardinality_types = 1")
		db.exec("INSERT INTO " + table + " SELECT number, " + value + " FROM numbers(200000)")
		data, err := db.ch.do(t.Context(), db.target, 1, chRequest{sql: "SELECT groupArray(" + value + ") AS vs FROM numbers(10000)", settings: chReadSettings(chQueryLimits{})})
		require.NoError(t, err)
		var rows []struct {
			Vs []any `json:"vs"`
		}
		require.NoError(t, json.Unmarshal(data, &rows))
		for _, n := range []int{1, 900, 1_100, 3_000, 10_000} {
			scoped := db.as(table, "c", policy.Filter{In: new("{{ jwt.ids }}")}, map[string]any{"ids": rows[0].Vs[:n]})
			got, err := scoped.ids(table, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, idSpan(0, n-1), got, "%s, %d values", typ, n)
			sel, total := scoped.granules(table, nil, nil)
			assert.LessOrEqual(t, sel, n/1000+1, "%s, %d values: %d/%d granules", typ, n, sel, total)
		}
	}
}
