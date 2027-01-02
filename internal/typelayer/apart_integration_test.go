//go:build integration

package typelayer

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIngest_ApartSizes: a body answers as its records alone do on both sides of the bytes
// that one call holds, and for a record larger than that.
func TestIngest_ApartSizes(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "k", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(arrayMap(x -> JSONAllPathsWithTypes(x), j.a[]))"},
	}, func(t *testing.T, eng *Engine, line string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		ingest := func(records []string) []RowVerdict {
			b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(strings.Join(records, "\n")))
			require.NoError(t, err)
			require.Nil(t, b.Refused)
			require.Len(t, b.Rows, len(records))
			return b.Rows
		}
		// sized is a record of n bytes whose elements take their types from each other.
		sized := func(n int) string {
			const head, tail = `{"j":{"a":[{"b":1},{"b":"x"}],"c":"`, `"}}`
			return head + strings.Repeat("y", n-len(head)-len(tail)) + tail
		}
		const half = maxApartBytes / 2
		sizesOf := [][]int{{half, half + 1}, {half, half - 1}, {100, 11 << 20, 100}}
		if line != "26.8" {
			sizesOf = sizesOf[:1] // the split is the same on every line
		}
		for _, sizes := range sizesOf {
			records := make([]string, len(sizes))
			for i, n := range sizes {
				records[i] = sized(n)
			}
			for i, v := range ingest(records) {
				one := ingest(records[i : i+1])[0]
				require.True(t, one.Accepted, "%d bytes: %.100s", sizes[i], one.Message)
				require.True(t, one.Declined == v.Declined && bytes.Equal(one.Line, v.Line), "record %d of %v", i, sizes)
				require.Contains(t, string(v.Line[len(v.Line)-60:]), "String", "the types of %d bytes", sizes[i])
			}
		}
	})
}

// besideOthers are values of a JSON column whose types ClickHouse takes from the rows
// around them, or that decide the types of those: by path, by an array's elements, by
// the objects in one.
var besideOthers = []string{
	`{"a":[1,"x"]}`, `{"a":["x",1]}`, `{"a":[1,2]}`, `{"a":[1.5,2]}`, `{"a":[1,2.0]}`, `{"a":["x","y"]}`, `{"a":[true,1]}`, `{"a":[1,true,"x"]}`,
	`{"a":[1.5]}`, `{"a":[9007199254740993]}`, `{"a":[]}`, `{"a":[null]}`, `{"a":["x","2026-12-25",null]}`, `{"a":[[null],[1]]}`, `{"a":[null,1]}`, `{"a":[[1],["x"]]}`, `{"a":[[1],[2.5]]}`, `{"a":[[],[1]]}`, `{"a":1}`, `{"a":"1"}`, `{"a":1.0}`, `{"a":null}`, `{}`,
	`{"a":["2026-12-25",1]}`, `{"a":["2026-12-25","2026-12-25 08:00:00"]}`, `{"a":["2026-12-25","x"]}`, `{"a":["2026-12-25 08:00:00",2.5]}`,
	`{"a":"2026-12-25"}`, `{"a":"2026-12-25 08:00:00"}`, `{"a":"2026-12-25 08:00:00.123"}`, `{"a":"x"}`,
	`{"a":[18446744073709551615,1]}`, `{"a":[18446744073709551615,-1]}`, `{"a":18446744073709551615}`, `{"a":-1}`, `{"a":[1e300,1]}`,
	`{"a":[{"b":1},{"b":"x"}]}`, `{"a":[{"b":"x"},{"b":1}]}`, `{"a":[{"b":1}]}`, `{"a":[{"b":[1,"x"]}]}`, `{"a":[{"b":1},2]}`, `{"a":[{"b":1},{"c":[1,2.5]}]}`, `{"a":[{"b":"2026-12-25"},{"b":"x"}]}`,
	`{"a":[{"b":"2021-01-01T00:00:00Z"},{"b":"12:34:56"}]}`, `{"a":[{"b":"2026-12-25"},{"b":"2026-12-25 08:00:00"}]}`,
	`{"a":["x","2026-12-25",1]}`, `{"a":["x","2026-12-25 08:00:00",true]}`, `{"a":[1.0,2,"x"]}`, `{"a":[1.0,9007199254740993,"x"]}`, `{"a":[18446744073709551615,1,-1]}`, `{"a":[1.5,1,18446744073709551615]}`,
	`{"a":[[[1.5],[1],[true]],[[]]]}`, `{"a":[{"b":[1]},{"b":[]}]}`, `{"a":[{"b":[2.0]},{"b":[1]}]}`, `{"a":[{"b":9007199254740993},{"b":1.5}]}`, `{"a":"5"}`, `{"a":"1700000000"}`,
	`{"a":{"b":1}}`, `{"a":{"b":[1,"x"]}}`, `{"a":{"b":{"c":[[1,"x"],2]}}}`, `{"a":[[{"b":1},{"b":"x"}],[]]}`,
}

// TestIngest_DeclaredDynamicBesideOthers: nothing keeps the values of a path declared as
// Dynamic apart from the ones before them, but a record comes out as alone there too.
func TestIngest_DeclaredDynamicBesideOthers(t *testing.T) {
	t.Parallel()
	values := slices.Concat(besideOthers, []string{
		`{"a":-0}`, `{"a":20.0}`, `{"a":1e3}`, `{"a":"12345"}`, `{"a":true}`, `{"a":1e400}`, `{"a":18446744073709551616}`, `{"a":{}}`, `{"a":{"b":1.5}}`, `{"a":{"b":"x"}}`, `{"a":{"b":{"c":"2021-01-01"}}}`,
		`{"a":"1999-01-01"}`, `{"a":"1900-01-01"}`, `{"a":"12:34:56"}`, `{"a":""}`, `{"a":["2026-12-25"]}`, `{"a":[true]}`, `{"a":[false,true]}`, `{"a":[[]]}`, `{"a":[{}]}`, `{"a":[{"b":2.5}]}`,
	})
	for _, typ := range []string{"JSON(a Dynamic)", "JSON(a Array(Dynamic))", "JSON(a Tuple(x Dynamic, y Dynamic))", "JSON(max_dynamic_paths=0, a.b Dynamic)"} {
		t.Run(typ, func(t *testing.T) {
			t.Parallel()
			onEachLine(t, []discovery.Column{{Name: "j", Type: typ}}, func(t *testing.T, eng *Engine, _ string) {
				tbl := tableOf(t, eng, tenant.Default, "src")
				judge := func(values ...string) []RowVerdict {
					b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(`{"j":`+strings.Join(values, "}\n{\"j\":")+"}\n"))
					require.NoError(t, err)
					return b.Rows
				}
				alone := map[string]RowVerdict{}
				for _, value := range values {
					if rows := judge(value); len(rows) == 1 { // else the type does not take it
						alone[value] = rows[0]
					}
				}
				require.Greater(t, len(alone), 40)
				taken := slices.Sorted(maps.Keys(alone))
				random := rand.New(rand.NewPCG(3, 5)) //nolint:gosec // the same windows in every run
				for range 1500 {
					window := make([]string, 2+random.IntN(2))
					for i := range window {
						window[i] = taken[random.IntN(len(taken))]
					}
					rows := judge(window...)
					require.Len(t, rows, len(window), window)
					for i, value := range window {
						require.Equal(t, alone[value], rows[i], "%s in %s", value, window)
					}
				}
			})
		})
	}
}

// TestIngest_BesideOthersAsAlone: a record comes out beside others, in any order, as it
// does as a request of its own, types included.
func TestIngest_BesideOthersAsAlone(t *testing.T) {
	t.Parallel()
	for _, col := range []struct {
		typ, docs string
		cell      func(value, other string) string
	}{
		{"JSON", "[j]", func(value, _ string) string { return value }},
		{"Map(String, JSON)", "mapValues(j)", func(value, other string) string { return `{"k":` + other + `,"l":` + value + `}` }},
	} {
		t.Run(col.typ, func(t *testing.T) {
			t.Parallel()
			types := "toString(arrayMap(d -> concat(toString(JSONAllPathsWithTypes(d)), toString(arrayMap(x -> dynamicType(x), dynamicElement(d.a, 'Array(Dynamic)')))), " + col.docs + "))"
			onEachLine(t, []discovery.Column{
				{Name: "id", Type: "UInt32"},
				{Name: "j", Type: col.typ},
				{Name: "k", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: types},
				{Name: "s", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "if(position(" + types + ", 'String') > 0, 'text', 'other')"},
				{Name: "n", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(arrayMap(d -> toString(arrayMap(x -> JSONAllPathsWithTypes(x), d.a[])), " + col.docs + "))"},
			}, func(t *testing.T, eng *Engine, _ string) {
				check := Predicate{Column: "s", Op: "!=", Values: []string{"text"}}
				judge := func(records []string) []RowVerdict {
					b, err := eng.IngestRole(t.Context(), tenant.Default, "src", RoleShape{}, FormatJSONEachRow, IngestOptions{}, []byte(strings.Join(records, "\n")+"\n"), check)
					require.NoError(t, err)
					require.Nil(t, b.Refused)
					require.Empty(t, b.Declined)
					require.Len(t, b.Rows, len(records))
					return b.Rows
				}
				records := make([]string, len(besideOthers))
				alone := map[string]RowVerdict{}
				refused := 0
				for i, j := range besideOthers {
					records[i] = fmt.Sprintf(`{"id":%d,"j":%s}`, i, col.cell(j, besideOthers[(i*7+3)%len(besideOthers)]))
					alone[records[i]] = judge(records[i : i+1])[0]
					if alone[records[i]].CheckReason != "" {
						refused++
					}
				}
				require.NotZero(t, refused, "a record that fails the role's check")
				require.Less(t, refused, len(records))
				records = slices.Repeat(records, maxApart/len(records)+2)
				random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a fixed order
				for round := range 3 {
					for i, v := range judge(records) {
						require.Equal(t, alone[records[i]], v, "round %d, %s", round, records[i])
					}
					random.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
				}
			})
		})
	}
}

// TestJudgeApart_OneCall: the one call answers for every record what a call for it alone
// does, rather than leave them to those calls.
func TestJudgeApart_OneCall(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "k", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(JSONAllPathsWithTypes(j))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		// judge is the row and the check's answer for each of values, judged in one call.
		judge := func(values []string) []RowVerdict {
			var body []byte
			for _, j := range values {
				body = append(append(append(body, `{"j":`...), j...), "}\n"...)
			}
			c, err := newCursor(FormatJSONEachRow, IngestOptions{}, body)
			require.NoError(t, err)
			chk := tbl.checkFilter([]Predicate{{Column: "k", Op: "!=", Values: []string{"{'a':'String'}"}}})
			res, err := tbl.parse(c, body, tbl.withInference(c.settings(), false), chk)
			require.NoError(t, err)
			require.Len(t, res.Rows, len(values))
			out, some := Batch{Rows: make([]RowVerdict, len(values)), Columns: tbl.WireColumns}, make([]int, len(values))
			for i := range some {
				some[i] = i
			}
			assert.True(t, tbl.judgeApart(c, body, res, some, nil, chk, out), "%d records", len(values))
			return out.Rows
		}
		values := slices.Repeat(besideOthers, maxApart/len(besideOthers))
		rand.New(rand.NewPCG(3, 4)).Shuffle(len(values), func(i, j int) { values[i], values[j] = values[j], values[i] }) //nolint:gosec // a fixed order
		alone := map[string]RowVerdict{}
		for _, j := range besideOthers {
			alone[j] = judge([]string{j})[0]
		}
		for part := range slices.Chunk(values[:300], 3) {
			for i, v := range judge(part) {
				assert.Equal(t, alone[part[i]], v, "%s in %s", part[i], part)
			}
		}
		for i, v := range judge(values) {
			require.Equal(t, alone[values[i]], v, values[i])
		}
	})
}

// TestReadRows_Alone: rows that are bodies of their own are read back as they are one by
// one, and each has its answer however many of them ClickHouse refuses.
func TestReadRows_Alone(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "ok", Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "toString(throwIf(dynamicType(j.bad) = 'Int64', 'no'))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		read := func(values []string) []readBack {
			settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
			rows := make([]*insertRow, len(values))
			for i, j := range values {
				rows[i] = &insertRow{at: i, line: []byte("[" + j + "]"), alone: true}
			}
			return tbl.readRows(&cursor{format: FormatJSONEachRow, first: settings, later: settings}, rows, nil, nil)
		}
		values := slices.Repeat(besideOthers, maxApart/len(besideOthers)+1)
		for i := range values {
			if i%8 == 5 {
				values[i] = `{"bad":1}`
			}
		}
		alone := map[string]readBack{}
		for _, j := range values {
			if _, ok := alone[j]; !ok {
				alone[j] = read([]string{j})[0]
				require.Equal(t, j == `{"bad":1}`, alone[j].Line == nil, j)
			}
		}
		all := slices.DeleteFunc(slices.Clone(values), func(j string) bool { return j == `{"bad":1}` })
		for _, values := range [][]string{all, values} { // with one refused, each is asked alone
			for i, got := range read(values) {
				require.Equal(t, alone[values[i]].Line, got.Line, "%d: %s", i, values[i])
			}
		}
	})
}

// TestIngest_ApartNumbers: a body answers as its records alone do on both sides of the
// number that one call holds.
func TestIngest_ApartNumbers(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "k", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(arrayMap(x -> JSONAllPathsWithTypes(x), j.a[]))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		ingest := func(records []string) []RowVerdict {
			b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(strings.Join(records, "\n")))
			require.NoError(t, err)
			require.Nil(t, b.Refused)
			require.Len(t, b.Rows, len(records))
			return b.Rows
		}
		mixed := []string{`{"j":{"a":[{"b":1},{"b":"x"}]}}`, `{"j":{"a":[{"b":"2021-01-01"},{"b":1.5},{"b":"x"}]}}`, `{"j":{"a":[{"b":[1]},{"b":[]}]}}`}
		var alone []RowVerdict
		for _, r := range mixed {
			alone = append(alone, ingest([]string{r})...)
			require.True(t, alone[len(alone)-1].Accepted)
		}
		for _, n := range []int{maxApart - 1, maxApart, maxApart + 1} {
			for i, v := range ingest(slices.Repeat(mixed, n/len(mixed)+1)[:n]) {
				require.Equal(t, alone[i%len(mixed)], v, "record %d of %d", i, n)
			}
		}
	})
}
