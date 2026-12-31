package typelayer

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestJudgeAlone_RefusedAlone: a record that ClickHouse takes beside others and refuses
// as a body of its own is declined, wherever it is among them, and the others are not.
func TestJudgeAlone_RefusedAlone(t *testing.T) {
	t.Parallel()
	const types = "toString(arrayMap(x -> JSONAllPathsWithTypes(x), j.a[]))"
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "JSON"},
		{Name: "n", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: types},
		{Name: "ok", Type: "UInt8", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "throwIf(" + types + " = '" + `[{\'c\':\'String\'},{\'c\':\'String\'}]` + "', 'no')"},
	}, func(t *testing.T, eng *Engine, _ string) {
		const taken, refused = `{"j":{"a":[{"b":"x"},{"b":"2021-01-01"}]}}`, `{"j":{"a":[{"c":"x"},{"c":"2021-01-01"}]}}`
		want := ingestSource(t, eng, RoleShape{}, taken).Rows[0]
		require.NotNil(t, want.Line, want.Message)
		records := slices.Repeat([]string{taken}, maxApart+64)
		at := []int{3, 5*fewApart - 1, maxApart + 5}
		for _, i := range at {
			records[i] = refused
		}
		b := ingestSource(t, eng, RoleShape{}, strings.Join(records, "\n")+"\n")
		require.Nil(t, b.Refused)
		require.Len(t, b.Rows, len(records))
		for i, v := range b.Rows {
			if slices.Contains(at, i) {
				require.True(t, v.Declined, "record %d", i)
				require.Equal(t, "the record could not be read as it would be stored", v.Message)
			} else {
				require.Equal(t, want, v, "record %d", i)
			}
		}
	})
}

// TestReadRows_OneCall: two rows that are bodies of their own keep their types when one
// call reads both.
func TestReadRows_OneCall(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "j", Type: "JSON"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
		got := tbl.readRows(&cursor{format: FormatJSONEachRow, first: settings, later: settings}, []*insertRow{
			{at: 0, line: []byte(`[{"a":"2026-12-25 08:00:00"}]`), alone: true},
			{at: 1, line: []byte(`[{"a":"5"}]`), alone: true},
		}, nil)
		assert.JSONEq(t, `[{"a":"2026-12-25T08:00:00Z"}]`, string(got[0].Line))
		assert.JSONEq(t, `[{"a":"5"}]`, string(got[1].Line))
	})
}

// TestIngest_MapOfJSONAsAlone: a value of a map takes the types that the values before it
// in the map give it, as in an INSERT of the record alone.
func TestIngest_MapOfJSONAsAlone(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{
		{Name: "j", Type: "Map(String, JSON)"},
		{Name: "k", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toString(arrayMap(d -> JSONAllPathsWithTypes(d), mapValues(j)))"},
	}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		record := []byte(`{"j":{"k":{"a":"2026-12-25 08:00:00"},"l":{"a":"5"}}}`)
		settings, _ := parseSettings(FormatJSONEachRow, IngestOptions{})
		want, err := exportFrom(tbl.c.schema, FormatJSONEachRow, record, tbl.withInference(settings, true), nil, nil)
		require.NoError(t, err)
		apart, err := exportFrom(tbl.c.schema, FormatJSONEachRow, record, tbl.withInference(settings, false), nil, nil)
		require.NoError(t, err)
		require.NotEqual(t, string(span(want, 0)), string(span(apart, 0)))
		b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, record)
		require.NoError(t, err)
		assert.JSONEq(t, string(span(want, 0)), string(b.Rows[0].Line))
	})
}

// TestIngest_DeclaredDynamicAsAlone: a record of a JSON column that declares a path of
// Dynamic values is judged alone too, whatever the one before it in the body has there.
func TestIngest_DeclaredDynamicAsAlone(t *testing.T) {
	t.Parallel()
	onEachLine(t, []discovery.Column{{Name: "j", Type: "JSON(a Array(Dynamic))"}}, func(t *testing.T, eng *Engine, _ string) {
		tbl := tableOf(t, eng, tenant.Default, "src")
		for _, records := range [][2]string{
			{`{"j":{"a":["2021-01-01 00:00:00"]}}`, `{"j":{"a":["5"]}}`},
			{`{"j":{"a":["x"]}}`, `{"j":{"a":["2021-01-01 00:00:00"]}}`},
			{`{"j":{"a":[["2021-01-01 00:00:00","x"]]}}`, `{"j":{"a":[["2021-01-01 00:00:00"]]}}`},
		} {
			both, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(records[0]+records[1]))
			require.NoError(t, err)
			require.Len(t, both.Rows, 2)
			for i, record := range records {
				alone, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(record))
				require.NoError(t, err)
				require.Len(t, alone.Rows, 1)
				assert.Equal(t, alone.Rows[0], both.Rows[i], "%s of %s", record, records)
			}
		}
	})
}

// TestInsertSettings_NotApart: the setting that reads each record as a body of its own
// belongs to those calls alone.
func TestInsertSettings_NotApart(t *testing.T) {
	t.Parallel()
	tbl, err := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "j", Type: "JSON", Position: 1}}}).Table(tenant.Default, "src")
	require.NoError(t, err)
	defer tbl.Release()
	const setting = "max_insert_block_size"
	assert.Equal(t, "1", tbl.apart(InsertSettings(), 2)[setting])
	assert.NotContains(t, tbl.apart(InsertSettings(), 1), setting)
	assert.NotContains(t, InsertSettings(), setting)
	assert.NotContains(t, tbl.apart(InsertSettings(), 2), "min_insert_block_size_rows")
	assert.NotContains(t, tbl.apart(InsertSettings(), 2), "min_insert_block_size_bytes")
	assert.NotContains(t, tbl.withInference(InsertSettings(), true), setting)
}

// TestParts: a call holds at most maxApart records and maxApartBytes, and a record over
// that is one of its own.
func TestParts(t *testing.T) {
	t.Parallel()
	const large = maxApartBytes
	sizes := []int{10, large, large + 1, 10, 10, large - 20, 1, 5 * large, 1}
	cut := func(sizes []int) (out [][]int) {
		all := make([]int, len(sizes))
		for i := range all {
			all[i] = i
		}
		for part := range parts(all, func(i int) int { return sizes[i] }) {
			out = append(out, part)
		}
		return out
	}
	assert.Equal(t, [][]int{{0}, {1}, {2}, {3, 4, 5}, {6}, {7}, {8}}, cut(sizes))
	assert.Equal(t, [][]int{{0}, {1}}, cut([]int{large + 1, 1}))
	assert.Empty(t, cut(nil))
	var counts []int
	for _, part := range cut(make([]int, 2*maxApart+1)) {
		counts = append(counts, len(part))
	}
	assert.Equal(t, []int{maxApart, maxApart, 1}, counts)
}

// TestMixedRecords: a record is read again only for a value of another type at the same
// declared path of another one.
func TestMixedRecords(t *testing.T) {
	t.Parallel()
	tbl := &Table{WireColumns: []string{"j"}, c: &compiled{source: newSourceColumns("26.8.1.1", []chtypes.Column{{Name: "j", Type: "JSON(a Dynamic, b.c Array(Dynamic), n Int64)"}})}}
	for _, tt := range []struct {
		values []string
		want   []int
	}{
		{[]string{`{"a":1,"x":1}`, `{"a":2,"x":"y"}`, `{"a":3,"x":1.5}`, `{"n":1.5}`, `{"a":null}`, `{}`}, nil},
		{[]string{`{"a":1}`, `{"a":2.0}`, `{"b":{"c":[1]}}`}, []int{0, 1}},
		{[]string{`{"a":"x"}`, `{"a":"2021-01-01"}`, `{"a":"y"}`, `{"n":1}`}, []int{0, 1, 2}},
		{[]string{`{"a":"2021-01-01"}`, `{"a":"2022-02-02"}`}, nil},
		{[]string{`{"b":{"c":[1,2]}}`, `{"b.c":[3]}`, `{"a":"x"}`}, nil},
		{[]string{`{"b":{"c":[1,2]}}`, `{"b.c":[3,"x"]}`, `{"a":"x"}`}, []int{0, 1}},
		{[]string{`{"b":{"c":[]}}`, `{"b":{"c":[1]}}`, `{"b":{"d":[1]}}`}, []int{0, 1}},
		{[]string{`{"a":{"k":1}}`, `{"a":{"k":2,"l":"x"}}`}, nil},
		{[]string{`{"a":{"k":1}}`, `{"a":{"k":"x"}}`, `{"a":{"l":1}}`}, []int{0, 1}},
		{[]string{`{"a":18446744073709551615}`, `{"n":1}`}, []int{0}},
		{[]string{`{"a":1}`, `{"a":inf}`, `{"n":1}`}, []int{0, 1, 2}}, // no JSON text
	} {
		own := make([]map[string]clientText, len(tt.values))
		for i, value := range tt.values {
			own[i] = map[string]clientText{"j": {text: []byte(value), json: true}}
		}
		var got []int
		for i, mixed := range tbl.mixedRecords(own, Batch{Rows: make([]RowVerdict, len(own))}) {
			if mixed {
				got = append(got, i)
			}
		}
		slices.Sort(got)
		assert.Equal(t, tt.want, got, tt.values)
	}
}
