package typelayer

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestReadRows_HashesOfTheLineRead: a row keeps the hashes of the line that was read last,
// and none where that read has none.
func TestReadRows_HashesOfTheLineRead(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "v", Type: "Dynamic", Position: 1}}})
	tbl, err := eng.Table(tenant.Default, "src")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	c, err := newCursor(FormatJSONEachRow, IngestOptions{}, nil)
	require.NoError(t, err)
	cmp := &typeComparison{table: tbl, columns: []string{"v"}, stores: map[int]hashedRow{}}
	rows := []*insertRow{{at: 3, alone: true}, {at: 5, alone: true}}
	for _, tt := range []struct {
		lines [2]string
		keeps int
	}{{[2]string{`[[1,2.5]]`, `[[1,"x"]]`}, 2}, {[2]string{`[[1,true]]`, `[[1,`}, 0}, {[2]string{`[[1,2.5]]`, `[7]`}, 2}} {
		rows[0].line, rows[1].line = []byte(tt.lines[0]), []byte(tt.lines[1])
		for i, read := range tbl.readRows(c, rows, nil, cmp) {
			assert.Equal(t, strings.HasSuffix(tt.lines[i], "]"), read.Line != nil, tt.lines[i])
		}
		assert.Len(t, cmp.stores, tt.keeps)
		for _, row := range rows {
			if kept, ok := cmp.stores[row.at]; ok {
				assert.Equal(t, string(row.line), string(kept.line))
			}
		}
	}
}

// TestColumnsEnd: the end of a definition's list of columns, whatever its texts hold.
func TestColumnsEnd(t *testing.T) {
	t.Parallel()
	for _, stmt := range []string{
		"CREATE TABLE d.t (`a` UInt8|) ENGINE = MergeTree ORDER BY (a)",
		"CREATE TABLE d.`t (` (`a )` Map(String, UInt8) COMMENT 'it\\'s )', `b` Tuple(c Array(UInt8)) DEFAULT (tuple([1]))|)",
		"CREATE TABLE d.t (a String DEFAULT 'x''(' /* ) */, b UInt8 -- )\n|) ENGINE = Memory",
		"CREATE TABLE d.t AS d.u",
	} {
		want := strings.IndexByte(stmt, '|')
		assert.Equal(t, want, columnsEnd(strings.Replace(stmt, "|", "", 1)), "%s", stmt)
	}
}
