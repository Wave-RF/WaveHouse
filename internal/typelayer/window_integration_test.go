//go:build integration

package typelayer

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestIngest_WindowsAcceptABigMapBody: a body over 10 MiB on a Map table,
// which library builds before 20261105.095805 declined in one call
// (ClickHouse's parallel-parsing cut), is accepted record for record in
// default windows.
func TestIngest_WindowsAcceptABigMapBody(t *testing.T) {
	eng := testEngine(t, mapTable())
	tbl, err := eng.Table(tenant.Default, "maps")
	require.NoError(t, err)
	defer tbl.Release()
	line := `{"n":1,"m":{"k":` + strconv.Itoa(1) + `,"padding_key_to_make_records_longer":12345}}` + "\n"
	n := (15 << 20) / len(line)
	b, err := tbl.IngestWith(FormatJSONEachRow, IngestOptions{}, []byte(strings.Repeat(line, n)))
	require.NoError(t, err)
	require.Empty(t, b.Declined)
	require.Nil(t, b.Refused)
	require.Len(t, b.Rows, n)
	for i, r := range b.Rows {
		if !r.Accepted {
			t.Fatalf("record %d: %s", i+1, r.Message)
		}
	}
}

// TestIngest_WindowsAnswerAsOneCall: whatever the window size, a body gets
// the answer one call over it gives: the same verdicts and exported lines in
// the same order, or the same refusal numbered from the body's first record.
func TestIngest_WindowsAnswerAsOneCall(t *testing.T) {
	t.Parallel()
	eng := testEngine(t, windowTable())
	tbl, err := eng.Table(tenant.Default, "win")
	require.NoError(t, err)
	t.Cleanup(tbl.Release)
	now := time.Date(2026, 3, 4, 5, 6, 7, 123456789, time.UTC)
	for _, c := range windowBodies() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			var want string
			for i, lim := range windowSizes {
				b, err := tbl.IngestWith(c.format, IngestOptions{StrictPositional: c.strict, Now: now, Window: lim}, []byte(c.body))
				require.NoError(t, err)
				if i == 0 {
					want = answer(b)
					continue
				}
				assert.Equal(t, want, answer(b), "window %+v", lim)
			}
			t.Log(want)
		})
	}
}
