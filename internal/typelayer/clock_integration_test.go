//go:build integration

package typelayer

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
)

// clockTexts are client texts for a time: days with their year and without, each alone
// and before what can follow it, digits of a year and words that say nothing among it.
func clockTexts() (texts []string) {
	for _, day := range []string{
		"2026-12-25", "2026/12/25", "2026.12.25", `2026\/12\/25`, "2026-1-5", "25/12/2026", "25-12-2026", "25.12.2026", `25\/12\/2026`, "12/25/2026", "25/12/26", "12/25/26", "26-12-25", "5/1/26",
		"25 Dec 2026", "5 january 2026", "Dec 25, 2026", "Dec 25 2026", "DEC 5, 2026", "Fri, 25 Dec 2026", "Friday 25 Dec 2026", "Fri Dec 25 2026",
		"Dec 25", "Dec", "25 Dec-2026", "1 Dec 99", "Dec 1, 01",
	} {
		for _, rest := range []string{"", " 08:00:00", "T08:00:00Z", " 8:00 PM", ", 08:00", " 08:00:00.2025", " 08:00:00.2026", " 08:00:00+2026", " 08:00:00 2026", " 2026", " 20:26", " 0800", " Dec 25 2026", "ZZ", " 08:00:00ZZ", " 08:00:00Z Z", "T08:00:00+02:00Z"} {
			texts = append(texts, day+rest)
		}
	}
	for _, day := range []string{
		"25 Dec", "December 5", "Fri, 25 Dec", "Fri Dec 25", "12/25", "25/12", "25.12", "12-25", "2512", "08:00:00.2026",
		"Fri, 25 Dec-2026", "Dec-25-2026", "25-Dec-2026", "25-Dec 2026", "Dec 25-2026", "25 Dec/2026", "25Dec2026", "Dec2026", "2026 Dec 25", "2026-Dec-25", "2026", "2026-12", "12/2026", "20261225",
		"08:00:00", "8:00", "23:59:59", "8:00 PM", "Fri", "now", "1798185600", "2026-12-25T", "0000-00-00",
		"0000-12-25", "25/12/0000", "25 Dec 0000", "Dec 25, 0000", "2026-00-25", "2026-12-00", "2026-00-00", "00/12/2026", "25/00/2026", "00/00/2026", "25/12/00", "00/00/00", "00 Dec 2026", "Dec 00, 2026", "0026-12-25", "0800-12-25", "3026-12-25", "9999-12-25",
		"01 Dec 69", "1/31/0000", "13 jan 0000", "1 Dec 00,", "1 Dec 01,", "13 Dec 69,", "25 Dec 70,", "31 jan 70,", "Dec 00, 00,", "Dec 1, 00,", "Dec 0, 00", "Dec 13, 00", "Dec 13, 99",
		"Fri, 00 jan 01", "Fri, 1 Dec 0000", "Fri, 1 Dec 01,", "Fri, 1 Dec 70,", "Fri, 1 jan 99,", "Fri, 13 Dec 0000", "Fri, 13 jan 69,", "Fri, 13 jan 99", "Fri, 25 Dec 01,", "jan 0, 00", "jan 00, 00", "jan 01, 69", "jan 01, 70", "jan 01, 99", "jan 1, 00", "jan 1, 99",
	} {
		texts = append(texts, day, day+" 08:00:00", day+" 08:00:00ZZ")
	}
	return texts
}

const undeclared = `{"b":"` // a path whose type ClickHouse infers

// clockCells are the places of a time in a column that declares a time type.
var clockCells = []struct{ typ, open, end string }{
	{"Variant(String, DateTime64(4))", `"`, `"`},
	{"Variant(String, Date)", `"`, `"`},
	{"Variant(String, Array(DateTime64(4)))", `["`, `"]`},
	{"JSON(a DateTime64(4))", `{"a":"`, `","a.b":2.0}`},
	{"JSON(a DateTime64(4))", undeclared, `"}`},
	{"Map(DateTime, Dynamic)", `{"`, `":2025}`},
	{"Map(DateTime, Map(" + "DateTime, Dynamic))", `{"2026-12-25 08:00:00":{"`, `":2.0}}`},
	{"Map(String, Variant(String, DateTime64(4)))", `{"k":"`, `"}`},
	{"Tuple(DateTime64(4), Dynamic)", `["`, `",2.0]`},
	{"Tuple(DateTime64(4), String, Dynamic)", `["`, `","12",2025]`},
	{"JSON(a Tuple(t DateTime64(4), code String, x Dynamic))", `{"a":["`, `","12",2.0]}`},
	{"Tuple(t DateTime64(4), x Dynamic)", `{"t":"`, `","x":2025}`},
}

type clockReading struct {
	Row    string // as exported
	Source string // the client's text the event carries
}

// TestWithTimes_TwoClocks: a time goes to the queue as exported, since the INSERT runs
// later than the reading and can read the client's text as another one. Every text is
// read by two processes of their own, one of 2026 and one of 2029.
func TestWithTimes_TwoClocks(t *testing.T) {
	const said = "read under this clock: "
	if os.Getenv("CLOCK_OFFSET") != "" {
		readings, err := json.Marshal(readClockTexts(t))
		require.NoError(t, err)
		fmt.Printf("\n%s%s\n", said, readings)
		return
	}
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("preloads a library, as Linux does")
	}
	testEngine(t) // skips where there is no library to read with
	clock := filepath.Join(t.TempDir(), "clock.so")
	built, err := exec.CommandContext(t.Context(), "cc", "-shared", "-fPIC", "-o", clock, "testdata/clock.c", "-ldl").CombinedOutput() //nolint:gosec // a file of ours, into the test's directory
	require.NoError(t, err, "%s", built)

	var clocks [2][][]clockReading
	for n, at := range []time.Time{time.Date(2026, 12, 24, 23, 59, 30, 0, time.UTC), time.Date(2029, 6, 15, 12, 0, 0, 0, time.UTC)} {
		run := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWithTimes_TwoClocks$") //nolint:gosec // this test itself
		run.Env = append(os.Environ(), "LD_PRELOAD="+clock, "CLOCK_OFFSET="+strconv.Itoa(int(time.Until(at).Seconds())))
		out, err := run.CombinedOutput()
		require.NoError(t, err, "%s", out)
		_, readings, _ := strings.Cut(string(out), said)
		require.NoError(t, json.NewDecoder(strings.NewReader(readings)).Decode(&clocks[n]))
	}
	texts, plain := clockTexts(), strings.NewReplacer(`\\/`, `/`, `\/`, `/`, `\"`, `"`)
	for c, cell := range clockCells {
		clocked := map[string]bool{}
		for i, text := range texts {
			a, b := clocks[0][c][i], clocks[1][c][i]
			if clocked[text] = a.Row != b.Row; clocked[text] {
				assert.False(t, a.Source != "" && a.Source == b.Source, "%s: %s is read as %s and as %s, and goes as the client's", cell.typ, text, a.Row, b.Row)
			}
			// Read as a time, it goes as exported; an array can be a String here, as its text.
			if sent := plain.Replace(`"` + text + `"`); cell.open != undeclared && !strings.Contains(plain.Replace(a.Row), sent) {
				assert.NotContains(t, plain.Replace(a.Source), sent, "%s: read as %s", cell.typ, a.Row)
			}
		}
		if cell.open == undeclared {
			continue // a String without its whole date
		}
		// The clocks differ where they must, for a day that looks like one with its year too.
		for _, text := range []string{"Dec 25 08:00:00", "Dec 25 08:00:00.2025", "25 Dec-2026", "1 Dec 99 08:00:00ZZ"} {
			if cell.typ != "Variant(String, Date)" {
				assert.True(t, clocked[text], "%s: %s", cell.typ, text)
			}
		}
	}
}

func readClockTexts(t *testing.T) (all [][]clockReading) {
	t.Helper()
	for _, cell := range clockCells {
		eng := testEngine(t, &discovery.TableSchema{Name: "src", Columns: []discovery.Column{{Name: "x", Type: cell.typ, Position: 1}}})
		var readings []clockReading
		for _, text := range clockTexts() {
			b := ingestSource(t, eng, RoleShape{}, `{"x":`+cell.open+text+cell.end+`}`)
			var r clockReading
			if b.Refused == nil && b.Declined == "" && b.Rows[0].Line != nil {
				r = clockReading{Row: string(b.Rows[0].Line), Source: string(b.Rows[0].Source["x"])}
			}
			readings = append(readings, r)
		}
		all = append(all, readings)
	}
	return all
}
