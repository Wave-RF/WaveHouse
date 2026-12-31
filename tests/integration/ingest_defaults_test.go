//go:build integration

package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIngest_DrawnDefaultsAreStoredAsStreamed: a DEFAULT that reads the clock or draws a
// value gives a record one value, which the stream shows and the table holds, whether
// the record leaves the column out or sends null for it. That holds for a row that the
// first INSERT stores, for one that ClickHouse refused with its batch and stored alone,
// and for one that waited while the table took no rows.
func TestIngest_DrawnDefaultsAreStoredAsStreamed(t *testing.T) {
	e := env(t)
	drawn := []struct{ name, typ, def string }{
		{"at", "DateTime64(9)", "now64(9)"},
		{"uid", "UUID", "generateUUIDv4()"},
		{"n", "UInt64", "rand64()"},
		{"f", "Float64", "rand64() / 7"},
		{"s", "String", "toString(generateUUIDv4())"},
		{"d", "Dynamic", "toString(generateUUIDv4())"},
		{"a", "Array(Dynamic)", "[toString(generateUUIDv4()), toUnixTimestamp64Milli(now64(3))]"},
		{"m", "Map(String, Float64)", "map('k', rand64() / 7)"},
		{"js", "JSON", `concat('{"id":"', toString(generateUUIDv4()), '","ms":', toString(toUnixTimestamp64Milli(now64(3))), '}')`},
		{"jt", "JSON(ms UInt64)", `concat('{"ms":', toString(rand64()), ',"x":[', toString(rand()), ']}')`},
	}
	// Two records with other elements in j.a are refused together and stored alone.
	columns := "id UInt32, j JSON, c Int32 MATERIALIZED intDiv(10, NOT (dynamicType(j.a) = 'Array(Dynamic)' AND toString(j.a) LIKE '[true%'))"
	nulls := ""
	for _, c := range drawn {
		columns += fmt.Sprintf(", %s %s DEFAULT %s", c.name, c.typ, c.def)
		nulls += fmt.Sprintf(`,"%s":null`, c.name)
	}
	type sent struct{ id, contentType, body string }
	records := []sent{
		{"1", "application/json", `{"id":1,"j":{"a":[1,"a"]}}`},
		{"2", "application/json", `{"id":2,"j":{"a":[true,"x"]}}`},
		{"3", "application/json", `{"id":3,"j":{"a":[1,"a"]}` + nulls + `}`},
		{"4", "application/json", `{"id":4,"j":{"a":[true,"x"]}` + nulls + `}`},
		{"5", "text/csv; header=present", "id\n5\n"},
	}
	for _, tt := range []struct {
		name    string
		records []sent
		blocked bool // the table takes no rows at first
	}{
		{"the first INSERT", records[:1], false},
		{"the first INSERT of nulls", records[2:3], false},
		{"the first INSERT from CSV", records[4:], false},
		{"refused together", records[:4], false},
		{"after a table that took no rows", records, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			table := createTable(t, columns, "ORDER BY id")
			stored := func(id string) string {
				q := url.Values{"database": {testCHDatabase}, "date_time_output_format": {"iso"}, "output_format_json_escape_forward_slashes": {"0"}}
				q.Set("query", fmt.Sprintf("SELECT * FROM %s WHERE id = %s FORMAT JSONCompactEachRow", table, id))
				var line bytes.Buffer // without the spaces between its cells
				if out := rowFilterCH(t, http.MethodGet, q, nil); len(out) > 0 {
					require.NoError(t, json.Compact(&line, out))
				}
				return line.String()
			}
			if tt.blocked {
				require.NoError(t, e.chConn.Exec(t.Context(), "INSERT INTO "+table+" (id, j) VALUES (100, '{}')"))
				require.NoError(t, e.chConn.Exec(t.Context(), "ALTER TABLE "+table+" MODIFY SETTING parts_to_throw_insert = 1"))
			}
			frames, _ := openSSE(t, e.baseURL, "table="+url.QueryEscape(table), nil)
			resumePointOf(t, frames)
			for _, r := range tt.records {
				resp, err := httpPost(t.Context(), e.baseURL+"/v1/ingest?table="+url.QueryEscape(table), r.contentType, strings.NewReader(r.body))
				require.NoError(t, err)
				_ = resp.Body.Close()
				require.Equal(t, http.StatusOK, resp.StatusCode, r.body)
			}
			if tt.blocked {
				assert.Never(t, func() bool { return stored("1") != "" }, 8*time.Second, time.Second, "the table takes no rows")
				require.NoError(t, e.chConn.Exec(t.Context(), "ALTER TABLE "+table+" RESET SETTING parts_to_throw_insert"))
			}
			for _, r := range tt.records {
				frame, _ := awaitFrame(t, frames, `"row":[`+r.id+`,`)
				var event struct {
					Row json.RawMessage `json:"row"`
				}
				require.NoError(t, json.Unmarshal([]byte(frame.data), &event))
				require.Eventually(t, func() bool { return stored(r.id) != "" }, 90*time.Second, 250*time.Millisecond, "%s is never stored", r.body)
				assert.Equal(t, string(event.Row), stored(r.id), "%s: the table holds another value than the stream showed", r.body)
			}
			eventuallyRows(t, table, "id < 100", uint64(len(tt.records)))
		})
	}
}
