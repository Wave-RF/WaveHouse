//go:build integration

package tests

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIngest_LeadingWhitespace: a body is empty only where it holds nothing but whitespace.
// Any other one is taken or refused as an INSERT of it, however much comes first.
func TestIngest_LeadingWhitespace(t *testing.T) {
	const columns = "id UInt32, s String"
	table, direct := createTable(t, columns, "ORDER BY id"), createTable(t, columns, "ORDER BY id")
	require.NoError(t, env(t).registry.Refresh(t.Context()))
	insert := func(format, body string) bool {
		query := url.Values{"query": {"INSERT INTO " + direct + " FORMAT " + format}, "input_format_skip_unknown_fields": {"0"}} // as ingest does
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, env(t).chHTTPURL+"?"+query.Encode(), strings.NewReader(body))
		require.NoError(t, err)
		req.SetBasicAuth(testCHUser, testCHPassword)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		return resp.StatusCode == http.StatusOK
	}

	id, stored := 0, uint64(0)
	for _, tt := range []struct{ contentType, format, header, record string }{
		{"text/csv", "CSV", "", "%d,a b"},
		{"text/csv", "CSV", "id,s\n", "%d,a b"},
		{"text/csv", "CSV", "s,id\n", "a b,%d"},
		{"text/csv; header=present", "CSVWithNames", "id,s\n", "%d,a b"},
		{"text/tab-separated-values", "TSV", "", "%d\ta b"},
		{"text/tab-separated-values", "TSV", "id\ts\n", "%d\ta b"},
		{"text/tab-separated-values; header=present", "TSVWithNames", "id\ts\n", "%d\ta b"},
		{"application/x-ndjson", "JSONEachRow", "", `{"id":%d,"s":"a b"}`},
		{"application/json", "JSONEachRow", "", `[{"id":%d,"s":"a b"}]`},
	} {
		for _, space := range []string{" ", "\n"} {
			for _, size := range []int{1, 511, 512, 513, 1 << 20} {
				id++
				blank := strings.Repeat(space, size)
				name := fmt.Sprintf("%s, %q, %d of %q", tt.contentType, tt.header, size, space)
				status, answer := postIngest(t, table, tt.contentType, blank, "")
				assert.Equal(t, http.StatusBadRequest, status, name)
				assert.Regexp(t, "^empty .*body$", answer["error"], name)

				body := blank + tt.header + fmt.Sprintf(tt.record, id) + "\n"
				status, answer = postIngest(t, table, tt.contentType, body, "")
				if insert(tt.format, body) {
					stored++
					assert.Equal(t, http.StatusOK, status, "%s: %.200v", name, answer)
				} else {
					assert.Equal(t, http.StatusBadRequest, status, name)
					assert.Equal(t, "clickhouse.rejected", answer["code"], name)
				}
			}
		}
	}
	require.NotZero(t, stored)
	eventuallyRows(t, table, "1", stored)
	rows := func(table string) string {
		return string(rowFilterCH(t, http.MethodPost, nil, strings.NewReader("SELECT * FROM "+table+" ORDER BY id FORMAT JSONCompactEachRow")))
	}
	assert.Equal(t, rows(direct), rows(table))
}
