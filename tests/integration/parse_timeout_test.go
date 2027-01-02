//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/config"
)

// TestIngest_ParseTimeLimitIsWired drives the boot config's
// ingest.parse_timeout through app.New to the handler: a process whose limit
// is 1ns refuses a body longer than one parse window with 422 once its first
// window is read, and none of it is stored, while the shared process, at the one-minute
// default, accepts the same body. A tenant's own value cannot go under 1s; the boot
// default can.
func TestIngest_ParseTimeLimitIsWired(t *testing.T) {
	e := env(t)
	ctx := context.Background()
	table := createTable(t, "id UInt32", "ORDER BY id")
	var b strings.Builder
	for i := range 5000 { // more than one window (4,096 records)
		fmt.Fprintf(&b, "{\"id\":%d}\n", i)
	}
	body := b.String()

	post := func(baseURL, body string) (int, string, string) {
		resp, err := httpPost(ctx, baseURL+"/v1/ingest?table="+url.QueryEscape(table), "application/x-ndjson", strings.NewReader(body))
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, resp.Header.Get("Retry-After"), string(raw)
	}

	settingsDir, err := writeTestSettings(e.ch)
	require.NoError(t, err)
	t.Cleanup(func() { removeTestSettings(settingsDir) })
	baseURL := bootApp(t, settingsDir, config.Ingest{ParseTimeout: time.Nanosecond, MaxParseTimeout: time.Minute})

	status, retryAfter, raw := post(baseURL, body)
	require.Equal(t, http.StatusUnprocessableEntity, status, raw)
	assert.Empty(t, retryAfter, "a retry would take as long")
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(raw), &got))
	assert.Equal(t, "ingest validation took longer than the time limit (0.000000001s), set by ingest.parse_timeout", got["error"])

	// A later record of the same process is the only one in the table, and the refused body
	// can be sent again where the limit allows it.
	status, _, raw = post(baseURL, `{"id":5000}`)
	require.Equal(t, http.StatusOK, status, raw)
	eventuallyRows(t, table, "id = 5000", 1)
	eventuallyRows(t, table, "1", 1)
	status, _, raw = post(e.baseURL, body)
	require.Equal(t, http.StatusOK, status, "the body is valid under the default limit: %s", raw)
	eventuallyRows(t, table, "1", 5001)
}
