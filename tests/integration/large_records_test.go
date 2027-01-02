//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/config"
	"github.com/Wave-RF/WaveHouse/internal/mq/natstest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// TestNATSBackend_LargeRecords: with ingest streams that take 64 KiB, less than the
// dedupe stream and the server do, a record answered 200 is stored with the values and
// types it was sent with, and one too large for them is answered 413, with dedupe on
// and off.
func TestNATSBackend_LargeRecords(t *testing.T) {
	t.Parallel()
	e := env(t)
	ctx := context.Background()
	natsURL := startNATS(t)
	op, err := natstest.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(op.Close)
	require.NoError(t, op.ApplyShipped(ctx))
	const limit, room = 64 << 10, 62 << 10 // the rest is for a message's headers
	for p := range 4 {
		name, err := op.JetStream().StreamNameBySubject(ctx, fmt.Sprintf("wh.ingest.%d.x", p))
		require.NoError(t, err)
		s, err := op.JetStream().Stream(ctx, name)
		require.NoError(t, err)
		cfg := s.CachedInfo().Config
		cfg.MaxMsgSize = limit
		_, err = op.JetStream().UpdateStream(ctx, cfg)
		require.NoError(t, err)
	}

	root := t.TempDir()
	tenants := map[tenant.ID]string{"plain": "it_large_plain", "deduped": "it_large_deduped"}
	for id, db := range tenants {
		require.NoError(t, e.chConn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+db))
		t.Cleanup(func() { _ = e.chConn.Exec(context.Background(), "DROP DATABASE IF EXISTS "+db) })
		require.NoError(t, e.chConn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s.readings (id String, v Variant(UInt64, Float64), pad Dynamic, j JSON, note String) ENGINE = MergeTree() ORDER BY id", db)))
		files, err := tenantSettings(e.ch, db)
		require.NoError(t, err)
		if id == "deduped" {
			var cfg map[string]any
			require.NoError(t, json.Unmarshal(files["config.json"], &cfg))
			cfg["dedupe"] = map[string]any{"enabled": true, "id_field": "id", "require_id": false, "retention": "0", "tables": map[string]any{}}
			files["config.json"] = mustJSON(cfg)
		}
		require.NoError(t, writeSettingsFiles(filepath.Join(root, id.String()), files))
	}
	p := bootNATSProcess(t, natsURL, root, config.AllRoles()...)

	floats := "[20.0" + strings.Repeat(",20.0", 8999) + "]"
	records := map[string]string{
		"small":  `"v":20.0,"pad":1.0,"j":{"a.b":1.0}`,
		"floats": `"v":20.0,"pad":` + floats,
		"dot":    `"v":20.0,"j":{"a.b":1.0},"note":"` + strings.Repeat("x", room-1<<10) + `"`,
		"twice":  `"v":20.0,"pad":[` + strings.Repeat("7,", 15000) + `1.0]`,
	}
	// Every size about the room, in steps of less than the event's own.
	for n := 0; n < 1<<10; n += 32 {
		records[fmt.Sprintf("edge%d", n)] = `"v":20.0,"note":"` + strings.Repeat("x", room+512-n) + `"`
	}
	records["over"] = `"note":"` + strings.Repeat("x", 125<<10) + `"`

	for id, db := range tenants {
		headers := map[string]string{tenant.Header: id.String(), "Content-Type": "application/json"}
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			status, body := p.do(t, http.MethodPost, "/v1/ingest?table=readings", headers, `{"id":"first"}`)
			assert.Equal(c, http.StatusOK, status, "%s: %s", id, body)
		}, 30*time.Second, 200*time.Millisecond)

		stored, refused := map[string]bool{"first": true}, 0
		for name, record := range records {
			status, body := p.do(t, http.MethodPost, "/v1/ingest?table=readings", headers, `{"id":"`+name+`",`+record+`}`)
			if status == http.StatusOK {
				stored[name] = true
				continue
			}
			refused++
			assert.Equal(t, http.StatusRequestEntityTooLarge, status, "%s %s: %s", id, name, body)
			assert.Contains(t, body, "the record is too large: it takes ")
			assert.True(t, name == "over" || strings.HasPrefix(name, "edge"), "%s %s: %s", id, name, body)
		}
		assert.False(t, stored["over"], id)
		assert.Greater(t, len(stored), 5+4, "%s: some at the edge fit", id)
		assert.Greater(t, refused, 1+4, "%s: and some do not", id)

		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var ids []string
			assert.NoError(c, e.chConn.QueryRow(ctx, "SELECT groupArray(DISTINCT id) FROM "+db+".readings").Scan(&ids))
			assert.Len(c, ids, len(stored))
		}, time.Minute, 500*time.Millisecond, "%s: a record answered 200 was not stored", id)
		rows, err := e.chConn.Query(ctx, "SELECT id, toString(variantType(v)), dynamicType(pad), toString(JSONAllPathsWithTypes(j)) FROM "+db+".readings")
		require.NoError(t, err)
		for rows.Next() {
			var name, v, pad, j string
			require.NoError(t, rows.Scan(&name, &v, &pad, &j))
			assert.True(t, stored[name], "%s: %s", id, name)
			if name == "first" {
				continue
			}
			assert.Equal(t, "Float64", v, "%s %s", id, name)
			switch name {
			case "small":
				assert.Equal(t, "Float64 {'a.b':'Float64'}", pad+" "+j, id)
			case "dot":
				assert.Equal(t, "{'a.b':'Float64'}", j, id)
			case "floats", "twice":
				assert.Contains(t, pad, "Float64", "%s %s", id, name)
			}
		}
		require.NoError(t, rows.Err())
	}
}
