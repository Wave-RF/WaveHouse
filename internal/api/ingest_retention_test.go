package api

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	model "github.com/Wave-RF/WaveHouse/pkg/settings"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// A finite retention must outlast the queue's duplicate window, or an id
// re-sent after it expires is claimed again and then dropped by the queue as
// a copy of the first publish.
func TestIngest_MinDedupeRetentionCoversTheDuplicateWindow(t *testing.T) {
	t.Parallel()
	assert.GreaterOrEqual(t, model.MinDedupeRetention, mq.EmbeddedDuplicateWindow)
}

// dedupeConfig is fullConfig with dedupe switched on and the given dedupe
// block's retention settings.
func dedupeConfig(retention, tables string) string {
	return strings.Replace(fullConfig(100),
		`"dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}`,
		`"dedupe": {"enabled": true, "id_field": "event_id", "require_id": false, "retention": "`+retention+`", "tables": `+tables+`}`, 1)
}

// Each keyed record is staged with its table's effective dedupe settings from
// the adopted document, and a reload changes them for the next request: the
// retention is read per record, like id_field, and rides the record to the
// dedupe worker in its header.
func TestIngest_Dedup_StagesWithTheAdoptedRetention(t *testing.T) {
	t.Parallel()
	dir := writeSettingsFixture(t, dedupeConfig("720h", `{"users": {"retention": "0"}}`))
	tenants, findings := settings.Open(dir)
	require.NotNil(t, tenants, "findings: %v", findings)
	store, _ := tenants.For(tenant.Default)

	reg := testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{
		{Name: "clicks", Columns: []discovery.Column{{Name: "event_id", Type: "String"}}},
		{Name: "users", Columns: []discovery.Column{{Name: "event_id", Type: "String"}}},
	})
	pub := &testutil.MockPublisher{}
	stage := &testutil.MockPublisher{}
	h := newTestIngestHandler(t, reg, pub)
	h.Dedupe = stage
	h.DedupeSettings = (*settings.Store).DedupeFor
	// staged ingests one record and returns the headers it was staged with.
	staged := func(table, id string) mq.Headers {
		t.Helper()
		w := httptest.NewRecorder()
		req := ingestRequest(t, table, map[string]any{"event_id": id})
		h.Handle(w, req.WithContext(WithStore(req.Context(), store)))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		msg := stage.LastMessage()
		require.NotNil(t, msg)
		require.Equal(t, mq.Topic{Tenant: tenant.Default, Table: table}, msg.Topic)
		return msg.Headers
	}
	headers := func(id, retention string) mq.Headers {
		d, err := time.ParseDuration(retention)
		require.NoError(t, err)
		return stageHeaders(id, d)
	}

	assert.Equal(t, headers("e1", "720h0m0s"), staged("clicks", "e1"))
	assert.Equal(t, headers("e1", "0s"), staged("users", "e1"), "the table keeps ids forever")

	require.NoError(t, os.WriteFile(filepath.Join(dir, model.FileConfig), []byte(dedupeConfig("24h", `{}`)), 0o600))
	_, adopted := tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, headers("e2", "24h0m0s"), staged("clicks", "e2"))
	assert.Equal(t, headers("e2", "24h0m0s"), staged("users", "e2"), "the override is gone")
	assert.Len(t, stage.Published(), 4)
	assert.Empty(t, pub.Published(), "a keyed record goes to the stage only")
}

// A reload that lands mid-window does not change a record already prepared:
// every record is staged with the retention of the snapshot it was read
// under.
func TestIngest_Dedup_ReloadMidWindowKeepsEachRetention(t *testing.T) {
	t.Parallel()
	stage := &testutil.MockPublisher{}
	h := newTestIngestHandler(t, testRegistry(t), &testutil.MockPublisher{})
	h.Dedupe = stage
	var calls atomic.Int32
	h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
		// One call per record: the first two are prepared under the first snapshot.
		if calls.Add(1) <= 2 {
			return settings.Dedupe{Enabled: true, IDField: "event_id", Retention: time.Hour}
		}
		return settings.Dedupe{Enabled: true, IDField: "event_id", Retention: 2 * time.Hour}
	}

	w := httptest.NewRecorder()
	h.Handle(w, withTenant(ndjsonRequest(t, "clicks",
		`{"page": "/", "event_id": "a"}`, `{"page": "/", "event_id": "b"}`, `{"page": "/", "event_id": "c"}`)))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{"a", "b", "c"}, stagedIDs(stage))
	var retentions []string
	for _, msg := range stage.Published() {
		retentions = append(retentions, msg.Headers.Get(ingest.DedupeRetentionHeader))
	}
	assert.Equal(t, []string{"1h0m0s", "1h0m0s", "2h0m0s"}, retentions)
}
