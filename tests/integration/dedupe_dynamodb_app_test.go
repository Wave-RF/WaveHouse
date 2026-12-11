//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/Wave-RF/WaveHouse/pkg/settings"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// dedupeCount sums p's samples of the dedupe worker's counter name that carry
// label (`result="duplicate"`), over whatever other labels they have.
func dedupeCount(t *testing.T, p *whProcess, name, label string) float64 {
	t.Helper()
	status, _, body, err := p.request(http.MethodGet, "/metrics", nil, "")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	sum := 0.0
	for line := range strings.Lines(body) {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, name+"{") || !strings.Contains(line, label) {
			continue
		}
		fields := strings.Fields(line)
		v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		require.NoError(t, err, line)
		sum += v
	}
	return sum
}

// TestDynamoDBDedupe_TwoInstancesShareSeenIDs runs two processes of the real
// binary the way two pods run — each its own data_dir, embedded queue and
// workers, so each has its own metrics — with dedupe.backend dynamodb over
// one table on dynamodb-local, and checks that every request is accepted,
// that an id ingested through either pod is dropped by the other's dedupe
// worker, so ClickHouse holds each id once, and that a record whose id
// another claim holds waits, counted as an in-flight retry, and is written
// once the claim is released.
func TestDynamoDBDedupe_TwoInstancesShareSeenIDs(t *testing.T) {
	t.Parallel()
	e := env(t)
	ctx := context.Background()

	chTable := createTable(t, "event_id String, n UInt32", "ORDER BY event_id")
	ddbTable := newDynamoTable()
	// The SDK's default chain, as in production; never the developer's files.
	none := filepath.Join(t.TempDir(), "none")

	boot := func(name string) *whProcess {
		t.Helper()
		files, err := tenantSettings(e.ch, testCHDatabase)
		require.NoError(t, err)
		var doc map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(files[settings.FileConfig], &doc))
		doc["dedupe"] = json.RawMessage(`{"enabled": true, "id_field": "event_id", "require_id": true, "tables": {}}`)
		files[settings.FileConfig], err = json.Marshal(doc)
		require.NoError(t, err)
		dir := filepath.Join(t.TempDir(), name)
		require.NoError(t, writeSettingsFiles(dir, files))

		return startProcess(t, name, map[string]string{
			"WH_SETTINGS_DIR":       dir,
			"WH_MQ_BACKEND":         "embedded",
			"WH_CACHE_BACKEND":      "local",
			"WH_COORD_BACKEND":      "local",
			"WH_PROMETHEUS_ENABLED": "true", // the metrics path on server.port

			"WH_DEDUPE_BACKEND":           "dynamodb",
			"WH_DEDUPE_LEASE":             "7s",
			"WH_DEDUPE_DYNAMODB_TABLE":    ddbTable,
			"WH_DEDUPE_DYNAMODB_REGION":   "us-east-1",
			"WH_DEDUPE_DYNAMODB_ENDPOINT": e.dynamoEndpoint,
			// dynamodb-local under a parallel suite is slower than the real thing.
			"WH_DEDUPE_DYNAMODB_TIMEOUT":      "5s",
			"WH_DEDUPE_DYNAMODB_CREATE_TABLE": "true",

			"AWS_ACCESS_KEY_ID": "local", "AWS_SECRET_ACCESS_KEY": "local",
			"AWS_CONFIG_FILE": none, "AWS_SHARED_CREDENTIALS_FILE": none, "AWS_EC2_METADATA_DISABLED": "true",
		})
	}
	// Both create the table: the second finds it and leaves it as it is.
	podA, podB := boot("pod-a"), boot("pod-b")
	podA.awaitLive(t)
	podB.awaitLive(t)

	accepted := func(p *whProcess, id string, n int) {
		t.Helper()
		status, body := p.ingest(t, chTable, "application/json", fmt.Sprintf(`{"event_id": %q, "n": %d}`, id, n))
		require.Equal(t, http.StatusOK, status, body)
		require.JSONEq(t, `{"ok": true}`, body)
	}
	type row struct {
		ID string
		N  uint32
	}
	// read is the table's rows, or the error that cut the read short: rows
	// read before a stream error are not the table.
	read := func() ([]row, error) {
		rows, err := e.chConn.Query(ctx, fmt.Sprintf("SELECT event_id, n FROM %s ORDER BY event_id, n", chTable))
		if err != nil {
			return nil, err
		}
		defer func() { _ = rows.Close() }()
		var got []row
		for rows.Next() {
			var r row
			if err := rows.Scan(&r.ID, &r.N); err != nil {
				return nil, err
			}
			got = append(got, r)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return got, nil
	}
	written := func(want ...row) {
		t.Helper()
		var got []row
		var err error
		if !assert.Eventually(t, func() bool {
			got, err = read()
			return err == nil && assert.ObjectsAreEqual(want, got)
		}, 30*time.Second, 200*time.Millisecond) {
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	}
	duplicates := func(p *whProcess) float64 {
		t.Helper()
		return dedupeCount(t, p, "wavehouse_dedupe_records_total", `result="duplicate"`)
	}
	inFlight := func(p *whProcess) float64 {
		t.Helper()
		return dedupeCount(t, p, "wavehouse_dedupe_retries_total", `reason="in_flight"`)
	}
	// dropped waits until p's dedupe worker has dropped more than before
	// records as duplicates.
	dropped := func(p *whProcess, before float64) {
		t.Helper()
		require.Eventually(t, func() bool { return duplicates(p) > before }, 30*time.Second, 200*time.Millisecond,
			"%s's dedupe worker never dropped a duplicate", p.name)
	}

	// Every request is accepted: the id is checked after it has answered.
	// An id written through one pod is dropped by the other's dedupe worker.
	accepted(podA, "e1", 1)
	written(row{"e1", 1})
	accepted(podB, "e1", 2)
	accepted(podB, "e2", 3)
	written(row{"e1", 1}, row{"e2", 3})
	dropped(podB, 0)
	accepted(podA, "e2", 4)
	accepted(podA, "e1", 5)
	// Both repeats: a stage is worked in order, and from here pod A's worker
	// has nothing left that could wait on a claim of pod B's.
	require.Eventually(t, func() bool { return duplicates(podA) >= 2 }, 30*time.Second, 200*time.Millisecond,
		"pod A's dedupe worker never dropped its two repeats")

	// A claim another process holds keeps the record waiting on its pod's
	// dedupe stage, and no request fails for it. Once the claim is released
	// the record is written; committed instead, it would have been dropped.
	peer := openDynamo(t, dynamoClient(t, ddbTable, dedupe.DynamoConfig{}), tenant.Default)
	claims, err := peer.Reserve(ctx, []dedupe.Key{{Table: chTable, ID: "e3"}}, time.Minute)
	require.NoError(t, err)
	require.Equal(t, dedupe.Claimed, claims[0].Status)
	waiting := inFlight(podA)
	accepted(podA, "e3", 6)
	// Pod A's worker has met the claim, so the two rows below are those of a
	// record held back, not of one it has yet to reach.
	require.Eventually(t, func() bool { return inFlight(podA) > waiting }, 30*time.Second, 200*time.Millisecond,
		"pod A's dedupe worker never found e3's id in flight")
	held, err := read()
	require.NoError(t, err)
	require.Equal(t, []row{{"e1", 1}, {"e2", 3}}, held, "written while its id was in flight, or a duplicate was")
	require.NoError(t, peer.Release(ctx, claims))
	written(row{"e1", 1}, row{"e2", 3}, row{"e3", 6})

	// Each worker has checked its repeat and dropped it before the rows are
	// read: each id once, from the request that brought it first.
	droppedA, droppedB := duplicates(podA), duplicates(podB)
	accepted(podB, "e3", 7)
	accepted(podA, "e3", 8)
	dropped(podA, droppedA)
	dropped(podB, droppedB)
	final, err := read()
	require.NoError(t, err)
	assert.Equal(t, []row{{"e1", 1}, {"e2", 3}, {"e3", 6}}, final, "a duplicate was written")
}
