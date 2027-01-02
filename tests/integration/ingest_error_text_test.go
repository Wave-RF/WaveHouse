//go:build integration

package tests

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// ownDefinition is a string constant of the table in each case of
// TestIngest_InsertErrorNamesTheColumnAndTheCode.
const ownDefinition = "constvalue"

// spanText is everything a span says about its failure: its status, and its
// events' and its own attributes.
func spanText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	fmt.Fprintln(&b, s.Name(), s.Status().Description)
	for _, kv := range s.Attributes() {
		fmt.Fprintln(&b, kv.Key, kv.Value.String())
	}
	for _, e := range s.Events() {
		fmt.Fprintln(&b, e.Name)
		for _, kv := range e.Attributes {
			fmt.Fprintln(&b, kv.Key, kv.Value.String())
		}
	}
	return b.String()
}

// TestIngest_InsertErrorNamesTheColumnAndTheCode: ClickHouse refuses one
// row of a batch, in the bulk INSERT and again in the row's own. The worker's
// log lines, spans and dead-letter header name the code, and the row and the
// column where ClickHouse does.
// It is not parallel: it captures the default logger and the global tracer.
func TestIngest_InsertErrorNamesTheColumnAndTheCode(t *testing.T) {
	for _, tt := range []struct {
		name           string
		columns, opts  string
		insert         []string
		good, bad      string // rows, %d the id
		bulk, isolated []string
	}{
		{
			name:    "partition expression",
			columns: "id UInt32, v String", opts: "PARTITION BY toDate(replaceOne(v, '" + ownDefinition + "', '')) ORDER BY id",
			insert: []string{"id", "v"},
			good:   `[%d,"2024-01-01"]`, bad: `[%d,"zz"]`,
			bulk:     []string{"Code: 38. DB::Exception: ClickHouse's message is withheld", "(CANNOT_PARSE_DATE)"},
			isolated: []string{"Code: 38. DB::Exception: ClickHouse's message is withheld", "(CANNOT_PARSE_DATE)"},
		},
		{
			name:    "check",
			columns: "id UInt32, v String, CONSTRAINT c CHECK v != 'zz' AND v != '" + ownDefinition + "'", opts: "ORDER BY id",
			insert: []string{"id", "v"},
			good:   `[%d,"ok"]`, bad: `[%d,"zz"]`,
			bulk:     []string{"Code: 469. DB::Exception: Constraint `c` is violated at row 3.", "(VIOLATED_CONSTRAINT)"},
			isolated: []string{"Code: 469. DB::Exception: Constraint `c` is violated at row 1.", "(VIOLATED_CONSTRAINT)"},
		},
		{
			name:    "cell ahead of a stored default",
			columns: "id UInt32, v UInt64, w String DEFAULT '" + ownDefinition + "'", opts: "ORDER BY id",
			insert: []string{"id", "v", "w"},
			good:   `[%d,7,"` + ownDefinition + `"]`, bad: `[%d,"zz","` + ownDefinition + `"]`,
			bulk:     []string{"Code: 27. DB::Exception: Cannot parse input: expected '\"': (while reading the value of key v): (at row 3).", "(CANNOT_PARSE_INPUT_ASSERTION_FAILED)"},
			isolated: []string{"Code: 27. DB::Exception: Cannot parse input: expected '\"': (while reading the value of key v): (at row 1).", "(CANNOT_PARSE_INPUT_ASSERTION_FAILED)"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			table := createTable(t, tt.columns, tt.opts)
			logs := logtest.Capture(t, slog.LevelDebug)
			rec := tracetest.NewSpanRecorder()
			prev := otel.GetTracerProvider()
			otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
			t.Cleanup(func() { otel.SetTracerProvider(prev) })
			w := startIsolationWorker(t)

			ids := idRange(1, 4)
			const bad = 3
			msgs := map[int]*testutil.MockMessage{}
			for _, id := range ids {
				row := tt.good
				if id == bad {
					row = tt.bad
				}
				data, err := json.Marshal(ingest.EventMessage{
					TableName:         table,
					ReceivedTimestamp: time.Now().UTC().Format(time.RFC3339Nano),
					Format:            ingest.FormatJSONCompactEachRow,
					Columns:           tt.insert,
					Row:               json.RawMessage(fmt.Sprintf(row, id)),
				})
				require.NoError(t, err)
				msgs[id] = &testutil.MockMessage{MsgTopic: mq.Topic{Tenant: tenant.Default, Table: table}, MsgData: data}
			}
			for _, id := range ids {
				w.deliver(msgs[id].Message())
			}
			requireSettled(t, msgs)
			assert.Equal(t, without(ids, bad), storedIDs(t, table), "every other row is stored, once")

			parked := w.queue.Published()
			require.Len(t, parked, 1, "exactly the refused row is parked")
			header := parked[0].Headers.Get("X-DLQ-Error")

			var bulkLog, isolatedLog string
			for line := range strings.Lines(logs.String()) {
				assert.NotContains(t, line, ownDefinition, "a log line")
				var entry struct{ Msg, Table, Error string }
				require.NoError(t, json.Unmarshal([]byte(line), &entry))
				switch {
				case entry.Table != table:
				case strings.HasPrefix(entry.Msg, "bulk insert failed"):
					bulkLog = entry.Error
				case strings.HasPrefix(entry.Msg, "isolated bad row"):
					isolatedLog = entry.Error
				}
			}

			// A span ends after its rows' acks.
			var inserts []string
			require.Eventually(t, func() bool {
				inserts = nil
				flushed := false
				for _, s := range rec.Ended() {
					flushed = flushed || s.Name() == "IngestWorker.Flush"
					if s.Name() == "clickhouse.insert" && s.Status().Description != "" {
						inserts = append(inserts, spanText(s))
					}
				}
				return flushed
			}, 10*time.Second, 20*time.Millisecond, "the flush's span ends")
			for _, s := range rec.Ended() {
				assert.NotContains(t, spanText(s), ownDefinition, "a span")
			}
			require.Len(t, inserts, 2, "the bulk INSERT's span and the refused row's")

			assert.NotContains(t, header, ownDefinition, "the dead-letter header")
			for _, want := range tt.bulk {
				assert.Contains(t, bulkLog, want)
				assert.Contains(t, inserts[0], want)
			}
			for _, want := range tt.isolated {
				assert.Contains(t, isolatedLog, want)
				assert.Contains(t, inserts[1], want)
				assert.Contains(t, header, want)
			}
		})
	}
}
