package api

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/internal/typelayer/typelayertest"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// sizedPublisher refuses an event over max bytes, as an operator's queue can.
type sizedPublisher struct {
	testutil.MockPublisher
	max     int
	refused int
	tried   []int // the sizes
}

func (p *sizedPublisher) Publish(ctx context.Context, topic mq.Topic, data []byte, opts ...mq.PublishOpt) error {
	p.tried = append(p.tried, len(data))
	if len(data) > p.max {
		p.refused++
		return mq.ErrTooLarge
	}
	return p.MockPublisher.Publish(ctx, topic, data, opts...)
}

// sourceHandler is a handler over one table whose v column types a value by
// its text.
func sourceHandler(t *testing.T, pub mq.Publisher) *IngestHandler {
	t.Helper()
	return newTestIngestHandler(t, testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{
		Name: "readings", Columns: []discovery.Column{
			{Name: "event_id", Type: "String"}, {Name: "v", Type: "Dynamic"}, {Name: "note", Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "''"},
		},
	}}), pub)
}

func envelopeOf(t *testing.T, msg testutil.PublishedMessage) ingest.EventMessage {
	t.Helper()
	var evt ingest.EventMessage
	require.NoError(t, json.Unmarshal(msg.Data, &evt))
	return evt
}

// TestIngest_EnvelopeCarriesTheSource: an envelope holds the sent number of a
// cell the INSERT would store changed, beside the row clients are shown, on the
// ingest queue and on the dedupe stage, and no field where nothing would change.
func TestIngest_EnvelopeCarriesTheSource(t *testing.T) {
	t.Parallel()
	body := []string{`{"event_id":"e1","v":20.0}`, `{"event_id":"e2","v":20.5}`, `{"event_id":"e3","v":"20.0"}`}
	for _, deduped := range []bool{false, true} {
		pub, stage := &testutil.MockPublisher{}, &testutil.MockPublisher{}
		h := sourceHandler(t, pub)
		to := pub
		if deduped {
			to, h.Dedupe = stage, stage
			h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
				return settings.Dedupe{Enabled: true, IDField: "event_id"}
			}
		}
		w := handle(h, ndjsonRequest(t, "readings", body...))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		published := to.Published()
		require.Len(t, published, len(body))

		evt := envelopeOf(t, published[0])
		assert.JSONEq(t, `["e1",20,""]`, string(evt.Row))
		assert.Equal(t, map[string]json.RawMessage{"v": json.RawMessage("20.0")}, evt.Source)
		for _, msg := range published[1:] {
			assert.NotContains(t, string(msg.Data), `"source"`)
		}
	}
}

// TestIngest_EnvelopeKeepsTheCellWhole: a cell that tries to end the envelope,
// the row or the line comes out of a decoded envelope as one cell of one line,
// byte for byte, text that is not valid UTF-8 included.
func TestIngest_EnvelopeKeepsTheCellWhole(t *testing.T) {
	t.Parallel()
	for _, cell := range []string{
		`["\"],[\"x\"]}",2.0,{"a":"]"}]`,
		`["\\",2.0,"\\\"","\u0022,\u005d,\u000a"]`,
		"[\"\xff\xfe\xc3\",2.0]",
		"[\"\xed\xa0\x80]\",2.0]",
		`["","columns","source",{"source":{"event_id":2.0}}]`,
	} {
		pub := &testutil.MockPublisher{}
		w := handle(sourceHandler(t, pub), rawIngestRequest(t, "readings", "application/json", `{"event_id":"e1","v":`+cell+`,"note":"n"}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		evt := envelopeOf(t, pub.Published()[0])
		require.Equal(t, cell, string(evt.Source["v"]))
		var cells []json.RawMessage
		require.NoError(t, json.Unmarshal(evt.Row, &cells))
		assert.Equal(t, `["e1",`+cell+`,"n"]`, string(evt.StoredRow(cells)))
	}
}

// TestIngest_CheckHoldsWhicheverRowIsStored: a worker that does not know an event's
// source stores the row without it. So a record whose number passes the role's check in
// only one of its two forms is refused, however large, and one that passes in both is
// stored as a row the check admits.
func TestIngest_CheckHoldsWhicheverRowIsStored(t *testing.T) {
	t.Parallel()
	claim := "{{ jwt.v }}"
	check := map[string]policy.Filter{"v": {In: &claim}}
	reg := testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{{
		Name: "readings", Columns: []discovery.Column{
			{Name: "event_id", Type: "String"}, {Name: "v", Type: "Variant(Float64, UInt64)"}, {Name: "w", Type: "Dynamic"}, {Name: "note", Type: "String"},
		},
	}})
	eng := typelayertest.TestEngine(t, reg.List()...)
	row := func(evt ingest.EventMessage) string {
		var cells []json.RawMessage
		require.NoError(t, json.Unmarshal(evt.Row, &cells))
		return string(evt.StoredRow(cells))
	}
	const envelope = `{"table_name":"readings","scope":"","received_timestamp":"2006-01-02T15:04:05.999999999Z","format":"JSONCompactEachRow","columns":["event_id","v","w","note"],"row":["e1",20.5,20.0,""]}`
	ways := []struct {
		name    string
		pad     int
		max     int
		deduped bool
		stored  func(data []byte) string // by the worker, of what was published
		source  bool
	}{
		{"with its source", 0, 1 << 20, false, func(data []byte) string {
			return row(envelopeOf(t, testutil.PublishedMessage{Data: data}))
		}, true},
		{"over the size that carries both texts", 768 << 10, 1 << 20, false, func(data []byte) string {
			return row(envelopeOf(t, testutil.PublishedMessage{Data: data}))
		}, true},
		{"refused by the queue for its size", 500, 500 + len(envelope), false, func(data []byte) string {
			return row(envelopeOf(t, testutil.PublishedMessage{Data: data}))
		}, true},
		{"read by a worker that does not know the field", 0, 1 << 20, false, func(data []byte) string {
			var evt struct{ Row json.RawMessage }
			require.NoError(t, json.Unmarshal(data, &evt))
			return string(evt.Row)
		}, false},
	}
	for _, way := range ways {
		for _, tt := range []struct {
			name, record string
			claim        []any
			admitted     bool
		}{
			{"only with its source", `"v":20.0`, []any{"20"}, false},
			{"in both", `"v":20.5,"w":20.0`, []any{"20.5"}, true},
		} {
			t.Run(way.name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()
				pub, stage := &sizedPublisher{max: way.max}, &testutil.MockPublisher{}
				h := NewIngestHandler(fixedRegistry(reg), pub)
				h.Types, h.Dedupe = eng, stage
				h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
					return settings.Dedupe{Enabled: way.deduped, IDField: "event_id"}
				}
				h.PolicySource = func(*settings.Store) *policy.Policy {
					return &policy.Policy{Tables: map[string]policy.TablePolicy{"readings": {"writer": {Insert: &policy.InsertPermissions{Check: check}}}}}
				}
				r := rawIngestRequest(t, "readings", "application/json", `{"event_id":"e1",`+tt.record+`,"note":"`+strings.Repeat("x", way.pad)+`"}`)
				w := handle(h, r.WithContext(auth.WithRole(auth.WithClaims(r.Context(), jwt.MapClaims{"v": tt.claim}), "writer")))
				published := slices.Concat(pub.Published(), stage.Published())
				if !tt.admitted {
					require.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
					assert.Empty(t, published)
					return
				}
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Len(t, published, 1)
				stored := way.stored(published[0].Data)
				assert.Equal(t, way.source, strings.Contains(stored, "20.0"), stored)

				tbl, err := eng.Table(tenant.Default, "readings")
				require.NoError(t, err)
				defer tbl.Release()
				view, err := tbl.ParseRow([]string{"event_id", "v", "w", "note"}, []byte(stored))
				require.NoError(t, err)
				defer view.Close()
				assert.True(t, view.Visible([]typelayer.Predicate{{Column: "v", Op: "in", Values: []string{"20.5"}}}), "the check admits the row that is stored")
			})
		}
	}
}
