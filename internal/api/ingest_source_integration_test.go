//go:build integration

package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestIngest_EdgesOfTheQueuesLimit: to the byte, an event has both texts of a cell while
// the queue takes that, then the judged one alone, and then the record is refused.
func TestIngest_EdgesOfTheQueuesLimit(t *testing.T) {
	t.Parallel()
	const limit = 8 << 10
	for _, deduped := range []bool{false, true} {
		t.Run(fmt.Sprintf("dedupe=%t", deduped), func(t *testing.T) {
			t.Parallel()
			outcomes, nearest := map[string]int{}, map[bool]int{true: limit, false: limit}
			h := sourceHandler(t, nil)
			for n := limit - 300; n < limit; n++ {
				pub := &sizedPublisher{max: limit}
				h.Publisher = pub
				if deduped {
					h.Dedupe, h.Publisher = pub, &sizedPublisher{}
					h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
						return settings.Dedupe{Enabled: true, IDField: "event_id"}
					}
				}
				note := strings.Repeat("x", n)
				w := handle(h, rawIngestRequest(t, "readings", "application/json", `{"event_id":"e","v":[20.0,"a"],"note":"`+note+`"}`))
				for _, size := range pub.tried {
					nearest[size <= limit] = min(nearest[size <= limit], max(size-limit, limit-size))
				}
				if w.Code != http.StatusOK {
					require.Equal(t, http.StatusRequestEntityTooLarge, w.Code, w.Body.String())
					require.Len(t, pub.tried, 2)
					assert.Greater(t, min(pub.tried[0], pub.tried[1]), limit)
					assert.Contains(t, w.Body.String(), fmt.Sprintf("it takes %d bytes in the message queue", pub.tried[1]))
					assert.Empty(t, pub.Published())
					outcomes["refused"]++
					continue
				}
				require.Len(t, pub.Published(), 1)
				evt := envelopeOf(t, pub.Published()[0])
				var cells []json.RawMessage
				require.NoError(t, json.Unmarshal(evt.Row, &cells))
				assert.Equal(t, `["e",[20.0,"a"],"`+note+`"]`, string(evt.StoredRow(cells)), "the text that was judged")
				if evt.Source != nil {
					assert.Len(t, pub.tried, 1)
					outcomes["both"]++
				} else {
					require.Len(t, pub.tried, 2)
					assert.Greater(t, pub.tried[0], limit, "both would not have fit")
					outcomes["once"]++
				}
			}
			for _, outcome := range []string{"both", "once", "refused"} {
				assert.GreaterOrEqual(t, outcomes[outcome], 10, "%s: %v", outcome, outcomes)
			}
			// The event's time can be some digits shorter.
			assert.LessOrEqual(t, nearest[true], 3, "just under the limit")
			assert.LessOrEqual(t, nearest[false], 3, "just over it")
		})
	}
}

// TestIngest_RecordTooLargeForTheQueue: whatever its size, a record is stored as it was
// judged or refused, whichever queue it is for, and the others of its body go on. An
// event has the text of a cell twice where the queue takes that, else once.
func TestIngest_RecordTooLargeForTheQueue(t *testing.T) {
	t.Parallel()
	const limit = 64 << 10
	pad := func(n int) string { return strings.Repeat("x", n) }
	tests := []struct {
		name, v, note string
		sent          bool
		source        bool // both texts
	}{
		{"small", `20.0`, "", true, true},
		{"fits only once", `20.0`, pad(limit - 188), true, false},
		{"fits not even once", `20.0`, pad(limit - 160), false, false},
		{"floats in an array", `[20.0` + strings.Repeat(`,20.0`, 8999) + `]`, "", true, false},
		{"a key with a dot", `{"a.b":1.0}`, pad(limit - 188), true, false},
		{"over the size that carries both", `20.0`, pad(768 << 10), false, false},
		{"text alone", `"` + pad(2*limit) + `"`, "", false, false},
	}
	for _, tt := range tests {
		for _, deduped := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/dedupe=%t", tt.name, deduped), func(t *testing.T) {
				t.Parallel()
				pub, stage := &sizedPublisher{max: limit}, &sizedPublisher{max: limit}
				h, to := sourceHandler(t, pub), pub
				if deduped {
					h.Dedupe, to = stage, stage
					h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
						return settings.Dedupe{Enabled: true, IDField: "event_id"}
					}
				}
				record := `{"event_id":"e","v":` + tt.v + `,"note":"` + tt.note + `"}`
				w := handle(h, rawIngestRequest(t, "readings", "application/json", record))
				if !tt.sent {
					require.Equal(t, http.StatusRequestEntityTooLarge, w.Code, w.Body.String())
					assert.Regexp(t, `^\{"error":"the record is too large: it takes \d{5,6} bytes in the message queue, more than the queue takes"\}`, w.Body.String())
					assert.Empty(t, to.Published())
				} else {
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					require.Len(t, to.Published(), 1)
					evt := envelopeOf(t, to.Published()[0])
					var cells []json.RawMessage
					require.NoError(t, json.Unmarshal(evt.Row, &cells))
					assert.Equal(t, tt.source, evt.Source != nil)
					assert.Equal(t, `["e",`+tt.v+`,"`+tt.note+`"]`, string(evt.StoredRow(cells)))
				}

				w = handle(h, rawIngestRequest(t, "readings", "application/x-ndjson", `{"event_id":"a"}`+"\n"+record+"\n"+`{"event_id":"b"}`))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				var got batchResult
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
				require.Len(t, got.Results, 3)
				assert.Equal(t, []bool{true, tt.sent, true}, []bool{got.Results[0].Ok, got.Results[1].Ok, got.Results[2].Ok})
			})
		}
	}
}
