package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// dedupeIDTables holds one table per id column shape, each with event_id and a
// page to tell its records apart. ids_str, ids_nstr and ids_nuint follow the
// documented recommendation (Nullable(T) or String, no DEFAULT); ids_uint,
// ids_default and ids_uuid ignore it.
func dedupeIDTables(t testing.TB) *discovery.SchemaRegistry {
	page := discovery.Column{Name: "page", Type: "String"}
	table := func(name string, id discovery.Column) *discovery.TableSchema {
		id.Name = "event_id"
		return &discovery.TableSchema{Name: name, Columns: []discovery.Column{id, page}}
	}
	return testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{
		table("ids_str", discovery.Column{Type: "String"}),
		table("ids_nstr", discovery.Column{Type: "Nullable(String)"}),
		table("ids_nuint", discovery.Column{Type: "Nullable(UInt64)"}),
		table("ids_uint", discovery.Column{Type: "UInt64"}),
		table("ids_default", discovery.Column{Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'unset'"}),
		table("ids_uuid", discovery.Column{Type: "UUID", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateUUIDv4()"}),
	})
}

// dedupeIDHandler is a handler over dedupeIDTables that dedupes every table
// on event_id: a record with an id goes to stage under it, any other to pub.
func dedupeIDHandler(t *testing.T, requireID bool) (h *IngestHandler, pub, stage *testutil.MockPublisher) {
	t.Helper()
	pub, stage = &testutil.MockPublisher{}, &testutil.MockPublisher{}
	h = newTestIngestHandler(t, dedupeIDTables(t), pub)
	h.Dedupe = stage
	h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
		return settings.Dedupe{Enabled: true, IDField: "event_id", RequireID: requireID}
	}
	return h, pub, stage
}

func handle(h *IngestHandler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.Handle(w, withTenant(r))
	return w
}

// dedupeIDRecommended are the id columns the docs recommend: an id the record
// does not send is stored as NULL (or "" for a String) and so is missing. id is
// a real id as the JSON the producer sends and key the stored value it is
// keyed on; emptyString says whether an empty string also reads as missing (a
// Nullable number stores it as 0).
var dedupeIDRecommended = []struct {
	table, id, key string
	emptyString    bool
}{
	{"ids_str", `"evt-1"`, "evt-1", true},
	{"ids_nstr", `"evt-1"`, "evt-1", true},
	{"ids_nuint", `7`, "7", false},
}

// TestIngest_DedupeIDNotSentIsMissing: on the recommended id columns, an
// omitted or null id is missing, so the record is published un-deduped (never
// keyed on a stored value, which would make every later one a duplicate) or
// refused under require_id, while an id the record does send is its key on the
// dedupe stage every time it is sent, a numeric one included.
func TestIngest_DedupeIDNotSentIsMissing(t *testing.T) {
	t.Parallel()
	for _, c := range dedupeIDRecommended {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := dedupeIDHandler(t, requireID)

				lines := []string{`{"page":"/a"}`, `{"page":"/b","event_id":null}`}
				if c.emptyString {
					lines = append(lines, `{"page":"/c","event_id":""}`, `{"page":"/c2","event_id":""}`)
				}
				w := handle(h, ndjsonRequest(t, c.table, lines...))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				resp := decodeBatchResult(t, w)
				if requireID {
					assert.Equal(t, len(lines), resp.Failed)
					for i := range lines {
						assert.Contains(t, resultAt(t, resp, i+1).Error, "missing dedupe id field", "record %d", i+1)
					}
					assert.Empty(t, pub.Messages)
				} else {
					assert.Equal(t, len(lines), resp.Succeeded)
					assert.Len(t, pub.Messages, len(lines))
				}
				assert.Empty(t, stage.Messages, "a missing id is never keyed")

				before := len(pub.Messages)
				for i := range 2 {
					w = handle(h, ndjsonRequest(t, c.table, fmt.Sprintf(`{"page":"/d","event_id":%s}`, c.id)))
					require.Equal(t, http.StatusOK, w.Code, "send %d: %s", i+1, w.Body.String())
				}
				assert.Equal(t, []string{c.key, c.key}, stagedIDs(stage), "the same id is the same key each time")
				assert.Len(t, pub.Messages, before, "a record with an id goes to the stage alone")
			})
		}
	}
}

// TestIngest_DedupeIDNotSentIsMissingSingleObject is the same rule on the
// single-object response shape.
func TestIngest_DedupeIDNotSentIsMissingSingleObject(t *testing.T) {
	t.Parallel()
	for _, c := range dedupeIDRecommended {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := dedupeIDHandler(t, requireID)
				bodies := []string{`{"page":"/a"}`, `{"page":"/a","event_id":null}`}
				if c.emptyString {
					bodies = append(bodies, `{"page":"/a","event_id":""}`)
				}
				for _, body := range bodies {
					before := len(pub.Messages)
					w := handle(h, rawIngestRequest(t, c.table, "application/json", body))
					if requireID {
						require.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", body, w.Body.String())
						assert.Contains(t, w.Body.String(), "missing dedupe id field", body)
						assert.Len(t, pub.Messages, before, body)
						continue
					}
					require.Equal(t, http.StatusOK, w.Code, "%s: %s", body, w.Body.String())
					assert.JSONEq(t, `{"ok":true}`, w.Body.String(), body)
					assert.Len(t, pub.Messages, before+1, body)
				}
				assert.Empty(t, stage.Messages, "a missing id is never keyed")
			})
		}
	}
}

// TestIngest_DedupeIDTheRoleMayNotWriteIsMissing: a column the role may not
// write holds the table's value in every record, not the record's, so the id is
// missing for each of them and naming the column is code 117. That holds
// whatever the column stores: NULL, a constant DEFAULT (keying on it would make
// every record after the first a duplicate) or a DEFAULT drawn per record
// (keying on it would silently turn dedupe off).
func TestIngest_DedupeIDTheRoleMayNotWriteIsMissing(t *testing.T) {
	t.Parallel()
	for _, table := range []string{"ids_nstr", "ids_default", "ids_uuid"} {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := dedupeIDHandler(t, requireID)
				h.PolicySource = staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
					table: {"writer": {Insert: &policy.InsertPermissions{AllowColumns: []string{"page"}}}},
				}})
				send := func(r *http.Request) *httptest.ResponseRecorder {
					return handle(h, r.WithContext(auth.WithRole(r.Context(), "writer")))
				}

				lines := []string{`{"page":"/a"}`, `{"page":"/b"}`}
				w := send(ndjsonRequest(t, table, lines...))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				resp := decodeBatchResult(t, w)
				if requireID {
					assert.Equal(t, len(lines), resp.Failed)
					for i := range lines {
						assert.Contains(t, resultAt(t, resp, i+1).Error, "missing dedupe id field", "record %d", i+1)
					}
					assert.Empty(t, pub.Messages)
				} else {
					assert.Equal(t, len(lines), resp.Succeeded)
					assert.Len(t, pub.Messages, len(lines))
				}

				w = send(rawIngestRequest(t, table, "application/json", `{"page":"/c","event_id":"evt-1"}`))
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
				assert.Contains(t, w.Body.String(), `"exception_code":117`)
				assert.Empty(t, stage.Messages, "no record is keyed, on the stored value or any other")
			})
		}
	}
}

// TestIngest_DedupeIDColumnThatStoresAValueIsKeyedOnIt pins the documented
// caveat, not a behavior to rely on: WaveHouse does not check the id column, so
// on one that stores a value for an id the record did not send (a number's 0, a
// DEFAULT) that value is the key. Every such record goes to the dedupe stage
// under one id, so the worker drops all but the first, require_id included,
// since the id is not missing.
// The empty string into a Nullable number is the same on a column that follows
// the recommendation: the record did send a value, and the column stores 0.
func TestIngest_DedupeIDColumnThatStoresAValueIsKeyedOnIt(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, table, first, second, key string
	}{
		{"omitted id in a non-Nullable UInt64 stores 0", "ids_uint", `{"page":"/a"}`, `{"page":"/b"}`, "0"},
		{"null id in a non-Nullable UInt64 stores 0", "ids_uint", `{"page":"/a","event_id":null}`, `{"page":"/b"}`, "0"},
		{"empty string into a Nullable number stores 0", "ids_nuint", `{"page":"/a","event_id":""}`, `{"page":"/b","event_id":""}`, "0"},
		{"omitted id in a column with a DEFAULT stores it", "ids_default", `{"page":"/a"}`, `{"page":"/b"}`, "unset"},
	}
	for _, tt := range tests {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", tt.name, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := dedupeIDHandler(t, requireID)

				w := handle(h, rawIngestRequest(t, tt.table, "application/json", tt.first))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				w = handle(h, ndjsonRequest(t, tt.table, tt.second))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Zero(t, decodeBatchResult(t, w).Failed)
				assert.Equal(t, []string{tt.key, tt.key}, stagedIDs(stage), "the stored value is the key of both")
				assert.Empty(t, pub.Messages, "neither is taken for a record with no id")
			})
		}
	}
}
