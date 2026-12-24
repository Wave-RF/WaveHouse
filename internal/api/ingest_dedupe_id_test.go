package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Wave-RF/WaveHouse/internal/auth"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/typelayer/typelayertest"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// dedupeIDTables holds one table per id column shape, each with event_id and a
// page to tell its records apart.
func dedupeIDTables(t testing.TB) *discovery.SchemaRegistry {
	page := discovery.Column{Name: "page", Type: "String"}
	table := func(name string, id discovery.Column) *discovery.TableSchema {
		id.Name = "event_id"
		return &discovery.TableSchema{Name: name, Columns: []discovery.Column{id, page}}
	}
	return testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{
		table("ids_str", discovery.Column{Type: "String"}),
		table("ids_fix", discovery.Column{Type: "FixedString(4)"}),
		table("ids_nstr", discovery.Column{Type: "Nullable(String)"}),
		table("ids_nuint", discovery.Column{Type: "Nullable(UInt64)"}),
		table("ids_lcnstr", discovery.Column{Type: "LowCardinality(Nullable(String))"}),
		table("ids_safnuint", discovery.Column{Type: "SimpleAggregateFunction(max, Nullable(UInt64))"}),
		table("ids_dyn", discovery.Column{Type: "Dynamic"}),
		table("ids_var", discovery.Column{Type: "Variant(String, UInt64)"}),
		table("ids_uint", discovery.Column{Type: "UInt64"}),
		table("ids_uuidv", discovery.Column{Type: "UUID"}),
		table("ids_enum", discovery.Column{Type: "Enum8('none' = 0, 'a' = 1)"}),
		table("ids_arr", discovery.Column{Type: "Array(UInt8)"}),
		table("ids_ndefault", discovery.Column{Type: "Nullable(UInt64)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "7"}),
		table("ids_lcndefault", discovery.Column{Type: "LowCardinality(Nullable(String))", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'unset'"}),
		table("ids_dyndefault", discovery.Column{Type: "Dynamic", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'unset'"}),
		table("ids_vardefault", discovery.Column{Type: "Variant(String, UInt64)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'unset'"}),
		table("ids_default", discovery.Column{Type: "String", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "'unset'"}),
		table("ids_uuid", discovery.Column{Type: "UUID", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "generateUUIDv4()"}),
		table("ids_mat", discovery.Column{Type: "String", HasDefault: true, DefaultKind: "MATERIALIZED", DefaultExpression: "lower(page)"}),
		table("ids_alias", discovery.Column{Type: "String", HasDefault: true, DefaultKind: "ALIAS", DefaultExpression: "lower(page)"}),
		table("ids_eph", discovery.Column{Type: "String", HasDefault: true, DefaultKind: "EPHEMERAL"}),
		table("ids_page", discovery.Column{Type: "UInt64", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "toUInt64OrZero(page)"}),
		table("ids_enumtab", discovery.Column{Type: `Enum8('none' = 0, 'a\tb' = 1)`}),
		table("ids_sum", discovery.Column{Type: "AggregateFunction(sum, UInt64)"}),
		table("ids_any", discovery.Column{Type: "AggregateFunction(any, String)"}),
		table("ids_anydef", discovery.Column{Type: "AggregateFunction(any, String)", HasDefault: true, DefaultKind: "DEFAULT", DefaultExpression: "initializeAggregation('anyState', page)"}),
		{Name: "ids_none", Columns: []discovery.Column{{Name: "page", Type: "String"}}},
	})
}

// dedupeIDHandlers builds handlers over reg's tables that dedupe every one of
// them on event_id: a record with an id goes to stage under it, any other to
// pub. They share one engine, since compiling the tables is what these tests
// cost.
func dedupeIDHandlers(t *testing.T, reg *discovery.SchemaRegistry) func(requireID bool) (h *IngestHandler, pub, stage *testutil.MockPublisher) {
	t.Helper()
	types := typelayertest.TestEngine(t, reg.List()...)
	return func(requireID bool) (h *IngestHandler, pub, stage *testutil.MockPublisher) {
		pub, stage = &testutil.MockPublisher{}, &testutil.MockPublisher{}
		h = NewIngestHandler(fixedRegistry(reg), pub)
		h.Types, h.Dedupe = types, stage
		h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
			return settings.Dedupe{Enabled: true, IDField: "event_id", RequireID: requireID}
		}
		return h, pub, stage
	}
}

func handle(h *IngestHandler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.Handle(w, withTenant(r))
	return w
}

// dedupeIDOptional are id columns a record may leave out: one that holds NULL
// stores it, and one with a DEFAULT stores that. id is a real id as the JSON
// the producer sends and key the stored value it is keyed on; emptyString says
// whether an empty string also reads as missing (a number stores it as 0, one
// in a Variant too, and a UUID refuses it).
var dedupeIDOptional = []struct {
	table, id, key string
	emptyString    bool
}{
	{"ids_nstr", `"evt-1"`, "evt-1", true},
	{"ids_nuint", `7`, "7", false},
	{"ids_lcnstr", `"evt-1"`, "evt-1", true},
	{"ids_safnuint", `7`, "7", false},
	{"ids_dyn", `"evt-1"`, "evt-1", true},
	{"ids_var", `"evt-1"`, "evt-1", false},
	{"ids_lcndefault", `"unset"`, "unset", true},
	{"ids_dyndefault", `"unset"`, "unset", true},
	{"ids_vardefault", `"unset"`, "unset", false},
	{"ids_default", `"unset"`, "unset", true},
	{"ids_ndefault", `7`, "7", false},
	{"ids_uuid", `"6f1c1f0e-0000-4000-8000-000000000001"`, "6f1c1f0e-0000-4000-8000-000000000001", false},
}

// TestIngest_DedupeIDNotSentIsMissing: an omitted or null id is missing, so the
// record is published un-deduped (never keyed on a stored value, which would
// make every later one a duplicate) or refused under require_id, while an id
// the record does send is its key on the dedupe stage every time it is sent, a
// numeric one and the DEFAULT's own value included.
func TestIngest_DedupeIDNotSentIsMissing(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for _, c := range dedupeIDOptional {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)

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

// TestIngest_DedupeIDLeftToAnyDefault: whatever number the DEFAULT gives a
// record without an id, it is no key, and the same number sent is one.
func TestIngest_DedupeIDLeftToAnyDefault(t *testing.T) {
	t.Parallel()
	h, pub, stage := dedupeIDHandlers(t, dedupeIDTables(t))(false)
	const pages = 130
	lines := make([]string, pages, pages+2)
	for i := range lines {
		lines[i] = fmt.Sprintf(`{"page":"%d"}`, i)
	}
	lines = append(lines, `{"page":"/a","event_id":113}`, `{"page":"/b","event_id":114}`)
	w := handle(h, ndjsonRequest(t, "ids_page", lines...))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{"113", "114"}, stagedIDs(stage))
	assert.Len(t, pub.Messages, pages)
}

// TestIngest_DedupeIDThatCannotBeTold: an aggregate state is no id, and what
// the column stores for one left out is never taken for it: with a DEFAULT the
// record is published un-deduped, without one it is refused.
func TestIngest_DedupeIDThatCannotBeTold(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for table, published := range map[string]int{"ids_sum": 0, "ids_any": 0, "ids_anydef": 2} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			h, pub, stage := handlers(false)
			w := handle(h, ndjsonRequest(t, table, `{"page":"/a"}`, `{"page":"/b"}`))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			resp := decodeBatchResult(t, w)
			assert.Equal(t, published, resp.Succeeded)
			assert.Len(t, pub.Messages, published)
			assert.Empty(t, stage.Messages)
			if published == 0 {
				assert.Equal(t, `missing dedupe id field "event_id"`, resultAt(t, resp, 1).Error)
			}
		})
	}
}

// TestIngest_DedupeIDNotSentIsMissingSingleObject is the same rule on the
// single-object response shape.
func TestIngest_DedupeIDNotSentIsMissingSingleObject(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for _, c := range dedupeIDOptional {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)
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
// (keying on it would silently turn dedupe off). A column that could store only
// its zero refuses them, as it refuses any record without an id.
func TestIngest_DedupeIDTheRoleMayNotWriteIsMissing(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for table, optional := range map[string]bool{"ids_nstr": true, "ids_lcnstr": true, "ids_default": true, "ids_uuid": true, "ids_str": false, "ids_uint": false} {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)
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
				if requireID || !optional {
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

// TestIngest_DedupeIDNoRecordCanStore: a table whose id column is computed or
// EPHEMERAL, or that has none, stores no id for any record, so all of them are
// published un-deduped or refused under require_id, and dedupe turned on for a
// whole tenant does not refuse every record of such a table.
func TestIngest_DedupeIDNoRecordCanStore(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for _, table := range []string{"ids_mat", "ids_alias", "ids_eph", "ids_none"} {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)
				w := handle(h, rawIngestRequest(t, table, "application/json", `{"page":"/a"}`))
				if requireID {
					require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
					assert.Contains(t, w.Body.String(), "missing dedupe id field")
					assert.Empty(t, pub.Messages)
				} else {
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					assert.Len(t, pub.Messages, 1)
				}
				assert.Empty(t, stage.Messages)
			})
		}
	}
}

// TestIngest_DedupeIDNotSentToANonNullableColumnIsRefused: the column stores
// its zero for an id left out, null or an empty CSV field, which would make
// every such record a duplicate of the first, so the record is refused, with
// require_id off too. One that sends the zero itself is keyed on it.
func TestIngest_DedupeIDNotSentToANonNullableColumnIsRefused(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	tables := []struct{ table, zero, other string }{
		{"ids_uint", `0`, `7`},
		{"ids_uuidv", `"00000000-0000-0000-0000-000000000000"`, `"6f1c1f0e-0000-4000-8000-000000000001"`},
		{"ids_enum", `"none"`, `"a"`},
		{"ids_arr", `[]`, `[1]`},
	}
	for _, c := range tables {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)
				zero, other := strings.Trim(c.zero, `"`), strings.Trim(c.other, `"`)

				w := handle(h, ndjsonRequest(t, c.table, `{"page":"/a"}`, `{"page":"/b","event_id":`+c.zero+`}`,
					`{"page":"/c","event_id":null}`, `{"page":"/d","event_id":`+c.other+`}`))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				resp := decodeBatchResult(t, w)
				assert.Equal(t, 2, resp.Failed)
				for _, record := range []int{1, 3} {
					assert.Equal(t, `missing dedupe id field "event_id"`, resultAt(t, resp, record).Error, "record %d", record)
				}
				assert.Equal(t, []string{zero, other}, stagedIDs(stage), "the records that sent an id")

				w = handle(h, rawIngestRequest(t, c.table, "text/csv", ",/e\n\""+zero+"\",/f\n\\N,/g\n"))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, 2, decodeBatchResult(t, w).Failed)
				assert.Equal(t, []string{zero, other, zero}, stagedIDs(stage), "an empty CSV field is no id")

				w = handle(h, rawIngestRequest(t, c.table, "application/json", `{"page":"/h"}`))
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
				assert.Contains(t, w.Body.String(), "missing dedupe id field")
				assert.Empty(t, pub.Messages, "nothing goes round the dedupe stage")
			})
		}
	}
}

// TestIngest_DedupeIDLeftOutOfEveryType: whatever the type of a non-Nullable id
// column, a record without an id is refused, and one that sends the type's zero
// is keyed on it.
func TestIngest_DedupeIDLeftOutOfEveryType(t *testing.T) {
	t.Parallel()
	types := []struct{ typ, zero string }{
		{"UInt8", `0`},
		{"UInt64", `0`},
		{"UInt256", `0`},
		{"Int32", `0`},
		{"Int128", `0`},
		{"Float32", `0`},
		{"Float64", `0`},
		{"BFloat16", `0`},
		{"Decimal(9, 0)", `0`},
		{"Decimal(9, 2)", `0`},
		{"Decimal(76, 40)", `0`},
		{"Bool", `false`},
		{"UUID", `"00000000-0000-0000-0000-000000000000"`},
		{"IPv4", `"0.0.0.0"`},
		{"IPv6", `"::"`},
		{"Date", `"1970-01-01"`},
		{"Date32", `"1970-01-01"`},
		{"DateTime", `0`},
		{"DateTime('Asia/Tokyo')", `0`},
		{"DateTime('America/New_York')", `0`},
		{"DateTime64(3)", `"1970-01-01T00:00:00Z"`},
		{"DateTime64(9, 'America/New_York')", `"1970-01-01T00:00:00Z"`},
		{"Time", `"00:00:00"`},
		{"Time64(3)", `"00:00:00"`},
		{"LowCardinality(UInt64)", `0`},
		{"SimpleAggregateFunction(max, UInt64)", `0`},
		{"Enum8('none' = 0, 'a' = 1)", `"none"`},
		{"Enum16('a' = 0, 'b' = 300)", `"a"`},
		{"Array(UInt8)", `[]`},
		{"Array(Array(Nullable(String)))", `[]`},
		{"Map(String, UInt8)", `{}`},
		{"Tuple(UInt8, String)", `[0,""]`},
		{"Tuple(a UInt8, b Date)", `{"a":0,"b":"1970-01-01"}`},
		{"Point", `[0,0]`},
		{"Ring", `[]`},
		{"LineString", `[]`},
		{"Polygon", `[]`},
		{"MultiLineString", `[]`},
		{"MultiPolygon", `[]`},
		{"IntervalDay", `0`},
		{"JSON", `{}`},
		{"JSON(a UInt32)", `{}`},
		{"Array(Dynamic)", `[]`},
		{"Map(String, Variant(UInt8, String))", `{}`},
		{"Tuple(a Dynamic, b UInt8)", `{"a":null,"b":0}`},
	}
	tables := make([]*discovery.TableSchema, len(types))
	for i, c := range types {
		tables[i] = &discovery.TableSchema{Name: fmt.Sprintf("ids_%d", i), Columns: []discovery.Column{{Name: "event_id", Type: c.typ}, {Name: "page", Type: "String"}}}
	}
	handlers := dedupeIDHandlers(t, testutil.NewTestSchemaRegistry(t, tables))
	for i, c := range types {
		t.Run(c.typ, func(t *testing.T) {
			t.Parallel()
			h, pub, stage := handlers(false)
			w := handle(h, ndjsonRequest(t, tables[i].Name, `{"page":"/a"}`, `{"page":"/b","event_id":`+c.zero+`}`, `{"page":"/c","event_id":null}`))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			resp := decodeBatchResult(t, w)
			assert.Equal(t, 2, resp.Failed)
			for _, record := range []int{1, 3} {
				assert.Equal(t, `missing dedupe id field "event_id"`, resultAt(t, resp, record).Error, "record %d", record)
			}
			assert.Len(t, stage.Messages, 1, "the zero that was sent is an id")
			assert.Empty(t, pub.Messages, "nothing goes round the dedupe stage")
		})
	}
}

// TestIngest_DedupeIDEmptyInAString: an id left out of a String or FixedString
// column is refused like any other, and an empty string that was sent is a
// missing id, published un-deduped or refused under require_id. ClickHouse
// reads an empty CSV field as left out and one in quotes as the empty string.
func TestIngest_DedupeIDEmptyInAString(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	for _, c := range []struct {
		table     string
		requireID bool
	}{{"ids_str", false}, {"ids_str", true}, {"ids_fix", false}, {"ids_fix", true}} {
		requireID := c.requireID
		t.Run(fmt.Sprintf("%s/require_id=%t", c.table, requireID), func(t *testing.T) {
			t.Parallel()
			h, pub, stage := handlers(requireID)
			accepted := 0
			for _, r := range []*http.Request{
				ndjsonRequest(t, c.table, `{"page":"/a"}`, `{"page":"/b","event_id":null}`, `{"page":"/c","event_id":""}`, `{"page":"/d","event_id":""}`),
				rawIngestRequest(t, c.table, "text/csv", ",/a\n\\N,/b\n\"\",/c\n\"\",/d\n"),
			} {
				w := handle(h, r)
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				resp := decodeBatchResult(t, w)
				if requireID {
					assert.Equal(t, 4, resp.Failed)
					continue
				}
				accepted += 2
				assert.Equal(t, 2, resp.Failed)
				for _, record := range []int{1, 2} {
					assert.Equal(t, `missing dedupe id field "event_id"`, resultAt(t, resp, record).Error, "record %d", record)
				}
			}
			assert.Len(t, pub.Messages, accepted)
			assert.Empty(t, stage.Messages, "a missing id is never keyed")
		})
	}
}

// TestIngest_DedupeIDFilledByTheRoleIsAnID: a check that fills the id column
// gives the record an id, its zero included.
func TestIngest_DedupeIDFilledByTheRoleIsAnID(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	h, _, stage := handlers(true)
	h.PolicySource = staticPolicy(&policy.Policy{Tables: map[string]policy.TablePolicy{
		"ids_uint": {"writer": {Insert: &policy.InsertPermissions{Check: map[string]policy.Filter{"event_id": {Eq: new("0")}}}}},
	}})
	r := rawIngestRequest(t, "ids_uint", "application/json", `{"page":"/a"}`)
	w := handle(h, r.WithContext(auth.WithRole(r.Context(), "writer")))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{"0"}, stagedIDs(stage))
}

// TestIngest_DedupeIDEmptyStringInANumberIsZero pins the documented caveat, not
// a behavior to rely on: the record did send a value, and ClickHouse stores 0
// for it, so 0 is the id.
func TestIngest_DedupeIDEmptyStringInANumberIsZero(t *testing.T) {
	t.Parallel()
	handlers := dedupeIDHandlers(t, dedupeIDTables(t))
	tests := []struct {
		name, table, first, second, key string
	}{
		{"not Nullable", "ids_uint", `{"page":"/a","event_id":""}`, `{"page":"/b","event_id":0}`, "0"},
		{"Nullable", "ids_nuint", `{"page":"/a","event_id":""}`, `{"page":"/b","event_id":""}`, "0"},
	}
	for _, tt := range tests {
		for _, requireID := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/require_id=%t", tt.name, requireID), func(t *testing.T) {
				t.Parallel()
				h, pub, stage := handlers(requireID)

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
