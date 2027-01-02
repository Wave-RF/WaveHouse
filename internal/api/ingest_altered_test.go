package api

import (
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/typelayer/typelayertest"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// hookedBody runs hook when the body is first read, after everything the
// handler decides before that.
type hookedBody struct {
	io.Reader
	hook func()
}

func (b *hookedBody) Read(p []byte) (int, error) {
	if b.hook != nil {
		b.hook()
		b.hook = nil
	}
	return b.Reader.Read(p)
}

// TestIngest_TableAlteredDuringTheUpload: what a request decides from the
// table's columns (which records sent a dedupe id, what the role may write,
// whether its insert checks can hold) comes from the schema its body is parsed
// with, whenever the table is altered: while the body arrives, or with the new
// schema discovered and not bound yet. Altered after that decision, or while
// the body is parsed, the request is a 503 that publishes nothing.
func TestIngest_TableAlteredDuringTheUpload(t *testing.T) {
	t.Parallel()
	column := func(name, typ string, def ...string) discovery.Column {
		c := discovery.Column{Name: name, Type: typ}
		if len(def) > 0 {
			c.HasDefault, c.DefaultKind = true, def[0]
			c.DefaultExpression = strings.Join(def[1:], "")
		}
		return c
	}
	id, page := column("event_id", "UInt64"), column("page", "String")
	noID := `{"page":"a"}` + "\n" + `{"page":"b"}` + "\n" + `{"page":"c"}`
	in := "{{ jwt.orgs }}"
	reads := func(grant *policy.InsertPermissions) *policy.Policy {
		return &policy.Policy{Tables: map[string]policy.TablePolicy{"t": {"writer": {Insert: grant}}}}
	}
	checked := reads(&policy.InsertPermissions{Check: map[string]policy.Filter{"org": {In: &in}}})
	org := func(def ...string) []discovery.Column {
		return []discovery.Column{page, column("org", "String", def...)}
	}

	// An answer is the status, the codes or texts of the body's records, and
	// what was published: "queued" un-deduped, "staged" under an id.
	type answer struct {
		status         int
		body           string
		queued, staged int
	}
	missing := answer{status: http.StatusOK, body: `missing dedupe id field`}
	stored := answer{status: http.StatusOK, queued: 3}
	tests := []struct {
		name          string
		before, after []discovery.Column
		policy        *policy.Policy
		body          string
		old, new      answer // under either schema
	}{
		{
			name:   "the id column gets a DEFAULT",
			before: []discovery.Column{id, page}, after: []discovery.Column{column("event_id", "UInt64", "DEFAULT", "7"), page},
			body: noID, old: missing, new: stored,
		},
		{
			name:   "the id column loses its DEFAULT",
			before: []discovery.Column{column("event_id", "UInt64", "DEFAULT", "7"), page}, after: []discovery.Column{id, page},
			body: noID, old: stored, new: missing,
		},
		{
			name:   "the id column holds NULL now",
			before: []discovery.Column{id, page}, after: []discovery.Column{column("event_id", "Nullable(UInt64)"), page},
			body: noID, old: missing, new: stored,
		},
		{
			name:   "a column the role may write is dropped",
			before: []discovery.Column{page, column("note", "String")}, after: []discovery.Column{page},
			policy: reads(&policy.InsertPermissions{AllowColumns: []string{"page", "note"}}),
			body:   `{"page":"a","note":"n"}` + "\n", old: answer{status: http.StatusOK, queued: 1},
			new: answer{status: http.StatusBadRequest, body: `"exception_code":117`},
		},
		{
			name:   "a column the role may write is computed now",
			before: []discovery.Column{page, column("note", "String")}, after: []discovery.Column{page, column("note", "String", "MATERIALIZED", "lower(page)")},
			policy: reads(&policy.InsertPermissions{AllowColumns: []string{"page", "note"}}),
			body:   `{"page":"a","note":"n"}` + "\n", old: answer{status: http.StatusOK, queued: 1},
			new: answer{status: http.StatusBadRequest, body: `"exception_code":117`},
		},
		{
			name:   "a column the role may write is added",
			before: []discovery.Column{page}, after: []discovery.Column{page, column("note", "String")},
			policy: reads(&policy.InsertPermissions{DenyColumns: []string{"secret"}}),
			body:   `{"page":"a","note":"n"}` + "\n", old: answer{status: http.StatusBadRequest, body: `"exception_code":117`},
			new: answer{status: http.StatusOK, queued: 1},
		},
		{
			name:   "a column the role may not write is added",
			before: []discovery.Column{page}, after: []discovery.Column{page, column("secret", "String")},
			policy: reads(&policy.InsertPermissions{DenyColumns: []string{"secret"}}),
			body:   `{"page":"a","secret":"n"}` + "\n", old: answer{status: http.StatusBadRequest, body: `"exception_code":117`},
			new: answer{status: http.StatusBadRequest, body: `"exception_code":117`},
		},
		{
			name:   "a checked column is not stored any more",
			before: org(), after: append(org("EPHEMERAL"), column("d", "String", "DEFAULT", "org")),
			policy: checked, body: `{"page":"a","org":"acme"}` + "\n", old: answer{status: http.StatusOK, queued: 1},
			new: answer{status: http.StatusOK, body: "is ephemeral and is never stored"},
		},
		{
			name:   "a checked column is computed now",
			before: org(), after: org("MATERIALIZED", "'acme'"),
			policy: checked, body: `{"page":"a"}` + "\n", old: answer{status: http.StatusOK, body: "check"},
			new: answer{status: http.StatusOK, body: "is materialized and cannot be inserted"},
		},
		{
			name:   "a checked column is dropped",
			before: org(), after: []discovery.Column{page},
			policy: checked, body: `{"page":"a"}` + "\n", old: answer{status: http.StatusOK, body: "check"},
			new: answer{status: http.StatusOK, body: "does not have"},
		},
	}
	for _, tt := range tests {
		table := func(cols []discovery.Column) *discovery.TableSchema {
			cols = slices.Clone(cols)
			for i := range cols {
				cols[i].Position = uint64(i + 1)
			}
			return &discovery.TableSchema{Name: "t", Columns: cols}
		}
		before, after := testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{table(tt.before)}), testutil.NewTestSchemaRegistry(t, []*discovery.TableSchema{table(tt.after)})
		type when int
		const (
			never when = iota
			asDiscovered
			whileUploaded
			onceDecided
		)
		for _, alter := range []struct {
			name string
			when when
			want answer
		}{
			{"not at all", never, tt.old},
			{"discovered, not bound", asDiscovered, tt.old},
			{"while the body arrives", whileUploaded, tt.new},
			{"once the request has decided", onceDecided, answer{status: http.StatusServiceUnavailable, body: "ingest validation is unavailable"}},
		} {
			t.Run(fmt.Sprintf("%s/%s", tt.name, alter.name), func(t *testing.T) {
				t.Parallel()
				current := before
				if alter.when == asDiscovered {
					current = after
				}
				pub, stage := &testutil.MockPublisher{}, &testutil.MockPublisher{}
				h := NewIngestHandler(func(*settings.Store) *discovery.SchemaRegistry { return current }, pub)
				h.Types, h.Dedupe = typelayertest.TestEngine(t, before.List()...), stage
				bind := func() {
					current = after
					h.Types.Bind(tenant.Default, typelayertest.TestServerVersion, "UTC", after.List())
				}
				h.DedupeSettings = func(*settings.Store, string) settings.Dedupe {
					if alter.when == onceDecided {
						bind()
					}
					return settings.Dedupe{Enabled: tt.policy == nil, IDField: "event_id"}
				}
				send := func(hook func()) (code int, retryAfter, body string) {
					r := ndjsonRequest(t, "t", tt.body)
					r.Body = io.NopCloser(&hookedBody{Reader: strings.NewReader(tt.body), hook: hook})
					if tt.policy != nil {
						h.PolicySource = func(*settings.Store) *policy.Policy { return tt.policy }
						r = r.WithContext(auth.WithRole(auth.WithClaims(r.Context(), jwt.MapClaims{"orgs": []any{"acme"}}), "writer"))
					}
					w := handle(h, r)
					return w.Code, w.Header().Get("Retry-After"), w.Body.String()
				}
				check := func(want answer, code int, body string) {
					t.Helper()
					assert.Equal(t, want.status, code, body)
					assert.Contains(t, body, want.body)
					require.Len(t, pub.Messages, want.queued, body)
					require.Len(t, stage.Messages, want.staged, body)
				}

				var hook func()
				if alter.when == whileUploaded {
					hook = bind
				}
				code, retryAfter, body := send(hook)
				check(alter.want, code, body)
				if alter.when != onceDecided {
					assert.Empty(t, retryAfter)
					for _, m := range pub.Messages {
						var evt ingest.EventMessage
						require.NoError(t, json.Unmarshal(m.Data, &evt))
						assert.NotContains(t, evt.Columns, "secret")
					}
					return
				}
				assert.Equal(t, "5", retryAfter)
				alter.when = never
				code, _, body = send(nil) // sent again, it is read under the new schema
				check(tt.new, code, body)
			})
		}
	}
}
