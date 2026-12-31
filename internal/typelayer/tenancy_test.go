package typelayer

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

const eventsRecord = `{"id":1,"name":"a","ts":"2026-01-15 10:30:00.000","tags":[],"score":null}` + "\n"

// answers asserts that tenant id's events table compiles and judges a record.
func answers(t *testing.T, eng *Engine, id tenant.ID) {
	t.Helper()
	tbl, err := eng.Table(id, "events")
	require.NoError(t, err, "tenant %s", id)
	defer tbl.Release()
	batch, err := tbl.Ingest(FormatJSONEachRow, []byte(eventsRecord))
	require.NoError(t, err)
	require.Len(t, batch.Rows, 1)
	assert.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
}

// unavailable asserts that tenant id's events table answers *Unavailable for
// the tenant as a whole, and returns it.
func unavailable(t *testing.T, eng *Engine, id tenant.ID) *Unavailable {
	t.Helper()
	tbl, err := eng.Table(id, "events")
	if err == nil {
		tbl.Release() // so the failure below is reported instead of Close deadlocking on it
	}
	require.Error(t, err, "tenant %s", id)
	var u *Unavailable
	require.ErrorAs(t, err, &u)
	assert.Equal(t, id, u.Tenant)
	return u
}

// TestBind_TenantsOnOneLineWithDifferentZones: tenants on one line in
// different zones share its library and are each served whole, the events
// fixture's `created DEFAULT now()` beside its zone-less DateTime64 included,
// role views too.
func TestBind_TenantsOnOneLineWithDifferentZones(t *testing.T) {
	tables := []*discovery.TableSchema{eventsTable(), zonedTable()}
	eng := testEngine(t, tables...) // tenant.Default, UTC

	eng.Bind("berlin", testServerVersion, "Europe/Berlin", tables)
	eng.Bind("tokyo", testServerVersion, "Asia/Tokyo", tables)
	for _, id := range []tenant.ID{tenant.Default, "berlin", "tokyo"} {
		answers(t, eng, id)
		tableOf(t, eng, id, "zoned")
		rt, err := eng.RoleTable(id, "events", RoleShape{Columns: []string{"id"}})
		require.NoError(t, err, "tenant %s", id)
		rt.Release()
	}
}

// TestBind_MissingLineIsThatTenantOnly: with autofetch off, a tenant whose
// server is on a line no artifact covers is refused with the SDK's artifact
// code; every other tenant answers, and the tenant answers once its line
// resolves. TestBind_FailedFetchIsThatTenantsUnavailable is the autofetch case.
func TestBind_MissingLineIsThatTenantOnly(t *testing.T) {
	testEngine(t) // installs the test line
	eng, err := NewEngine(Config{})
	require.NoError(t, err)
	t.Cleanup(eng.Close)
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})

	eng.Bind("old", "1.2.3.4", "UTC", []*discovery.TableSchema{eventsTable()})
	u := unavailable(t, eng, "old")
	assert.Contains(t, u.Cause, string(chtypes.CodeArtifactMissing), "the SDK's artifact code")

	answers(t, eng, tenant.Default)

	eng.Bind("old", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	answers(t, eng, "old")
}

// TestTable_UnboundTenantIsUnavailable: a tenant discovery has not bound yet
// is a 503, never a 404 — the table may well exist.
func TestTable_UnboundTenantIsUnavailable(t *testing.T) {
	eng := testEngine(t, eventsTable())
	u := unavailable(t, eng, "nobody")
	assert.Equal(t, causeUnbound, u.Cause)
}

// TestUnavailable_Standing: an outage only an operator can end is told apart
// from one that clears by itself, for a tenant and for a table.
func TestUnavailable_Standing(t *testing.T) {
	testEngine(t) // installs the test line
	masked := discovery.Column{Name: "m", Type: "String", Position: 8, DefaultKind: "DEFAULT", DefaultExpression: "hex(HMAC('SHA256', name, '[HIDDEN]'))"}
	with := func(c discovery.Column) *discovery.TableSchema {
		ts := eventsTable()
		ts.Columns = append(ts.Columns, c)
		return ts
	}
	bind := func(version, zone string, tables ...*discovery.TableSchema) func(*Engine) {
		return func(eng *Engine) { eng.Bind("t", version, zone, tables) }
	}
	openFails := func(err error) func(*Engine) {
		return func(eng *Engine) {
			eng.open = func(context.Context, string) (*chtypes.Library, error) { return nil, err }
			eng.Bind("t", "1.2.3.4", "UTC", nil)
		}
	}
	tests := []struct {
		name     string
		cfg      Config
		act      func(*Engine)
		standing bool
	}{
		{"not bound yet", Config{}, func(*Engine) {}, false},
		{"a table not discovered", Config{}, bind(testServerVersion, "UTC"), false},
		{"a tenant no longer served", Config{}, func(eng *Engine) {
			eng.Bind("t", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
			eng.Forget("t")
		}, false},
		{"a fetch that failed", Config{AutoFetch: true}, openFails(chtypes.ErrSourceUnreachable), false},
		{"a line chtypes does not publish", Config{AutoFetch: true}, openFails(fmt.Errorf("no 1.2: %w", chtypes.ErrArtifactUnpublished)), true},
		{"a missing artifact, autofetch off", Config{}, bind("1.2.3.4", "UTC"), true},
		{"a zone chtypes cannot load", Config{}, bind(testServerVersion, "Mars/Olympus_Mons"), true},
		{"a masked expression", Config{}, bind(testServerVersion, "UTC", with(masked)), true},
		{"a table that does not compile", Config{}, bind(testServerVersion, "UTC", with(discovery.Column{Name: "x", Type: "NoSuchType", Position: 8})), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			eng, err := NewEngine(tt.cfg)
			require.NoError(t, err)
			t.Cleanup(eng.Close)
			tt.act(eng)
			u := unavailable(t, eng, "t")
			assert.Equal(t, tt.standing, u.Standing, u.Cause)

			eng.open = eng.reg.ForContext
			eng.Bind("t", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
			answers(t, eng, "t")
			eng.Forget("t")
			assert.False(t, unavailable(t, eng, "t").Standing, "the earlier cause is gone")
		})
	}
}

// TestBind_TenantsCompileSeparateHandles: two tenants with the same table do
// not share a handle (sharing is a separate decision), and one tenant's
// rebind leaves the other's generation alone.
func TestBind_TenantsCompileSeparateHandles(t *testing.T) {
	eng := testEngine(t, eventsTable())
	eng.Bind("other", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})

	a, err := eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	b, err := eng.Table("other", "events")
	require.NoError(t, err)
	assert.NotSame(t, a, b)
	assert.NotSame(t, a.c, b.c)
	a.Release()
	b.Release()

	changed := eventsTable()
	changed.Columns = append(changed.Columns, discovery.Column{Name: "extra", Type: "String", Position: 8})
	eng.Bind("other", testServerVersion, "UTC", []*discovery.TableSchema{changed})

	a, err = eng.Table(tenant.Default, "events")
	require.NoError(t, err)
	defer a.Release()
	b, err = eng.Table("other", "events")
	require.NoError(t, err)
	defer b.Release()
	assert.Equal(t, uint64(1), a.Generation)
	assert.Equal(t, uint64(2), b.Generation)
	assert.NotContains(t, a.WireColumns, "extra")
	assert.Contains(t, b.WireColumns, "extra")
}

// TestForget_ClosesOnlyThatTenantAndDoesNotBlock: Forget is called under the
// reload lock, which must never wait on a request. With one of the tenant's
// tables held, Forget still returns at once; the tenant is Unavailable from
// that moment; its handles close once the holder lets go; and another
// tenant's handles are untouched throughout.
func TestForget_ClosesOnlyThatTenantAndDoesNotBlock(t *testing.T) {
	eng := testEngine(t, eventsTable())
	eng.Bind("gone", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})

	held, err := eng.Table("gone", "events")
	require.NoError(t, err)

	returned := make(chan struct{})
	go func() {
		eng.Forget("gone")
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("Forget blocked on a held table")
	}

	u := unavailable(t, eng, "gone")
	assert.Equal(t, causeUnbound, u.Cause)
	answers(t, eng, tenant.Default)

	// The held handle still works: the teardown waits for it.
	batch, err := held.Ingest(FormatJSONEachRow, []byte(eventsRecord))
	require.NoError(t, err)
	assert.True(t, batch.Rows[0].Accepted)

	retired := make(chan struct{})
	go func() {
		eng.retiring.Wait()
		close(retired)
	}()
	select {
	case <-retired:
		t.Fatal("teardown finished while a request still held the table")
	case <-time.After(50 * time.Millisecond):
	}
	held.Release()
	select {
	case <-retired:
	case <-time.After(5 * time.Second):
		t.Fatal("teardown did not finish after the holder released")
	}
	held.mu.RLock()
	assert.Nil(t, held.c, "the forgotten tenant's handles are closed")
	assert.Equal(t, causeRetired, held.cause)
	held.mu.RUnlock()

	answers(t, eng, tenant.Default)

	// A later Bind brings the tenant back on fresh handles.
	eng.Bind("gone", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	answers(t, eng, "gone")
}

// TestClose_WaitsForForgetAndRefusesAfterwards: shutdown leaves no teardown
// running, and nothing answers or binds after it.
func TestClose_WaitsForForgetAndRefusesAfterwards(t *testing.T) {
	eng := testEngine(t, eventsTable())
	eng.Bind("a", testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	eng.Forget("a")
	eng.Close()

	u := unavailable(t, eng, tenant.Default)
	assert.Equal(t, causeClosed, u.Cause)
	eng.Bind(tenant.Default, testServerVersion, "UTC", []*discovery.TableSchema{eventsTable()})
	u = unavailable(t, eng, tenant.Default)
	assert.Equal(t, causeClosed, u.Cause)
	eng.Forget(tenant.Default) // no-op, no panic
}

// TestEngine_ConcurrentBindTableForget runs every tenancy entry point at once
// across a few tenants, each moving between two zones. Under -race it is the
// pin that the engine and tenant maps, the per-tenant bind serialization, the
// server swaps and the background teardown are safe; every answer is either a
// verdict or an Unavailable, never a panic or a hang. The server's close
// ordering is pinned deterministically by
// TestForget_ClosesTheTenantsServerAfterItsTables.
func TestEngine_ConcurrentBindTableForget(t *testing.T) {
	eng := testEngine(t, eventsTable())
	ids := []tenant.ID{"t0", "t1", "t2", "t3"}
	schemas := func(i int) []*discovery.TableSchema {
		ts := eventsTable()
		if i%2 == 1 {
			ts.Columns = append(ts.Columns, discovery.Column{Name: "extra", Type: "String", Position: 8})
		}
		return []*discovery.TableSchema{ts}
	}

	var wg sync.WaitGroup
	for g := range 12 {
		wg.Go(func() {
			for i := range 15 {
				id := ids[(g+i)%len(ids)]
				switch (g + i) % 4 {
				case 0, 1:
					eng.Bind(id, testServerVersion, []string{"UTC", "Asia/Tokyo"}[(g/2+i)%2], schemas(i))
				case 2:
					eng.Forget(id)
				default:
					rt, err := eng.RoleTable(id, "events", RoleShape{Columns: []string{"id", "name", "ts"}})
					if err != nil {
						assert.True(t, IsUnavailable(err), "%v", err)
					} else {
						rt.Release()
					}
					tbl, err := eng.Table(id, "events")
					if err != nil {
						assert.True(t, IsUnavailable(err), "%v", err)
						continue
					}
					batch, err := tbl.Ingest(FormatJSONEachRow, []byte(eventsRecord))
					tbl.Release()
					if assert.NoError(t, err) && assert.Len(t, batch.Rows, 1) {
						assert.True(t, batch.Rows[0].Accepted, batch.Rows[0].Message)
					}
				}
			}
		})
	}
	wg.Wait()
	eng.retiring.Wait()

	for _, id := range ids {
		eng.Bind(id, testServerVersion, "UTC", schemas(0))
		answers(t, eng, id)
	}
	answers(t, eng, tenant.Default)
	assert.Len(t, eng.tenants, len(ids)+1)
}

// TestBind_LineWithoutABuild: for a ClickHouse line that chtypes does not
// publish, the log names the server's version and where the supported ones are
// listed. A fetch that failed for another reason does not send anyone there.
func TestBind_LineWithoutABuild(t *testing.T) {
	for _, tt := range []struct {
		name   string
		err    error
		linked bool
	}{
		{"not published", fmt.Errorf("no tag: %w", chtypes.ErrArtifactUnpublished), true},
		{"registry unreachable", chtypes.ErrSourceUnreachable, false},
		{"cache unusable", chtypes.ErrCacheUnusable, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.Capture(t, slog.LevelError)
			eng, err := NewEngine(Config{AutoFetch: true})
			require.NoError(t, err)
			t.Cleanup(eng.Close)
			eng.open = func(context.Context, string) (*chtypes.Library, error) { return nil, tt.err }
			eng.Bind("t", "1.2.3.4", "UTC", nil)

			records := logRecords(t, logs)
			require.Len(t, records, 1)
			assert.Equal(t, "1.2.3.4", records[0]["server_version"])
			cause, _ := records[0]["cause"].(string)
			assert.Contains(t, cause, tt.err.Error())
			assert.Equal(t, tt.linked, strings.Contains(cause, "chtypes has no build for this version"), cause)
			assert.Equal(t, tt.linked, strings.Contains(cause, supportPage), cause)
		})
	}
}
