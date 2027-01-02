// Package typelayer owns every call into the chtypes library. It compiles one
// ClickHouse schema handle per discovered table, per tenant, against the
// artifact for that tenant's server version line, and answers the questions
// the gateway would otherwise have to re-derive in Go, with the server's own
// parser:
//
//   - "would this record insert, and does it satisfy a role's insert check
//     clauses?" — Table.Ingest
//   - "does this stored row match a role's row filter?" — Table.ParseRow /
//     Row.Visible
//   - "what would this record insert for a role that may not write every
//     column, and whose absent check columns must be filled?" —
//     Engine.RoleTable
//
// Nothing outside this package imports github.com/wave-rf/chtypes/go/v2/chtypes.
package typelayer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/wave-rf/chtypes/go/v2/chtypes"

	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/observability"
	"github.com/Wave-RF/WaveHouse/pkg/chsql"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// Format is the wire format a body is parsed as. It is chtypes' own enum,
// aliased so no other package has to import the SDK to name one; only the
// constants below are formats Ingest accepts.
type Format = chtypes.Format

// The formats Ingest accepts. JSONEachRow is name-addressed (an NDJSON body is
// the same format, byte for byte); CSV and TSV are positional in declaration
// order, with ClickHouse's header auto-detection unless IngestOptions turns it
// off; the WithNames pair open with a header line that names the columns, in
// any order.
const (
	FormatJSONEachRow  = chtypes.JSONEachRow
	FormatCSV          = chtypes.CSV
	FormatTSV          = chtypes.TSV
	FormatCSVWithNames = chtypes.CSVWithNames
	FormatTSVWithNames = chtypes.TSVWithNames
)

// Causes an Unavailable carries for states of the Engine rather than of a
// table or an artifact.
const (
	causeUnbound = "no schema is bound for this tenant yet (discovery has not completed a refresh)"
	causeRetired = "tenant retired"
	causeDropped = "table no longer discovered"
	causeClosed  = "type layer closed"
)

// Config is boot-tier, read once at process start. A library is opened
// lazily, by the first Bind for its line (~120 MB resident each).
type Config struct {
	// CacheDir is the chtypes cache root (CHTYPES_CACHE semantics; the dev SDK
	// uses <dir>/v2-dev); "" means
	// $CHTYPES_CACHE, else the SDK's per-user default. The SDK's read-only
	// system layouts are searched after it either way.
	CacheDir string
	// AutoFetch fetches a line no layout holds, at its first Bind, into the
	// cache. Off, that line is its tenants' Unavailable, and NewEngine refuses
	// a host with no build made for this SDK (opensAny).
	AutoFetch bool
	// Bases are the registries and mirrors a fetch tries, in order; nil means
	// $CHTYPES_ARTIFACTS_URL, else chtypes' own registry. The 2.0.0-dev SDK
	// ignores them (with one warning); chtypes 2.0.0 honours them again.
	Bases []string
	// Offline forbids any network fetch: a line no layout holds is that
	// tenant's Unavailable (CHTYPES_ARTIFACT_MISSING) instead of a fetch.
	Offline bool
	// ParseSlots is how many windows IngestRole parses at once, and how many
	// bodies of more than one it reads at once; 0 is the default
	// (parseSlots).
	ParseSlots int
}

// Engine is the process's one chtypes registry plus every tenant's compiled
// tables. It is opened once at boot; discovery rebinds a tenant after each of
// that tenant's successful refreshes (Bind), and the tenant's teardown drops
// it (Forget).
//
// Tenants are independent: a tenant that is not bound yet, has no artifact for
// its server line (none installed, or a fetch that failed), or reports a zone
// chtypes cannot load is Unavailable on its own; a table that does not compile
// is Unavailable alone, and every other tenant keeps answering. Each tenant's
// schemas compile on a server handle of its own, in its own server zone (see
// server.go), so tenants in different zones are served side by side. Two
// tenants on the same server and database still compile separate handles.
type Engine struct {
	reg       *chtypes.Registry
	autoFetch bool
	// open is reg.ForContext; a test swaps it to fake what chtypes answers.
	open func(context.Context, string) (*chtypes.Library, error)
	// closeServer is Server.Close; a test swaps it to fail one.
	closeServer func(*chtypes.Server) error
	// ctx bounds every fetch; Close cancels it, so shutdown never waits on
	// a download.
	ctx    context.Context
	cancel context.CancelFunc
	// libs memoizes each opened line, so a rebind never goes back to the
	// registry.
	libs sync.Map // line -> *chtypes.Library

	mu      sync.RWMutex
	tenants map[tenant.ID]*tenantSet
	closed  bool
	// retiring tracks Forget's background teardowns, so Close (and a test)
	// can wait for them.
	retiring sync.WaitGroup
	// slots bounds the windows IngestRole parses at once, and long the bodies
	// of more than one window in progress: a send takes one.
	slots, long chan struct{}
}

// tenantSet is one tenant's compiled tables.
type tenantSet struct {
	id  tenant.ID
	eng *Engine

	// bindMu serializes Bind for this tenant: a manual refresh can overlap the
	// auto-refresh loop, and two binds racing would leak a handle neither of
	// them installed. retire takes it too, so a teardown waits for a bind in
	// flight instead of racing it.
	bindMu sync.Mutex
	// retired is set, under bindMu, once the set is torn down; a Bind that
	// finds it set starts over on a fresh set.
	retired bool

	// servers are the server handles the current tables compiled on, built from
	// lib, by their zone: one for zone, and one for each other that a table's
	// columns are or were in. Written under bindMu, and closed together, once no
	// table can compile on them any more (see bind and retire). userZone is the
	// tenant's user's.
	servers        map[string]*chtypes.Server
	zone, userZone string
	// logged is the server version the bind line was last logged for;
	// written under bindMu. A patch upgrade in place keeps the line's library,
	// so the library alone would not show the server drifting off its patch.
	logged string

	mu sync.RWMutex
	// lib is the library the current handles were compiled against; a change
	// invalidates every handle, because a filter or block only answers for the
	// library its schema came from.
	lib *chtypes.Library
	// cause, when non-empty, is what every Table() of this tenant reports, and
	// standing whether it is an operator's to end (Unavailable.Standing).
	cause    string
	standing bool
	tables   map[string]*Table
}

// opensAny reports whether any installed version's line resolves, from the
// cache alone, to a build made for this SDK. Installed lists every build there,
// another SDK's included; an offline Fetch answers with the SDK's own build
// filter and no network (measured with the chtypes maintainers: another
// fingerprint's build is ARTIFACT_MISSING). It checks a record only, not that
// the library loads: a truncated library still surfaces at its first Bind. A
// line holding no build for this SDK is refused offline in a few
// milliseconds (about 2 ms on an 11-build cache, SDK 2.0.0-dev.12,
// darwin-arm64); the distinct lines are still checked at once, and the
// first that resolves answers: a boot with a usable line waits for that line,
// one being refused for the slowest miss. It returns nil when a line
// resolves, else each line's error, chtypes' own.
func opensAny(opts chtypes.FetchOptions, versions []string) []error {
	opts.Offline = true
	offline, err := chtypes.NewRegistry(chtypes.WithAutoFetch(false), chtypes.WithFetchOptions(opts))
	if err != nil {
		return []error{err}
	}
	lines := make([]string, 0, len(versions))
	for _, v := range versions {
		lines = append(lines, versionLine(v))
	}
	slices.Sort(lines)
	lines = slices.Compact(lines)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resolved := make(chan error, len(lines))
	for _, line := range lines {
		go func() {
			defer observability.Crash("chtypes_boot_check", slog.String("line", line))
			_, err := offline.Fetch(ctx, line)
			resolved <- err
		}()
	}
	errs := make([]error, 0, len(lines))
	for range lines {
		err := <-resolved
		if err == nil {
			return nil
		}
		errs = append(errs, err)
	}
	return errs
}

// bootRefusal is NewEngine's error when autofetch is off and no installed
// build opens: versions are the installed ones for platform, errs opensAny's.
// "Builds for another SDK" is said only when chtypes answered every line as
// missing for this SDK; any other answer (a revoked build, a cache it cannot
// use) is passed on in chtypes' words.
func bootRefusal(platform string, versions []string, errs []error, searched []string) error {
	looked := strings.Join(searched, ", ")
	if len(versions) == 0 {
		return fmt.Errorf("chtypes: no artifact installed for %s, and autofetch is off (looked in: %s)", platform, looked)
	}
	installed := strings.Join(slices.Compact(slices.Sorted(slices.Values(versions))), ", ")
	if !slices.ContainsFunc(errs, func(err error) bool { return !errors.Is(err, chtypes.ErrArtifactMissing) }) {
		return fmt.Errorf("chtypes: no artifact installed for %s that this chtypes SDK opens (the installed %s are builds for another SDK), and autofetch is off (looked in: %s)",
			platform, installed, looked)
	}
	return fmt.Errorf("chtypes: no installed artifact for %s opens (installed: %s), and autofetch is off (looked in: %s): %w",
		platform, installed, looked, errors.Join(errs...))
}

// NewEngine opens the registry in chtypes' strict cache mode, which reads the
// fetch layer's install records and opens no library. Strict mode makes every
// fault of the cache or of an existing system layout (a directory or install
// record this user cannot read, a chtypes 0.x registry directory, a record
// nothing can re-verify) an error satisfying errors.Is(err,
// chtypes.ErrCacheUnusable), naming the path and reason, instead of a warning
// and a fall-through to a system layout; NewEngine returns it, so the process
// does not boot on a cache it cannot trust. It also fails when an explicitly
// named CacheDir does not exist (strict mode reads a missing directory as an
// empty cache, which is right for the default path but a typo here), when a
// base is not a URL, or, with AutoFetch off, when no layout searched holds a
// build made for this SDK for this host (opensAny, bootRefusal), naming the
// layouts it looked in. With AutoFetch on, a cache this process cannot write
// is a warning: a line it holds still binds,
// and a fetch into it fails at that line's first Bind, as that tenant's
// Unavailable (chtypes reports a failed write under the cache as
// CHTYPES_CACHE_UNUSABLE, reason unwritable, in every mode). Anything an
// artifact itself can be wrong about — a missing line, a refused ABI, a
// truncated library — surfaces at the first Bind for that line, as that
// tenant's Unavailable.
//
// WithPreload is deliberately not used: it opens a library at construction,
// and which lines are needed is what discovery finds out (see openLine).
func NewEngine(cfg Config) (*Engine, error) {
	strict := true
	fetchOpts := chtypes.FetchOptions{CacheDir: cfg.CacheDir, Bases: cfg.Bases, Offline: cfg.Offline, StrictCache: &strict}
	root, err := chtypes.CacheRoot(fetchOpts)
	if err != nil {
		return nil, err
	}
	searched, err := chtypes.SearchDirs(fetchOpts)
	if err != nil {
		return nil, err
	}
	if cfg.CacheDir != "" {
		if _, err := os.Stat(cfg.CacheDir); errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("chtypes: the artifact directory %s does not exist", cfg.CacheDir)
		}
	}
	reg, err := chtypes.NewRegistry(chtypes.WithAutoFetch(cfg.AutoFetch), chtypes.WithFetchOptions(fetchOpts))
	if err != nil {
		return nil, err
	}
	installed, err := reg.Installed() // strict mode's cache check; also refuses a base that is not a URL
	if err != nil {
		return nil, err
	}
	platform := runtime.GOOS + "-" + runtime.GOARCH
	var lines []string
	for _, r := range installed {
		if r.Platform == platform {
			lines = append(lines, r.Version)
		}
	}
	if !cfg.AutoFetch {
		if len(lines) == 0 {
			return nil, bootRefusal(platform, nil, nil, searched)
		}
		if errs := opensAny(fetchOpts, lines); errs != nil {
			return nil, bootRefusal(platform, lines, errs, searched)
		}
	}
	if cfg.AutoFetch {
		if err := probeWritable(root); err != nil {
			slog.Warn("chtypes cache is not writable: autofetch cannot install a missing line here; mount a writable directory at it",
				"cache", root, "error", err)
		}
	}
	slog.Info("chtypes type layer opened", "cache", root, "autofetch", cfg.AutoFetch, "installed", lines)
	ctx, cancel := context.WithCancel(context.Background())
	slots := cmp.Or(max(cfg.ParseSlots, 0), parseSlots())
	return &Engine{
		reg: reg, autoFetch: cfg.AutoFetch, open: reg.ForContext, closeServer: (*chtypes.Server).Close, ctx: ctx, cancel: cancel,
		tenants: make(map[tenant.ID]*tenantSet),
		slots:   make(chan struct{}, slots),
		long:    make(chan struct{}, slots),
	}, nil
}

// probeWritable creates dir if needed and writes and removes a file in it.
func probeWritable(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: the SDK's own cache, shared like ~/.cache
		return err
	}
	f, err := os.CreateTemp(dir, ".wavehouse-probe-*")
	if err != nil {
		return err
	}
	_ = f.Close()
	return os.Remove(f.Name())
}

// Table returns tenant id's current compiled handle for a table, read-locked.
// The caller must Release it when done; the handle stays alive and stable for
// the whole time it is held, so a concurrent rebind waits rather than pulling
// the schema out from under a request.
//
// The lock is not reentrant: a caller holding a Table must not ask for the
// same table again (Table or RoleTable) before releasing it, or it deadlocks
// against a rebind waiting between the two.
func (e *Engine) Table(id tenant.ID, name string) (*Table, error) {
	e.mu.RLock()
	set, closed := e.tenants[id], e.closed
	e.mu.RUnlock()
	if closed {
		return nil, &Unavailable{Tenant: id, Cause: causeClosed}
	}
	if set == nil {
		return nil, &Unavailable{Tenant: id, Cause: causeUnbound}
	}

	set.mu.RLock()
	cause, standing, t := set.cause, set.standing, set.tables[name]
	set.mu.RUnlock()
	if cause != "" {
		return nil, &Unavailable{Tenant: id, Cause: cause, Standing: standing}
	}
	if t == nil {
		return nil, &Unavailable{Tenant: id, Table: name, Cause: "no compiled schema (table not discovered)"}
	}
	t.mu.RLock()
	if t.c == nil {
		err := t.unavailable()
		t.mu.RUnlock()
		return nil, err
	}
	return t, nil
}

// Schema is what the table's current handle was compiled from: the schema a
// caller decides a role's shape, its checks and IngestOptions.Unsent from,
// passing it on as IngestOptions.Schema. Not the registry's, which is newer
// while a Bind runs. An error is Table's.
func (e *Engine) Schema(id tenant.ID, name string) (*discovery.TableSchema, error) {
	t, err := e.Table(id, name)
	if err != nil {
		return nil, err
	}
	defer t.Release()
	return t.schema, nil
}

// Bind resolves the library for the tenant's serverVersion and (re)compiles a
// handle per table, on a server handle in the zone its columns are in, keeping every
// compiled table whose columns, zone and library are unchanged. It is called
// synchronously from discovery's refresh hook, so it must never be fatal: a
// failure is recorded as a cause — per table for a compile refusal,
// tenant-wide for a missing artifact, a failed fetch or a zone chtypes cannot
// load — and surfaces as *Unavailable from Table. A table whose compile was
// refused is compiled again at every Bind; a table the tenant no longer has is
// closed; a tenant whose line and zone resolve again is answering again. With
// autofetch on, the first Bind for a line no layout holds downloads it
// (roughly 45–60 MB) before returning.
//
// serverTZ is the zone of the server's tables as ClickHouse reports it; ""
// means UTC, chtypes' own default, never the host's zone. Each table's Timezone
// is the one of the tenant's user, "" for the same.
func (e *Engine) Bind(id tenant.ID, serverVersion, serverTZ string, tables []*discovery.TableSchema) {
	for {
		set := e.tenantForBind(id)
		if set == nil {
			return // closed
		}
		if set.bindUnlessRetired(serverVersion, serverTZ, tables) {
			return
		}
		// Forgotten between the lookup and the lock: start over, on the fresh
		// set a lookup now creates.
	}
}

// bindUnlessRetired runs bind under s.bindMu, or reports false for a set that
// is torn down. The unlock is deferred because the router recovers a panic in
// a manual refresh, and a lock left held would block every later one.
func (s *tenantSet) bindUnlessRetired(serverVersion, serverTZ string, tables []*discovery.TableSchema) bool {
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	if s.retired {
		return false
	}
	s.bind(serverVersion, serverTZ, tables)
	return true
}

// tenantForBind returns id's set, creating it, or nil once the engine is
// closed.
func (e *Engine) tenantForBind(id tenant.ID) *tenantSet {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	set := e.tenants[id]
	if set == nil {
		set = &tenantSet{id: id, eng: e, tables: make(map[string]*Table)}
		e.tenants[id] = set
	}
	return set
}

// Forget drops a tenant: every later Table for it is Unavailable until a Bind
// binds it afresh. Its handles are closed in the background — closing a
// handle waits for the requests holding it, and the caller may be holding a
// lock that must not wait on I/O — so Forget itself never blocks on them.
func (e *Engine) Forget(id tenant.ID) {
	e.mu.Lock()
	set := e.tenants[id]
	delete(e.tenants, id)
	if set != nil && !e.closed {
		e.retiring.Add(1)
	}
	closed := e.closed
	e.mu.Unlock()
	if set == nil || closed {
		return
	}
	go func() {
		defer observability.Crash("chtypes_retire", slog.String("tenant", id.String()))
		set.retire(causeRetired)
		e.retiring.Done()
	}()
}

// Close releases every compiled handle, waiting for the requests holding them
// and for any background Forget. Libraries are never unloaded — chtypes
// deliberately has no dlclose path — so this is only for tests and shutdown;
// every later Table is Unavailable and every later Bind does nothing.
func (e *Engine) Close() {
	e.cancel()
	e.mu.Lock()
	sets := e.tenants
	e.tenants = make(map[tenant.ID]*tenantSet)
	e.closed = true
	e.mu.Unlock()
	for _, set := range sets {
		set.retire(causeClosed)
	}
	e.retiring.Wait()
}

// TenantCause is the tenant-wide cause every Table of tenant id would report,
// "" when the tenant is bound and answering. A table-level cause (a table
// that did not compile) is not tenant-wide and is not reported here.
func (e *Engine) TenantCause(id tenant.ID) string {
	e.mu.RLock()
	set := e.tenants[id]
	e.mu.RUnlock()
	if set == nil {
		return causeUnbound
	}
	set.mu.RLock()
	defer set.mu.RUnlock()
	return set.cause
}

// retire tears the set down, after any bind in flight finishes. The server
// closes last, once each table compiled on it has waited out its readers.
func (s *tenantSet) retire(cause string) {
	s.bindMu.Lock()
	defer s.bindMu.Unlock()
	s.retired = true
	s.mu.Lock()
	tables := s.tables
	s.tables = make(map[string]*Table)
	s.cause, s.standing = cause, false
	s.mu.Unlock()
	for _, t := range tables {
		t.close(cause)
	}
	s.replaceServers(nil, "", "")
}

// replaceServers makes servers the set's, zone being the server's own, then closes
// the ones before them. In that order, since a panic in a manual refresh is
// recovered: a close that panicked first would leave the next bind compiling on a
// closed server.
func (s *tenantSet) replaceServers(servers map[string]*chtypes.Server, zone, userZone string) {
	old := s.servers
	s.servers, s.zone, s.userZone = servers, zone, userZone
	for _, srv := range old {
		_ = s.eng.closeServer(srv)
	}
}

// bind is Bind's body, run under s.bindMu.
func (s *tenantSet) bind(serverVersion, serverTZ string, tables []*discovery.TableSchema) {
	tz := serverTZ
	if tz == "" {
		tz = "UTC"
	}
	userTZ := tz
	if len(tables) > 0 {
		userTZ = cmp.Or(tables[0].Timezone, tz) // every table's
	}
	s.mu.RLock()
	current := make(map[string]*Table, len(s.tables))
	for k, v := range s.tables {
		current[k] = v
	}
	prev := s.lib
	s.mu.RUnlock()

	lib, cause, standing := s.eng.openLine(serverVersion)
	servers := s.servers
	// New servers recompile every table on them, so once the swaps below are
	// done no table can compile on the old ones.
	rebuild := servers == nil || prev != lib || s.zone != tz || s.userZone != userTZ
	if cause == "" && rebuild {
		var srv *chtypes.Server
		srv, cause = newServer(lib, tz, userTZ)
		servers, standing = map[string]*chtypes.Server{tz: srv}, true
	}
	if cause != "" {
		// The tables and their server stay: if the tenant's line and zone
		// resolve again as they were, unchanged handles are kept rather than
		// recompiled.
		s.mu.Lock()
		s.cause, s.standing = cause, standing
		s.mu.Unlock()
		slog.Error("chtypes cannot serve this tenant; its ingest and row filters are unavailable",
			"tenant", s.id, "server_version", serverVersion, "server_tz", tz, "user_tz", userTZ, "cause", cause)
		return
	}
	if prev != lib || s.logged != serverVersion {
		logLibrary(s.id, serverVersion, lib)
		s.logged = serverVersion
	}

	// Compile outside every lock: a handle costs milliseconds and Table()
	// readers are on the request path.
	type pending struct {
		ts     *discovery.TableSchema
		sig    string
		c      *compiled
		cause  string
		wire   []string
		inputs []string
		cols   map[string]filterColumn
	}
	fresh := make([]pending, 0, len(tables))
	keep := make(map[string]struct{}, len(tables))
	for _, ts := range tables {
		keep[ts.Name] = struct{}{}
		zone := cmp.Or(ts.ColumnsTimezone, tz)
		sig := signature(ts, zone, userTZ)
		if !rebuild {
			if old, exists := current[ts.Name]; exists && old.answers(sig, ts.ZoneCause) {
				continue // same columns, definition, zone and library: the handle still answers, or a compile would change nothing
			}
		}
		p := pending{ts: ts, sig: sig, cause: ts.ZoneCause}
		decl := declsOf(ts.Columns)
		srv := servers[zone]
		if p.cause == "" && srv == nil {
			if srv, p.cause = newServer(lib, zone, zone); p.cause == "" {
				servers[zone] = srv
			}
		}
		if p.cause == "" {
			if p.c, p.cause = compileSchema(s.id, lib, srv, ts, decl); strings.Contains(p.cause, "schema-server-zone") {
				p.cause += ", a time in the zone " + zone + ": give each time in its type a time zone"
			}
		}
		if p.cause == "" {
			p.c.alone.cols, p.c.alone.probing = decl, readsProbing
			table := p.c
			table.alone.compile = func(cols []colDecl) (*compiled, string) {
				c, cause := compileColumns(lib, srv, cols)
				if c == nil {
					return nil, cause
				}
				return c.writtenAs(table, lib, srv)
			}
			p.c.alone.reads = func(cols []colDecl, name string) bool {
				return readBy(lib, srv, cols, name, "DEFAULT", "MATERIALIZED", "ALIAS")
			}
			p.c.keyed = keyedColumns(p.c.desc, ts.ObjectsAsText)
			if userTZ != zone {
				p.c.userTZ = userTZ
			}
			p.wire = wireColumns(p.c.desc)
			p.inputs = inputColumns(lib, srv, decl, p.wire)
			if p.cols, p.cause = declaredColumns(lib, p.c.desc, userTZ); p.cause != "" {
				p.c.close()
				p.c = nil
			}
		}
		switch {
		case ts.ZoneCause != "":
			slog.Error("no one time zone is known for a table's columns; its ingest and row filters are unavailable", "tenant", s.id, "table", ts.Name, "server_tz", tz, "user_tz", userTZ, "cause", p.cause)
		case p.cause != "":
			slog.Error("chtypes could not compile table schema", "tenant", s.id, "table", ts.Name, "cause", p.cause)
		}
		fresh = append(fresh, p)
	}

	// Swap each table under its own lock and NOT under s.mu: taking a table's
	// write lock waits for that table's in-flight requests, and holding the
	// tenant lock through that wait would stall lookups for every other table.
	added := make(map[string]*Table, len(fresh))
	for _, p := range fresh {
		t, exists := current[p.ts.Name]
		if !exists {
			// Nobody holds a pointer to a new table yet, so it is filled before
			// it is published rather than swapped.
			t = &Table{Name: p.ts.Name, tenant: s.id, Generation: 1}
			t.install(p.ts, p.c, p.cause, p.wire, p.inputs, p.cols, p.sig)
			added[p.ts.Name] = t
			continue
		}
		t.mu.Lock()
		old := t.detachLocked()
		t.Generation++
		t.install(p.ts, p.c, p.cause, p.wire, p.inputs, p.cols, p.sig)
		t.mu.Unlock()
		old.close()
	}

	s.mu.Lock()
	s.lib = lib
	s.cause, s.standing = "", false
	for name, t := range added {
		s.tables[name] = t
	}
	var dropped []*Table
	for name, t := range s.tables {
		if _, still := keep[name]; !still {
			dropped = append(dropped, t)
			delete(s.tables, name)
		}
	}
	s.mu.Unlock()

	for _, t := range dropped {
		t.close(causeDropped)
	}
	if rebuild {
		// Every table that compiled on the old servers is swapped or closed by
		// now, each after its readers let go, so nothing can compile on them.
		s.replaceServers(servers, tz, userTZ)
	}
}

// logLibrary records, once each time a tenant's library or its server's
// version changes, which artifact answers for the tenant's server. A server
// on another patch of the line is answered by the line's artifact, and
// patches can differ.
func logLibrary(id tenant.ID, serverVersion string, lib *chtypes.Library) {
	if res := lib.Resolved(); res != nil {
		if _, seen := warnedLibs.LoadOrStore(lib, true); !seen {
			for _, w := range res.Warnings {
				slog.Warn("chtypes SDK warning", "chtypes_version", lib.Version, "message", w)
			}
		}
	}
	attrs := []any{"tenant", id, "server_version", serverVersion, "chtypes_version", lib.Version}
	if lib.Version == strings.TrimPrefix(strings.TrimSpace(serverVersion), "v") {
		slog.Info("chtypes library bound", attrs...)
		return
	}
	slog.Warn("chtypes library bound from another patch of the server's line; verdicts follow the artifact's patch",
		attrs...)
}

// warnedLibs is the libraries whose fetch warnings were logged: once each.
var warnedLibs sync.Map

// Table is one compiled shape: one schema handle every request shares, plus
// the caches built over it. Fields are written only under the exclusive lock a
// rebind takes, so a holder of a Release-pending read lock sees a consistent
// set.
//
// A Table is either the discovered table's own schema (Engine.Table) or a
// role's view of it (Engine.RoleTable): the same handle and caches, read under
// the base table's lock, with the role's shape added to every parse. Both
// export the table's whole wire row.
type Table struct {
	Name       string
	Generation uint64
	// WireColumns is declaration order minus MATERIALIZED/ALIAS/EPHEMERAL —
	// exactly the columns the export emits, and therefore exactly what the
	// message envelope's Columns must carry. It is read off the COMPILED handle
	// (Schema.Describe), not recomputed from discovery, so it is a property of
	// the thing that produced the bytes.
	WireColumns []string

	tenant tenant.ID
	mu     sync.RWMutex
	// inputs is the INSERT column list a name-addressed body is parsed with
	// (see inputColumns); nil parses with no list, which reads WireColumns.
	inputs []string
	// c is the compiled handle; nil means unavailable.
	c *compiled
	// schema is what c was compiled from (Engine.Schema).
	schema *discovery.TableSchema
	// cols maps every column the compiled schema declares, of every kind, to
	// how render writes a predicate over it — what render tests a predicate's
	// column against.
	cols map[string]filterColumn
	// cause is why c is nil, and standing whether it is an operator's to end.
	cause    string
	standing bool
	sig      string
	// role is a role's view of the base table; nil on the base table.
	role *roleView
	// notices rate-limits the base table's log lines a request can cause.
	notices observability.Notices
}

// Release drops the read lock taken by Engine.Table or Engine.RoleTable; a
// role's view holds its base table's.
func (t *Table) Release() {
	if t.role != nil {
		t.role.base.mu.RUnlock()
		return
	}
	t.mu.RUnlock()
}

// answers reports whether the table already serves sig, compiled, or refuses it for
// zoneCause, which is part of sig.
func (t *Table) answers(sig, zoneCause string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.sig == sig && (t.c != nil || zoneCause != "")
}

// unavailable is why the table has no handle. The caller holds t.mu.
func (t *Table) unavailable() *Unavailable {
	return &Unavailable{Tenant: t.tenant, Table: t.Name, Cause: t.cause, Standing: t.standing}
}

// install sets a freshly compiled shape, or the cause it did not compile,
// which the same schema gives again. The caller holds t.mu exclusively, or is
// the only goroutine that can see t.
func (t *Table) install(ts *discovery.TableSchema, c *compiled, cause string, wire, inputs []string, cols map[string]filterColumn, sig string) {
	t.c, t.cause, t.standing = c, cause, cause != ""
	t.WireColumns, t.inputs, t.cols, t.sig = wire, inputs, cols, sig
	schema := *ts
	t.schema = &schema // its own, so no two compiles share one
}

// detachLocked takes the handle off the table. The caller holds t.mu
// exclusively — so no request is using the detached handle — and closes it
// after unlocking.
func (t *Table) detachLocked() *compiled {
	c := t.c
	t.c = nil
	return c
}

// close tears the handle down, waiting for this shape's readers first; a
// later Table() reports cause.
func (t *Table) close(cause string) {
	t.mu.Lock()
	c := t.detachLocked()
	t.cause, t.standing = cause, false
	t.mu.Unlock()
	c.close()
}

// signature is the column shape, definition, zone and typing of objects a handle was
// compiled for: a key, partition or TTL change recompiles as a column change does. An
// unchanged signature keeps the handle and the generation, so a refresh that
// discovers nothing new costs no compiles and invalidates no cached filter; a
// zone change is a new server and a new generation, so no filter built under
// the old zone survives it.
func signature(ts *discovery.TableSchema, tz, userTZ string) string {
	var b strings.Builder
	for _, c := range ts.Columns {
		fmt.Fprintf(&b, "%d\x1f%s\x1f%s\x1f%s\x1f%s\x1e",
			c.Position, c.Name, c.Type, c.DefaultKind, c.DefaultExpression)
	}
	fmt.Fprintf(&b, "%s\x1e%s\x1e%s\x1e%t\x1e%s", tz, ts.ZoneCause, userTZ, ts.ObjectsAsText, ts.DDL)
	return b.String()
}

// wireColumns is what the export emits, read off the compiled handle:
// declaration order minus the three kinds a positional INSERT never carries.
// MATERIALIZED and ALIAS are computed by the server; EPHEMERAL is insert-only
// and never stored. Taking it from the handle rather than from discovery makes
// the wire list a property of the handle that produced the bytes, which is
// what ParseRow's drift check actually wants.
func wireColumns(desc []chtypes.Column) []string {
	out := make([]string, 0, len(desc))
	for _, c := range desc {
		switch c.DefaultKind {
		case chtypes.KindMaterialized, chtypes.KindAlias, chtypes.KindEphemeral:
			// Never serialized by the export.
		case chtypes.KindNone, chtypes.KindDefault:
			out = append(out, c.Name)
		default:
			// A kind this build does not know is treated as ordinary, matching
			// the discovery-side fallback: dropping it would silently change
			// the arity of every exported line.
			out = append(out, c.Name)
		}
	}
	return out
}

// WireColumnsOf is the wire column list of a discovered table — what a
// full-width envelope's Columns carry — computed from discovery alone, for a
// caller that holds no compiled handle (the stream's connect-time schema
// frame). It answered identically to the handle on every artifact measured.
func WireColumnsOf(ts *discovery.TableSchema) []string {
	out := make([]string, 0, len(ts.Columns))
	for _, c := range ts.Columns {
		switch c.DefaultKind {
		case "MATERIALIZED", "ALIAS", "EPHEMERAL":
		default:
			out = append(out, c.Name)
		}
	}
	return out
}

// inputColumns is the INSERT column list a name-addressed body (JSONEachRow,
// CSVWithNames, TSVWithNames) is parsed with: the wire columns plus every
// EPHEMERAL column a record may supply, in declaration order. nil when no
// EPHEMERAL column qualifies — the body is then parsed with no list, which
// reads exactly the wire columns. A role's view lists the subset it may write.
//
// Listing an EPHEMERAL column is what lets a record supply it at all. With no
// list, ClickHouse's readers know only the stored columns and refuse it as an
// unknown field (117). Listed, its value is read and is in scope for the
// DEFAULT expressions over it, which chtypes computes and exports, while the
// value itself is never exported (measured on the 26.8 artifact). Positional
// CSV and TSV never get the list: their fields map to the wire columns by
// position, and an extra slot would shift every field after it.
//
// An EPHEMERAL column qualifies only when a DEFAULT expression reads it and
// no expression the server computes does:
//
//   - The worker inserts the exported row, so ClickHouse computes each
//     MATERIALIZED column itself, with every EPHEMERAL column at its own
//     default. A value one of those reads would be silently ignored, so the
//     column stays unlisted and a record naming it is refused instead.
//   - A DEFAULT is the only place an ephemeral value can go. And listing one
//     no DEFAULT reads makes the 26.8 artifact reject, with no code, every
//     record that omits it whenever the table computes any column (measured):
//     an unread column would cost every record its verdict to accept a value
//     that changes nothing.
func inputColumns(lib *chtypes.Library, srv *chtypes.Server, cols []colDecl, wire []string) []string {
	var ephemeral []string
	for _, c := range cols {
		if c.DefaultKind == "EPHEMERAL" &&
			readBy(lib, srv, cols, c.Name, "DEFAULT") && !readBy(lib, srv, cols, c.Name, "MATERIALIZED", "ALIAS", "EPHEMERAL") {
			ephemeral = append(ephemeral, c.Name)
		}
	}
	if len(ephemeral) == 0 {
		return nil
	}
	listed := make(map[string]bool, len(wire)+len(ephemeral))
	for _, n := range wire {
		listed[n] = true
	}
	for _, n := range ephemeral {
		listed[n] = true
	}
	out := make([]string, 0, len(listed))
	for _, c := range cols {
		if listed[c.Name] {
			out = append(out, c.Name)
		}
	}
	return out
}

// readBy reports whether an expression of one of kinds reads column name,
// asking the compiler rather than parsing SQL in Go: the table is compiled on
// srv without name, every other kind's expression dropped, so a reference to
// name fails the compile. Any refusal counts as a read. It compiles only when
// a column of those kinds has an expression at all.
func readBy(lib *chtypes.Library, srv *chtypes.Server, cols []colDecl, name string, kinds ...string) bool {
	probe := make([]colDecl, 0, len(cols))
	reads := false
	for _, c := range cols {
		switch {
		case c.Name == name:
			continue
		case c.DefaultExpression == "":
		case slices.Contains(kinds, c.DefaultKind):
			reads = true
		case c.DefaultKind == "EPHEMERAL":
			c.DefaultExpression = "" // still EPHEMERAL, at its type's default
		default:
			c.DefaultKind, c.DefaultExpression = "", ""
		}
		probe = append(probe, c)
	}
	if !reads {
		return false
	}
	stmt, err := createTable(lib, probe)
	if err != nil {
		return true
	}
	s, err := lib.CompileTable(stmt, chtypes.OnServer(srv), chtypes.WithSettings(probeSettings))
	if err != nil {
		return true
	}
	_ = s.Close()
	return false
}

// filterColumn is how render writes a predicate over one column.
type filterColumn struct {
	ident  string // lib.QuoteIdentifier's spelling
	claims chsql.ClaimType
	list   bool // an `in` list binds as one array (chsql.ListType)
	json   bool // the type is or holds JSON (comparesWhole)
}

// typeWords matches the words of a type's spelling, each quoted name as one.
var typeWords = regexp.MustCompile("'(?:[^'\\\\]|\\\\.)*'|`(?:[^`\\\\]|\\\\.)*`|\\w+")

// holdsJSON reports whether a column of colType is JSON or has it inside, as a
// Variant or an Array may.
func holdsJSON(colType string) bool {
	return slices.Contains(typeWords.FindAllString(colType, -1), "JSON")
}

// declaredColumns maps every column name the compiled schema knows, of every
// kind, to its identifier as lib.QuoteIdentifier spells it (ClickHouse's own
// backQuote, always quoted) and to how a claim compares with it. It is the set
// render tests a predicate's column against: answering "no such column" here
// keeps a misspelled policy from costing a compile and a log line per
// generation. A role's view shares it, so a check over a column the role may
// not write tests what the INSERT stores there. Quoting once per compile keeps
// a C call off render's per-event path. A non-empty second return is the cause.
func declaredColumns(lib *chtypes.Library, desc []chtypes.Column, tz string) (map[string]filterColumn, string) {
	m := make(map[string]filterColumn, len(desc))
	for _, c := range desc {
		q, err := lib.QuoteIdentifier(c.Name)
		if err != nil {
			return nil, fmt.Sprintf("cannot quote column %q: %s", c.Name, err)
		}
		m[c.Name] = filterColumn{ident: q, claims: chsql.ClaimTypeOf(chsql.WithZone(c.Type, tz)), list: chsql.ListType(c.Type), json: holdsJSON(c.Type)}
	}
	return m, ""
}
