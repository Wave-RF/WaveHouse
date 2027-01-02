package app

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/Wave-RF/WaveHouse/internal/cache"
	"github.com/Wave-RF/WaveHouse/internal/config"
	"github.com/Wave-RF/WaveHouse/internal/dedupe"
	"github.com/Wave-RF/WaveHouse/internal/dedupe/dedupetest"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/settings"
	"github.com/Wave-RF/WaveHouse/internal/stream"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/logtest"
	"github.com/Wave-RF/WaveHouse/internal/testutil/storedir"
	"github.com/Wave-RF/WaveHouse/internal/typelayer/typelayertest"
	model "github.com/Wave-RF/WaveHouse/pkg/settings"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

// A test that touches process-wide state stays serial: the default logger
// (capturing it, or New replacing it with otel logs on), the global OTel
// providers (Prometheus or otel on), the environment, or signals. Every app
// boots against a ClickHouse address that is guaranteed closed, so the
// boot-time schema discovery fails fast and deterministically (the degraded
// path) no matter what is listening on the developer's :9000.

// closedAddr returns a 127.0.0.1 address nothing listens on: bind an
// ephemeral port, then release it.
func closedAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// refusedAddr returns a 127.0.0.1 address that refuses connections for as
// long as the test process runs: a socket bound to an ephemeral port, never
// listened on and never closed. Not closed with the test, because a cleanup
// registered here by a settings rewrite runs before the one that closes the
// app, whose discovery may still be dialing the address; the process's exit
// frees the few hundred sockets. closedAddr's port is free again once it returns,
// and a listener opened later in the process (the test's own, an httptest
// server) can be given it; a ClickHouse client that then dials it reaches a
// server that never answers its handshake, and the read outlives the cancel
// that a shutdown waits on. For the addresses a test never listens on itself.
func refusedAddr(t *testing.T) string {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)
	require.NoError(t, syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	sa, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(sa.(*syscall.SockaddrInet4).Port))
}

// closedPort is closedAddr's port number, for the config fields that take one.
func closedPort(t *testing.T) int {
	t.Helper()
	tcp, err := net.ResolveTCPAddr("tcp", closedAddr(t))
	require.NoError(t, err)
	return tcp.Port
}

// writeSettings materializes the embedded seed with the ClickHouse native and
// HTTP ports pointed at closed ones — the query paths speak HTTP, so a
// developer's ClickHouse on :8123 must not answer them — then applies patch to
// config.json's top-level blocks (each value re-marshaled whole).
func writeSettings(t *testing.T, patch map[string]any) string {
	t.Helper()
	files, err := model.Seed()
	require.NoError(t, err)
	var doc map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(files[model.FileConfig], &doc))
	var ch map[string]any
	require.NoError(t, json.Unmarshal(doc["clickhouse"], &ch))
	ch["addr"] = refusedAddr(t)
	ch["http_port"] = closedPort(t)
	doc["clickhouse"], err = json.Marshal(ch)
	require.NoError(t, err)
	// The seed's auth block validates no token; the tests mint HMAC tokens.
	var au map[string]any
	require.NoError(t, json.Unmarshal(doc["auth"], &au))
	au["jwt_secret"] = testJWTSecret
	doc["auth"], err = json.Marshal(au)
	require.NoError(t, err)
	for key, val := range patch {
		doc[key], err = json.Marshal(val)
		require.NoError(t, err)
	}
	files[model.FileConfig], err = json.Marshal(doc)
	require.NoError(t, err)

	dir := t.TempDir()
	for name, data := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	return dir
}

// testJWTSecret is the HMAC secret writeSettings gives the default tenant's
// auth block; deliberately not testutil.TestJWTSecret, so a token minted
// with that one is a wrong-secret token here.
const testJWTSecret = "unit-test-secret"

func testConfig(t *testing.T, settingsDir string) *config.Config {
	t.Helper()
	return &config.Config{
		DataDir:  storedir.New(t),
		Server:   config.Server{Port: closedPort(t), ShutdownTimeout: 2},
		MQ:       config.MQ{Backend: config.MQEmbedded, AckWait: mq.DefaultAckWait, MaxAckPending: mq.DefaultMaxAckPending, Prefetch: mq.DefaultPrefetch},
		Ingest:   config.Ingest{ParseTimeout: 30 * time.Second, MaxParseTimeout: 5 * time.Minute},
		Cache:    config.Cache{Backend: config.CacheLocal, L1MaxCost: 1 << 20},
		Dedupe:   config.Dedupe{Backend: config.DedupePebble},
		Coord:    config.Coord{Backend: config.CoordLocal},
		Roles:    config.AllRoles(),
		Settings: config.Settings{Dir: settingsDir},
	}
}

// guardGlobals restores the process-wide state New may replace — the default
// logger, and the OTel providers when Prometheus/OTLP is on — for a serial
// test that turns them on or swaps the logger itself.
func guardGlobals(t *testing.T) {
	t.Helper()
	savedLogger := slog.Default()
	savedProp := otel.GetTextMapPropagator()
	savedTP := otel.GetTracerProvider()
	savedMP := otel.GetMeterProvider()
	t.Cleanup(func() {
		slog.SetDefault(savedLogger)
		otel.SetTextMapPropagator(savedProp)
		otel.SetTracerProvider(savedTP)
		otel.SetMeterProvider(savedMP)
	})
}

func newApp(t *testing.T, cfg *config.Config, opts Options) *App {
	t.Helper()
	opts.Config = cfg
	a, err := newForTest(t.Context(), t, opts)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, a.Close(context.Background())) })
	return a
}

// newForTest is New for a test. A boot with the api role opens the type
// layer, which, with a test config's autofetch off, refuses to start without a
// chtypes artifact, so the artifact is fetched first and such a test is
// skipped where it cannot be — or failed under WAVEHOUSE_TEST_REQUIRE_CHTYPES=1,
// as CI runs it.
func newForTest(ctx context.Context, t *testing.T, opts Options) (*App, error) {
	t.Helper()
	if opts.Config != nil && opts.Config.Has(config.RoleAPI) {
		typelayertest.SkipWithoutArtifact(t)
	}
	return New(ctx, opts)
}

func get(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
	return rec
}

func TestNew_DegradedBootServesDiagnostics(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t, writeSettings(t, nil))
	a := newApp(t, cfg, Options{Build: BuildInfo{Version: "1.2.3", GitCommit: "abc", BuildTime: "now"}})

	rec := get(t, a.Handler(), "/livez")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "boot without ClickHouse is degraded, not fatal")
	assert.Contains(t, rec.Body.String(), "schema discovery")

	rec = get(t, a.Handler(), "/version")
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), `"version":"1.2.3"`)

	assert.NotNil(t, a.Registry())
	assert.NotNil(t, a.MQ())
	assert.NotNil(t, a.Types())
	assert.NoError(t, a.Close(context.Background()))
	assert.NoError(t, a.Close(context.Background()), "Close is idempotent")
}

// A flat directory's registry holds the default tenant only: no header and
// "0" reach the route, any other well-formed id is a 404, a malformed one a
// 400, and the ops tree never looks at the header. A 503 is the handler's own
// answer — boot is degraded without ClickHouse — so it proves the tenant
// resolved.
func TestNew_TenantHeaderResolvesAgainstTheRegistry(t *testing.T) {
	t.Parallel()
	a := newApp(t, testConfig(t, writeSettings(t, nil)), Options{})

	tests := []struct {
		name, path, header string
		want               int
	}{
		{name: "no header", path: "/v1/health", want: http.StatusServiceUnavailable},
		{name: "default tenant", path: "/v1/health", header: "0", want: http.StatusServiceUnavailable},
		{name: "unknown tenant", path: "/v1/health", header: "acme", want: http.StatusNotFound},
		{name: "malformed tenant", path: "/v1/health", header: "a.b", want: http.StatusBadRequest},
		{name: "ops ignores the header", path: "/v1/ops/schema", header: "acme", want: http.StatusForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil)
			if tt.header != "" {
				req.Header.Set(tenant.Header, tt.header)
			}
			rec := httptest.NewRecorder()
			a.Handler().ServeHTTP(rec, req)
			assert.Equal(t, tt.want, rec.Code, "body: %s", rec.Body.String())
		})
	}
}

// A tenant the registry cannot resolve must not read as "DLQ off": off is what
// lets the ingest worker ack and drop a message it cannot read, so the miss
// parks instead. The other async getters degrade to their zero value.
func TestAsyncGetters_RegistryMiss(t *testing.T) {
	t.Parallel()
	tenants := settings.NewRegistry(&settings.Store{})
	unknown := tenant.ID("acme")

	assert.True(t, dlqFor(tenants)(unknown, "events"), "an unknown tenant's failed rows park on the DLQ")
	assert.Zero(t, perTenant(tenants, (*settings.Store).GapWindow)(unknown))
}

func TestNew_DedupeFollowsSettings(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		enabled bool
	}{
		{name: "disabled leaves the store closed", enabled: false},
		{name: "enabled opens the store", enabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := writeSettings(t, map[string]any{"dedupe": map[string]any{
				"enabled": tt.enabled, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{},
			}})
			cfg := testConfig(t, dir)
			a := newApp(t, cfg, Options{})
			assert.Equal(t, tt.enabled, a.dedup.For(tenant.Default).Open())
			_, err := os.Stat(filepath.Join(cfg.DataDir, "pebble"))
			assert.Equal(t, tt.enabled, err == nil, "the Pebble instance exists iff dedupe is on: a server with dedupe off opens nothing")
		})
	}
}

// rewriteSettings replaces config.json in dir with the seed plus patch,
// the same way an operator edit lands before a reload.
func rewriteSettings(t *testing.T, dir string, patch map[string]any) {
	t.Helper()
	src := writeSettings(t, patch)
	data, err := os.ReadFile(filepath.Join(src, model.FileConfig)) //nolint:gosec // G304: path rooted in t.TempDir()
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, model.FileConfig), data, 0o600)) //nolint:gosec // G703: dir is a t.TempDir() from writeSettings
}

func TestReload_DrivesTheRegisteredHooks(t *testing.T) {
	t.Parallel()
	// Hooks are registered in New and fired by the reload triggers Run
	// starts; a direct Reload stands in for any of the three triggers and
	// pins that the relocated hooks still follow the adopted document.
	dir := writeSettings(t, map[string]any{"mq": map[string]any{"max_bytes_gb": 1}})
	cfg := testConfig(t, dir)
	a := newApp(t, cfg, Options{})
	dedup := a.dedup.For(tenant.Default)
	require.False(t, dedup.Open())
	require.Equal(t, int64(1<<30), a.mq.MaxBytes(tenant.Default))

	rewriteSettings(t, dir, map[string]any{
		"dedupe": map[string]any{"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{}},
		"mq":     map[string]any{"max_bytes_gb": 2},
	})
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.True(t, dedup.Open(), "dedupe hook opened the store")
	// How the budget is split across the tenant's queues is internal/mq's to test.
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes(tenant.Default), "mq hook applied the new byte budget")

	rewriteSettings(t, dir, map[string]any{"mq": map[string]any{"max_bytes_gb": 2}})
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	assert.False(t, dedup.Open(), "dedupe hook closed the store")
}

// writeNestedSettings materializes a nested settings directory: tenant folder
// → the patch writeSettings applies to that tenant's config.json.
func writeNestedSettings(t *testing.T, tenants map[string]map[string]any) string {
	t.Helper()
	root := t.TempDir()
	for folder, patch := range tenants {
		require.NoError(t, os.Rename(writeSettings(t, patch), filepath.Join(root, folder)))
	}
	return root
}

// invalidQuery is a config.json patch Validate rejects.
var invalidQuery = map[string]any{"query": map[string]any{"default_max_rows": -1, "timestamp_bucket_seconds": 60}}

func componentNames(a *App) []string {
	names := make([]string, len(a.components))
	for i, c := range a.components {
		names[i] = c.name
	}
	return names
}

// A nested directory boots without a 0 folder and with a rejected tenant:
// each tenant route answers for the tenant its header names, and only the
// rejected one is refused. GET /v1/pipes/{name} stands in for the tenant
// routes because its own 404 needs no ClickHouse, so it proves the handler
// ran with a resolved store.
func TestNew_NestedDirectory(t *testing.T) {
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil, "broken": invalidQuery})
	a := newApp(t, testConfig(t, root), Options{})

	assert.NotContains(t, componentNames(a), "settings watcher", "a nested directory is reloaded by whoever wrote the folder, never watched")
	flat := newApp(t, testConfig(t, writeSettings(t, nil)), Options{})
	assert.Contains(t, componentNames(flat), "settings watcher")

	pipe := func(header string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/pipes/nope", nil)
		if header != "" {
			req.Header.Set(tenant.Header, header)
		}
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return rec
	}
	tests := []struct {
		name, header string
		wantStatus   int
		wantBody     string
	}{
		{name: "served tenant", header: "acme", wantStatus: http.StatusNotFound, wantBody: "pipe not found"},
		{name: "the tenant beside it", header: "globex", wantStatus: http.StatusNotFound, wantBody: "pipe not found"},
		{name: "rejected tenant", header: "broken", wantStatus: http.StatusServiceUnavailable, wantBody: "tenant settings are invalid"},
		{name: "unknown tenant", header: "initech", wantStatus: http.StatusNotFound, wantBody: "unknown tenant: initech"},
		{name: "no header is tenant 0, which this directory does not hold", wantStatus: http.StatusNotFound, wantBody: "unknown tenant: 0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := pipe(tt.header)
			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantBody)
		})
	}

	// Fixing the folder and reloading is the recovery, with no restart.
	rewriteSettings(t, filepath.Join(root, "broken"), nil)
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Contains(t, pipe("broken").Body.String(), "pipe not found")
}

// The control plane's loop over a nested directory, through the real wiring:
// write a tenant's folder, then reload that tenant with the operator key. An
// admin token cannot — over a nested directory the ops routes reach every
// tenant, so the operator key alone opens them.
func TestNew_NestedOperatorReloadsOneTenant(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "broken": invalidQuery})
	cfg := testConfig(t, root)
	cfg.Auth.OperatorKey = "unit-test-operator-key"
	a := newApp(t, cfg, Options{})

	// header is one name and value, or none.
	do := func(method, target string, header ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), method, target, nil)
		if len(header) == 2 {
			req.Header.Set(header[0], header[1])
		}
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return rec
	}
	operator := []string{"X-Operator-Key", cfg.Auth.OperatorKey}
	as := func(id string) []string { return []string{tenant.Header, id} }

	require.Equal(t, http.StatusServiceUnavailable, do(http.MethodGet, "/v1/pipes/nope", as("broken")...).Code)

	rewriteSettings(t, filepath.Join(root, "broken"), nil)
	rec := do(http.MethodPost, "/v1/ops/settings/reload?tenant=broken", operator...)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Contains(t, rec.Body.String(), `"adopted":true`)
	rec = do(http.MethodGet, "/v1/pipes/nope", as("broken")...)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Contains(t, rec.Body.String(), "pipe not found", "the tenant is served again, with no restart")

	// The admin reads name their tenant the same way; without it they read
	// tenant 0, which this directory does not hold.
	assert.Equal(t, http.StatusOK, do(http.MethodGet, "/v1/ops/pipes?tenant=acme", operator...).Code)
	assert.Equal(t, http.StatusNotFound, do(http.MethodGet, "/v1/ops/pipes", operator...).Code)
	assert.Equal(t, http.StatusNotFound, do(http.MethodPost, "/v1/ops/settings/reload?tenant=initech", operator...).Code)
	assert.Equal(t, http.StatusForbidden, do(http.MethodPost, "/v1/ops/settings/reload?tenant=acme").Code)
}

// A tenant that verifies against a JWKS URL and names no audience accepts a
// token its identity provider issued for another application: boot warns, by
// tenant, and says nothing for one that names it or verifies by HMAC secret
// (#320).
func TestNew_JWKSWithoutAnAudienceWarns(t *testing.T) {
	const warning = "auth.jwks_url is set with no auth.audience"
	guardGlobals(t)
	jwks := "http://" + closedAddr(t) + "/jwks.json"
	block := func(url, secret, audience string) map[string]any {
		return map[string]any{"auth": map[string]any{"jwks_url": url, "jwt_secret": secret, "audience": audience, "issuer": "", "role_claim": "role"}}
	}
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":    block(jwks, "", ""),
		"globex":  block(jwks, "", "wavehouse"),
		"initech": block("", testJWTSecret, ""),
	})
	logs := logtest.Capture(t, slog.LevelWarn)
	newApp(t, testConfig(t, root), Options{})

	var warned []string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, warning) {
			warned = append(warned, line)
		}
	}
	require.Len(t, warned, 1, "one line, for the one tenant it is true of: %s", logs.String())
	assert.Contains(t, warned[0], "acme")
}

// Over a nested directory the operator key is the only credential the ops
// tree takes, and nothing watches the directory — so booting one without the
// key leaves SIGHUP as the only reload, and boot says so rather than repeat
// the flat directory's recovery advice.
func TestNew_NestedWithoutAnOperatorKeyWarnsTheOpsTreeIsClosed(t *testing.T) {
	const warning = "no caller can reach those routes"
	boot := func(t *testing.T, settingsDir, operatorKey string) string {
		t.Helper()
		guardGlobals(t)
		logs := logtest.Capture(t, slog.LevelWarn)
		cfg := testConfig(t, settingsDir)
		cfg.Auth.OperatorKey = operatorKey
		a, err := newForTest(t.Context(), t, Options{Config: cfg})
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, a.Close(context.Background())) })
		return logs.String()
	}

	t.Run("nested, no key", func(t *testing.T) {
		assert.Contains(t, boot(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil}), ""), warning)
	})
	t.Run("nested, key set", func(t *testing.T) {
		assert.NotContains(t, boot(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil}), "unit-test-operator-key"), warning)
	})
	t.Run("flat, no key", func(t *testing.T) {
		logs := boot(t, writeSettings(t, nil), "")
		assert.NotContains(t, logs, warning)
		assert.Contains(t, logs, "no auth.operator_key set")
	})
}

// A tenant's queue budget and dedupe store follow its own folder alone:
// another tenant's reload moves neither. A rejected or removed folder keeps
// its tenant's queue at the budget it last had — removing never touches
// data — while its dedupe store closes, its seen ids kept. CORS is read per
// request, so a lost 0 folder is felt at once on the routes that read tenant
// 0's list.
func TestReload_NestedHooksFollowEachTenant(t *testing.T) {
	t.Parallel()
	dedupeOn := map[string]any{"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{}}
	grown := map[string]any{"dedupe": dedupeOn, "mq": map[string]any{"max_bytes_gb": 2}}
	root := writeNestedSettings(t, map[string]map[string]any{
		"0":    {"mq": map[string]any{"max_bytes_gb": 1}},
		"acme": {"mq": map[string]any{"max_bytes_gb": 1}},
	})
	a := newApp(t, testConfig(t, root), Options{})
	dedup0, dedupAcme := a.dedup.For(tenant.Default), a.dedup.For("acme")
	require.False(t, dedup0.Open())
	require.False(t, dedupAcme.Open())
	require.Equal(t, int64(1<<30), a.mq.MaxBytes(tenant.Default))
	require.Equal(t, int64(1<<30), a.mq.MaxBytes("acme"), "each served tenant's queue opens at boot at its own budget")
	// CORS is per tenant, not a hook's: a tenant route reads its own tenant's
	// list and the exempt routes tenant 0's (the seed's ["*"] in every folder
	// here), both through the registry, so a lost 0 folder is felt at once.
	allowOrigin := func(path string, id ...string) string {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
		req.Header.Set("Origin", "https://app.example.com")
		for _, id := range id {
			req.Header.Set(tenant.Header, id)
		}
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return rec.Header().Get("Access-Control-Allow-Origin")
	}
	require.Equal(t, "*", allowOrigin("/version"))
	require.Equal(t, "*", allowOrigin("/v1/health", "acme"))

	rewriteSettings(t, filepath.Join(root, "acme"), grown)
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.True(t, dedupAcme.Open(), "acme's dedupe switch opens acme's own store")
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes("acme"), "acme's budget resizes acme's own queue")
	assert.False(t, dedup0.Open(), "and moves nothing of tenant 0's")
	assert.Equal(t, int64(1<<30), a.mq.MaxBytes(tenant.Default))

	rewriteSettings(t, filepath.Join(root, "0"), grown)
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	assert.True(t, dedup0.Open())
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes(tenant.Default))

	rewriteSettings(t, filepath.Join(root, "0"), invalidQuery)
	_, adopted = a.tenants.Reload("test")
	require.False(t, adopted)
	assert.False(t, dedup0.Open(), "a rejected 0 folder closes tenant 0's own store, which answers no request now")
	assert.True(t, dedupAcme.Open(), "and costs acme nothing")
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes(tenant.Default), "tenant 0's queue is kept at the budget it last had")
	assert.Empty(t, allowOrigin("/version"), "the exempt routes read tenant 0 through the registry, which is no longer serving it")
	assert.Equal(t, "*", allowOrigin("/v1/health", "acme"), "acme's own routes keep acme's list")

	// A removed 0 folder is the same: the registry forgets the tenant, and
	// its queue stays at the budget it last had.
	require.NoError(t, os.RemoveAll(filepath.Join(root, "0")))
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	_, known := a.tenants.Resolve(tenant.Default)
	require.False(t, known)
	assert.False(t, dedup0.Open())
	assert.True(t, dedupAcme.Open())
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes(tenant.Default))
	assert.Equal(t, int64(2<<30), a.mq.MaxBytes("acme"))
	assert.Empty(t, allowOrigin("/version"))
	assert.Equal(t, "*", allowOrigin("/v1/health", "acme"))
}

// One dedupe store per tenant over a nested directory (#583 story 7), each
// following its own tenant's switch, and every one a share of the one Pebble
// instance at data_dir/pebble (story 3): opened by its folder's adoption,
// closed — its seen ids kept — once the folder is rejected or removed, and
// reopened over the same seen ids when the folder is back. The instance is
// open while some tenant's store is, and Close releases it.
func TestNew_NestedDedupeStoreFollowsEachTenant(t *testing.T) {
	t.Parallel()
	dedupeOn := map[string]any{"dedupe": map[string]any{"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{}}}
	root := writeNestedSettings(t, map[string]map[string]any{"acme": dedupeOn, "globex": nil, "broken": invalidQuery})
	cfg := testConfig(t, root)
	a := newApp(t, cfg, Options{})
	ctx := t.Context()

	acme, globex := a.dedup.For("acme"), a.dedup.For("globex")
	assert.True(t, acme.Open(), "acme's switch is on")
	assert.False(t, globex.Open(), "globex's is off")
	assert.DirExists(t, filepath.Join(cfg.DataDir, "pebble"), "one instance for every tenant")
	for _, id := range []string{"acme", "globex", "broken"} {
		assert.NoDirExists(t, filepath.Join(cfg.DataDir, id), "and no directory of a tenant's own")
	}
	dup, err := dedupetest.Mark(ctx, acme, eventKey)
	require.NoError(t, err)
	assert.False(t, dup)

	rewriteSettings(t, filepath.Join(root, "globex"), dedupeOn)
	a.tenants.Reload("test")
	assert.True(t, globex.Open(), "globex's reload opens globex's store")
	dup, err = dedupetest.Mark(ctx, globex, eventKey)
	require.NoError(t, err)
	assert.False(t, dup, "an id acme has seen is new to globex")

	// A reload that rejects globex's folder alone closes globex's store, and
	// nothing else: a rejected tenant answers no request, so it holds no store.
	rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
	_, adopted, known := a.tenants.ReloadTenant("globex", "test")
	require.True(t, known)
	require.False(t, adopted)
	assert.False(t, globex.Open())
	assert.True(t, acme.Open())

	// A removed folder closes its store; with none left open, the instance
	// closes too, its files staying where they are.
	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	_, known = a.tenants.Resolve("acme")
	require.False(t, known)
	assert.False(t, acme.Open(), "a tenant the registry no longer holds has its store closed")
	assert.Nil(t, a.dedupeStats(), "no store open: the instance is closed")
	entries, err := os.ReadDir(filepath.Join(cfg.DataDir, "pebble"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries)

	// Restoring the folder restores the tenant, seen ids included.
	require.NoError(t, os.Rename(writeSettings(t, dedupeOn), filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	restored := a.dedup.For("acme")
	assert.True(t, restored.Open())
	dup, err = dedupetest.Mark(ctx, restored, eventKey)
	require.NoError(t, err)
	assert.True(t, dup, "an id seen before the folder was removed is still a duplicate")

	require.NoError(t, a.Close(context.Background()))
	assert.False(t, restored.Open(), "Close releases every open store")
}

// Validate refuses a backend no layer has a case for, so the switch's default
// is reached only by a Config built by hand; it must refuse boot, not wire
// nothing.
func TestNew_RefusesALayerWithoutABackend(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		key   string
		unset func(*config.Config)
	}{
		{"dedupe.backend", func(c *config.Config) { c.Dedupe.Backend = "" }},
		{"mq.backend", func(c *config.Config) { c.MQ.Backend = "" }},
		{"cache.backend", func(c *config.Config) { c.Cache.Backend = "" }},
		{"coord.backend", func(c *config.Config) { c.Coord.Backend = "" }},
	} {
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			cfg := testConfig(t, writeSettings(t, nil))
			tc.unset(cfg)
			_, err := newForTest(t.Context(), t, Options{Config: cfg})
			require.ErrorContains(t, err, tc.key+` "" has no wiring`)
		})
	}
}

// A Pebble instance that cannot open follows the registry's own rule for the
// shape: a flat directory refuses boot, like every other store, and a nested
// one fails closed for every tenant with dedupe on, since they share the
// instance — their ingest answers 503 until a reload or a restart opens it —
// while the process, and every tenant with dedupe off, carries on.
func TestNew_DedupeOpenFailure(t *testing.T) {
	t.Parallel()
	dedupeOn := map[string]any{"dedupe": map[string]any{"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{}}}
	// A regular file where the instance's directory should be is what Pebble
	// refuses to open.
	block := func(t *testing.T, dataDir string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dataDir, "pebble"), nil, 0o600))
	}
	t.Run("flat refuses boot", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig(t, writeSettings(t, dedupeOn))
		block(t, cfg.DataDir)
		_, err := newForTest(t.Context(), t, Options{Config: cfg})
		require.ErrorContains(t, err, "dedupe open")
	})
	t.Run("nested fails closed", func(t *testing.T) {
		t.Parallel()
		root := writeNestedSettings(t, map[string]map[string]any{"acme": dedupeOn, "globex": dedupeOn, "initech": nil})
		cfg := testConfig(t, root)
		block(t, cfg.DataDir)
		a := newApp(t, cfg, Options{})
		for _, id := range []tenant.ID{"acme", "globex"} {
			store := a.dedup.For(id)
			assert.False(t, store.Open())
			_, err := dedupetest.Mark(t.Context(), store, eventKey)
			require.ErrorIs(t, err, dedupe.ErrUnavailable, "%s: switched on but not open, so its ingest fails closed", id)
		}
		_, err := dedupetest.Mark(t.Context(), a.dedup.For("initech"), eventKey)
		require.ErrorIs(t, err, dedupe.ErrDisabled, "a tenant with dedupe off is as it would be anyway")
	})
}

// A tenant's queue the MQ cannot open follows the registry's rule for the
// shape, as the dedupe store does: a flat directory refuses boot, and a nested
// one boots with that tenant's queue closed and every other tenant's open.
// The obstacle is a regular file where the embedded server keeps a stream's
// store — the embedded implementation's layout, which this test takes on to
// force the failure, as TestNew_DedupeOpenFailure does Pebble's. The failed
// open clears it, so the next publish opens the queue: each one tries again.
func TestNew_QueueOpenFailure(t *testing.T) {
	t.Parallel()
	block := func(t *testing.T, dataDir, stream string) {
		t.Helper()
		p := filepath.Join(dataDir, "nats", "jetstream", "$G", "streams", stream)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o750))
		require.NoError(t, os.WriteFile(p, nil, 0o600))
	}
	t.Run("flat refuses boot", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig(t, writeSettings(t, nil))
		block(t, cfg.DataDir, "DLQ_0")
		_, err := newForTest(t.Context(), t, Options{Config: cfg})
		require.ErrorContains(t, err, "mq open")
	})
	t.Run("nested costs the tenant alone", func(t *testing.T) {
		t.Parallel()
		// globex, not acme: opened first, acme's streams keep the streams
		// directory occupied through globex's failed open, which the server
		// would otherwise remove on a goroutine of its own while the next
		// open writes there (mq's TestEmbeddedNATS_PacesTheRetriesOfAQueueThatCannotOpen).
		cfg := testConfig(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil}))
		block(t, cfg.DataDir, "DLQ_globex")
		a := newApp(t, cfg, Options{})
		assert.Zero(t, a.mq.MaxBytes("globex"), "globex's queue did not open")
		assert.Equal(t, int64(50<<30), a.mq.MaxBytes("acme"), "and costs acme nothing")

		require.NoError(t, a.MQ().Publish(t.Context(), mq.Topic{Tenant: "globex", Table: "t"}, []byte("x")))
		assert.Equal(t, int64(50<<30), a.mq.MaxBytes("globex"), "a publish opened it at globex's budget")
	})
}

// Boot opens each served tenant's queue under New's context, as New's doc
// says: a stop signaled during boot is not held up by one open per tenant.
func TestNew_QueueSetupHonorsTheBootContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := newForTest(ctx, t, Options{Config: testConfig(t, writeSettings(t, nil))})
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "mq open")
}

// The tenants on the writer's ClickHouse address and database read the same
// tables, so an insert invalidates a table's cached results under every one
// of them — whatever their user, so across pools — and under no tenant on
// another address or database: the cache the worker is handed fans the
// namespaces out by the pools' sharing rule. The writer's own tenant is
// bumped even when it is on no pool.
func TestSharedTables_InvalidatesTheTenantsSharingTheTables(t *testing.T) {
	t.Parallel()
	sharing := map[tenant.ID][]tenant.ID{tenant.Default: {tenant.Default, "acme", "globex"}, "initech": {"initech"}}
	mock := &testutil.MockCache{}
	c := sharedTables{Cache: mock, sharing: func(id tenant.ID) []tenant.ID { return sharing[id] }}

	n, err := c.Invalidate(t.Context(), []cache.Namespace{
		{Tenant: tenant.Default, Table: "events"},
		{Tenant: tenant.Default, Table: "events", Scope: "org_1"},
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(6), n)
	assert.ElementsMatch(t, []cache.Namespace{
		{Tenant: tenant.Default, Table: "events"},
		{Tenant: tenant.Default, Table: "events", Scope: "org_1"},
		{Tenant: "acme", Table: "events"},
		{Tenant: "acme", Table: "events", Scope: "org_1"},
		{Tenant: "globex", Table: "events"},
		{Tenant: "globex", Table: "events", Scope: "org_1"},
	}, mock.GetNamespaces(), "the batch's tenant and the ones sharing its tables; initech reads another database")

	mock = &testutil.MockCache{}
	c = sharedTables{Cache: mock, sharing: func(tenant.ID) []tenant.ID { return nil }}
	_, err = c.Invalidate(t.Context(), []cache.Namespace{{Tenant: "orphan", Table: "events"}})
	require.NoError(t, err)
	assert.Equal(t, []cache.Namespace{{Tenant: "orphan", Table: "events"}}, mock.GetNamespaces(), "a writer on no pool still bumps its own")
}

// A tenant back on a pool after an absence — its folder rejected, then
// repaired; removed, then restored — was out of the fan-out while away, so
// the wiring orphans its cache as it comes back; a tenant that stayed is
// never touched, and a reload that changes nothing bumps nobody.
func TestReload_ReadmittedTenantCacheIsOrphaned(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})
	a := newApp(t, testConfig(t, root), Options{})
	// The hooks read a.cache at reload time: a recording cache from here on.
	mock := &testutil.MockCache{}
	a.cache = mock

	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Empty(t, mock.GetTenants(), "nothing readmitted, nothing orphaned")

	rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
	a.tenants.Reload("test")
	assert.Empty(t, mock.GetTenants(), "a rejection calls no InvalidateTenant (Prune drops its index)")
	rewriteSettings(t, filepath.Join(root, "globex"), nil)
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, []tenant.ID{"globex"}, mock.GetTenants(), "repaired: back on a pool, its cache orphaned")

	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	require.NoError(t, os.Rename(writeSettings(t, nil), filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	assert.Equal(t, []tenant.ID{"globex", "acme"}, mock.GetTenants(), "restored: the same")
}

// pruneRecorder is a cache that records, at each Prune, which of the tenants
// it is asked about are still served.
type pruneRecorder struct {
	testutil.MockCache
	mu     sync.Mutex
	served []map[tenant.ID]bool
}

func (p *pruneRecorder) Prune(served func(tenant.ID) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.served = append(p.served, map[tenant.ID]bool{"acme": served("acme"), "globex": served("globex")})
}

func (p *pruneRecorder) last() map[tenant.ID]bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.served) == 0 {
		return nil
	}
	return p.served[len(p.served)-1]
}

// Every reload prunes the cache's version index down to the tenants served,
// so a tenant rejected or removed stops holding it (#262).
func TestReload_PrunesCacheIndexToServedTenants(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})
	a := newApp(t, testConfig(t, root), Options{})
	_, ok := a.cache.(pruner)
	require.True(t, ok, "the wired cache prunes")

	rec := &pruneRecorder{}
	a.cache = rec

	rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
	a.tenants.Reload("test")
	assert.Equal(t, map[tenant.ID]bool{"acme": true, "globex": false}, rec.last(), "rejected")

	rewriteSettings(t, filepath.Join(root, "globex"), nil)
	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	assert.Equal(t, map[tenant.ID]bool{"acme": false, "globex": true}, rec.last(), "removed; the repaired one served again")
}

// redisTestConfig is testConfig with cache.backend=redis at addr, carrying
// the defaults Load would apply.
func redisTestConfig(t *testing.T, settingsDir, addr string) *config.Config {
	t.Helper()
	cfg := testConfig(t, settingsDir)
	cfg.Cache = config.Cache{Backend: config.CacheRedis, Redis: config.CacheRedisConfig{
		Addrs: []string{addr}, Mode: config.RedisStandalone, KeyPrefix: "wh",
		Timeout: 100 * time.Millisecond, DialTimeout: 200 * time.Millisecond,
		MaxValueBytes: 1 << 20, CompressMinBytes: 1 << 10, VersionTTL: time.Hour,
	}}
	cfg.Dedupe.Lease, cfg.Dedupe.ReserveConcurrency, cfg.Dedupe.Shards = 30*time.Second, 64, 1
	require.NoError(t, cfg.Validate())
	return cfg
}

// cache.backend=redis wires the shared backend. A server that cannot be
// reached does not refuse boot: the cache starts bypassed, and the reload
// hook that prunes an in-process index leaves it alone.
func TestNew_RedisCacheBootsBypassedWhenUnreachable(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})
	a := newApp(t, redisTestConfig(t, root, closedAddr(t)), Options{})
	_, ok := a.cache.(*cache.RedisCache)
	require.True(t, ok, "cache is %T", a.cache)
	assert.Contains(t, componentNames(a), "cache")

	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test") // the prune hook must not trip on a non-pruner

	entry, snap, err := a.cache.Lookup(t.Context(), "globex", "sha", nil)
	require.NoError(t, err)
	assert.Nil(t, entry.Value, "bypassed: a miss")
	assert.NoError(t, a.cache.Set(t.Context(), snap, []byte("v"), time.Minute), "and the fill a no-op")
}

// A TLS file that went missing between validation and wiring refuses boot,
// naming the key.
func TestNew_RedisCacheRefusesAnUnreadableTLSFile(t *testing.T) {
	t.Parallel()
	cfg := redisTestConfig(t, writeSettings(t, nil), closedAddr(t))
	cfg.Cache.Redis.TLS = config.CacheRedisTLS{Enabled: true, CAFile: filepath.Join(t.TempDir(), "gone.pem")}
	_, err := newForTest(t.Context(), t, Options{Config: cfg})
	require.ErrorContains(t, err, "cache init: cache.redis.tls.ca_file")
}

// The boot config's defaults are the backend's, and a compress_min_bytes of
// 0 reaches the backend as its "never compress" rather than its default.
// Driven from Load, not a literal, so a default changed on one side only
// fails here.
func TestRedisConfig_FromLoadedDefaults(t *testing.T) {
	t.Setenv("WH_SETTINGS_DIR", t.TempDir())
	t.Setenv("WH_CACHE_BACKEND", "redis")
	t.Setenv("WH_CACHE_REDIS_ADDRS", "a:6379")
	t.Setenv("WH_CACHE_REDIS_PASSWORD", "pw")
	loaded, err := config.Load(filepath.Join(t.TempDir(), "none.yaml"))
	require.NoError(t, err)
	got, err := redisConfig(loaded.Cache.Redis)
	require.NoError(t, err)
	assert.Equal(t, cache.RedisConfig{
		Addrs: []string{"a:6379"}, Mode: cache.RedisStandalone, Password: "pw",
		KeyPrefix: cache.DefaultRedisKeyPrefix, Timeout: cache.DefaultRedisTimeout,
		DialTimeout: cache.DefaultRedisDialTimeout, MaxValueBytes: cache.DefaultRedisMaxValueBytes,
		CompressMinBytes: cache.DefaultRedisCompressMinBytes, VersionTTL: cache.DefaultRedisVersionTTL,
	}, got)

	t.Setenv("WH_CACHE_REDIS_COMPRESS_MIN_BYTES", "0")
	t.Setenv("WH_CACHE_REDIS_MODE", "cluster")
	t.Setenv("WH_CACHE_REDIS_ADDRS", "a:6379,b:6379")
	loaded, err = config.Load(filepath.Join(t.TempDir(), "none.yaml"))
	require.NoError(t, err)
	got, err = redisConfig(loaded.Cache.Redis)
	require.NoError(t, err)
	assert.Zero(t, got.CompressMinBytes, "the backend's never, not its default")
	assert.Equal(t, cache.RedisCluster, got.Mode)
	assert.Equal(t, []string{"a:6379", "b:6379"}, got.Addrs, "a cluster's seeds")
	assert.Equal(t, cache.RedisSentinel, config.RedisSentinel)
}

// Username, DB and TLS are zero on both sides of TestRedisConfig_FromLoadedDefaults'
// assert.Equal, so deleting any of their three mapping lines in redisConfig
// would pass it anyway. Drive all three through config.Load to a non-zero
// value and assert on them directly.
func TestRedisConfig_UsernameDBTLSMapped(t *testing.T) {
	t.Setenv("WH_SETTINGS_DIR", t.TempDir())
	t.Setenv("WH_CACHE_BACKEND", "redis")
	t.Setenv("WH_CACHE_REDIS_ADDRS", "a:6379")
	t.Setenv("WH_CACHE_REDIS_USERNAME", "u")
	t.Setenv("WH_CACHE_REDIS_DB", "2")
	t.Setenv("WH_CACHE_REDIS_TLS_ENABLED", "true")
	t.Setenv("WH_CACHE_REDIS_TLS_SERVER_NAME", "r.internal")
	loaded, err := config.Load(filepath.Join(t.TempDir(), "none.yaml"))
	require.NoError(t, err)
	got, err := redisConfig(loaded.Cache.Redis)
	require.NoError(t, err)
	assert.Equal(t, "u", got.Username)
	assert.Equal(t, 2, got.DB)
	require.NotNil(t, got.TLS)
	assert.Equal(t, "r.internal", got.TLS.ServerName)
}

// keepalive is a config.json patch setting the stream block's keepalive pair.
func keepalive(interval, buckets int) map[string]any {
	return map[string]any{"stream": map[string]any{"keepalive_interval": interval, "keepalive_buckets": buckets, "gap_window_minutes": 15, "subscriber_queue": 64}}
}

// hookedKeepalives opens the settings directory dir and builds its tenants'
// wheels, reconciled after every reload as wireStreaming hooks them.
func hookedKeepalives(t *testing.T, dir string) (*settings.Registry, *keepalives) {
	t.Helper()
	tenants, findings := settings.Open(dir)
	require.NotNil(t, tenants, "findings: %v", findings)
	k := newKeepalives(tenants, (*settings.Store).Keepalive)
	tenants.AfterAdopt(func([]tenant.ID) { k.reconcile() })
	k.reconcile()
	return tenants, k
}

// nudges waits for every wheel to come to rest, then counts the keepalives
// sub has been sent since the last count.
func nudges(sub *stream.Subscriber) int {
	synctest.Wait()
	n := 0
	for {
		select {
		case <-sub.Frames():
			n++
		default:
			return n
		}
	}
}

// Each tenant's streams are nudged at that tenant's own
// stream.keepalive_interval (#597), to the second: the clock is synctest's,
// so the intervals are ones a settings directory spells. A reload that
// shortens one tenant's interval — the tenant asking for one second, which
// used to set every tenant's cadence — leaves the other's next keepalive
// where it was due, and a reload of a tenant's own interval reshapes its
// wheel in place with its open stream still on it.
func TestKeepalives_EachTenantAtItsOwnInterval(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": keepalive(30, 3), "globex": keepalive(10, 2)})
	synctest.Test(t, func(t *testing.T) {
		tenants, k := hookedKeepalives(t, root)
		reload := func(id tenant.ID, patch map[string]any) {
			t.Helper()
			rewriteSettings(t, filepath.Join(root, id.String()), patch)
			_, adopted, known := tenants.ReloadTenant(id, "test")
			require.True(t, known)
			require.True(t, adopted)
		}
		// A stream that opens before Run turns the wheels waits on its
		// tenant's, and its first period starts with Run.
		acme, globex := stream.NewSubscriber(nil, nil), stream.NewSubscriber(nil, nil)
		acmeWheel, globexWheel := k.For("acme"), k.For("globex")
		acmeWheel.Add(acme)
		globexWheel.Add(globex)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go k.run(ctx)

		time.Sleep(29 * time.Second)
		assert.Equal(t, 2, nudges(globex), "globex's stream every 10 seconds")
		assert.Zero(t, nudges(acme), "acme's not before its own 30")
		time.Sleep(time.Second)
		assert.Equal(t, 1, nudges(acme))
		assert.Equal(t, 1, nudges(globex))

		// 0:45 — globex asks for one second, halfway through acme's period.
		time.Sleep(15 * time.Second)
		assert.Equal(t, 1, nudges(globex))
		reload("globex", keepalive(1, 1))
		time.Sleep(14 * time.Second)
		assert.Equal(t, 14, nudges(globex), "globex's stream every second from its reload on")
		assert.Zero(t, nudges(acme), "acme's cadence is not globex's")
		time.Sleep(time.Second)
		assert.Equal(t, 1, nudges(acme), "acme's keepalive lands where it was due, a minute in")
		assert.Equal(t, 1, nudges(globex))

		// 1:02 — acme's own interval goes to five seconds.
		time.Sleep(2 * time.Second)
		reload("acme", keepalive(5, 1))
		assert.Same(t, acmeWheel, k.For("acme"), "reshaped in place")
		assert.Equal(t, 1, acmeWheel.Len(), "its stream carried over")
		time.Sleep(4 * time.Second)
		assert.Zero(t, nudges(acme), "up to one new period before its next keepalive")
		time.Sleep(6 * time.Second)
		assert.Equal(t, 2, nudges(acme), "then every five seconds")
		assert.Equal(t, 12, nudges(globex), "globex's cadence is not acme's either")
		assert.Same(t, globexWheel, k.For("globex"))
	})
}

// A flat directory's one tenant is kept alive as it always was: nudged at the
// directory's interval, its wheel reshaped in place by a reload that changes
// the pair, and left as it is by a reload the directory rejects.
func TestKeepalives_FlatDirectory(t *testing.T) {
	t.Parallel()
	dir := writeSettings(t, keepalive(30, 3))
	synctest.Test(t, func(t *testing.T) {
		tenants, k := hookedKeepalives(t, dir)
		only := stream.NewSubscriber(nil, nil)
		wheel := k.For(tenant.Default)
		wheel.Add(only)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go k.run(ctx)

		time.Sleep(29 * time.Second)
		assert.Zero(t, nudges(only))
		time.Sleep(time.Second)
		assert.Equal(t, 1, nudges(only), "every 30 seconds")

		rewriteSettings(t, dir, keepalive(10, 2))
		_, adopted := tenants.Reload("test")
		require.True(t, adopted)
		assert.Same(t, wheel, k.For(tenant.Default), "reshaped in place")
		time.Sleep(20 * time.Second)
		assert.Equal(t, 2, nudges(only), "every 10 from the reload on")

		rewriteSettings(t, dir, invalidQuery)
		_, adopted = tenants.Reload("test")
		require.False(t, adopted)
		time.Sleep(20 * time.Second)
		assert.Equal(t, 2, nudges(only), "a rejected reload keeps the previous settings, and the cadence")
		assert.Same(t, wheel, k.For(tenant.Default))
	})
}

// The wheels follow the tenants being served: a tenant a reload removes or
// rejects has its wheel stopped by the time the reload returns, and starts
// over on another when it is served again; the component's stop leaves no
// wheel turning, and none starts after it.
func TestKeepalives_FollowTheTenantsServed(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": keepalive(5, 1), "globex": keepalive(5, 1)})
	synctest.Test(t, func(t *testing.T) {
		tenants, k := hookedKeepalives(t, root)
		stopped := func(tw *tenantWheel) bool {
			select {
			case <-tw.done:
				return true
			default:
				return false
			}
		}
		for id, tw := range *k.cur.Load() {
			assert.Nil(t, tw.done, "tenant %s: no wheel turns before Run", id)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ran := make(chan struct{})
		go func() {
			defer close(ran)
			k.run(ctx)
		}()
		synctest.Wait()
		loops := *k.cur.Load()
		acme, globex := stream.NewSubscriber(nil, nil), stream.NewSubscriber(nil, nil)
		acmeWheel := k.For("acme")
		acmeWheel.Add(acme)
		k.For("globex").Add(globex)
		assert.Nil(t, k.For("initech"), "a tenant the directory does not hold has no wheel")

		require.NoError(t, os.RemoveAll(filepath.Join(root, "globex")))
		tenants.Reload("test")
		assert.Nil(t, k.For("globex"), "a removed tenant has no wheel")
		assert.True(t, stopped(loops["globex"]), "and no loop turning one")
		rewriteSettings(t, filepath.Join(root, "acme"), invalidQuery)
		tenants.Reload("test")
		assert.Nil(t, k.For("acme"), "nor has a rejected one")
		assert.True(t, stopped(loops["acme"]))
		time.Sleep(time.Minute)
		assert.Zero(t, nudges(acme)+nudges(globex), "nothing nudges the streams the hub is ending")

		rewriteSettings(t, filepath.Join(root, "acme"), keepalive(5, 1))
		tenants.Reload("test")
		again := k.For("acme")
		require.NotNil(t, again, "served again")
		assert.NotSame(t, acmeWheel, again, "on a wheel of its own")
		back := stream.NewSubscriber(nil, nil)
		again.Add(back)
		time.Sleep(5 * time.Second)
		assert.Equal(t, 1, nudges(back), "turning since the reload that adopted it")

		loops = *k.cur.Load()
		cancel()
		<-ran
		assert.True(t, stopped(loops["acme"]), "run returns with no wheel turning")
		require.NoError(t, os.Rename(writeSettings(t, keepalive(5, 1)), filepath.Join(root, "globex")))
		tenants.Reload("test")
		late := (*k.cur.Load())["globex"]
		require.NotNil(t, late)
		assert.Nil(t, late.done, "and a tenant adopted after the stop waits on one that never does")
	})
}

// A stream admitted the moment a reload adopts its tenant asks for the wheel
// before the keepalive hook has run: the hooks wired ahead of it run first,
// and some of them wait on a queue or a cache. It is handed a wheel all the
// same, the one the hook then keeps.
func TestKeepalives_LookupAheadOfTheReloadHook(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": keepalive(30, 3)})
	tenants, findings := settings.Open(root)
	require.NotNil(t, tenants, "findings: %v", findings)
	// No hook: every lookup below is one that lands ahead of it.
	k := newKeepalives(tenants, (*settings.Store).Keepalive)
	k.reconcile()

	require.NoError(t, os.Rename(writeSettings(t, keepalive(10, 2)), filepath.Join(root, "globex")))
	_, adopted := tenants.Reload("test")
	require.True(t, adopted)
	wheel := k.For("globex")
	require.NotNil(t, wheel, "a served tenant always has a wheel")
	k.reconcile()
	assert.Same(t, wheel, k.For("globex"))
}

// quickKeepalives has a's wheels read each tenant's keepalive_interval in
// hundredths of a second, so a test over real connections sees several
// periods of the smallest interval a settings directory can spell (1) within
// tens of milliseconds.
func quickKeepalives(a *App) {
	a.keepalives.shape = func(s *settings.Store) (time.Duration, int) {
		period, buckets := s.Keepalive()
		return period / 100, buckets
	}
	a.keepalives.reconcile()
}

// streamWatch reads an open stream in the background, counting the keepalive
// comments that arrive; ended receives how the stream ended, nil for the
// clean end of the response.
type streamWatch struct {
	keepalives atomic.Int64
	ended      chan error
}

func watchStream(stream io.Reader) *streamWatch {
	w := &streamWatch{ended: make(chan error, 1)}
	go func() {
		lines := bufio.NewReader(stream)
		for {
			line, err := lines.ReadString('\n')
			if line == ":\n" {
				w.keepalives.Add(1)
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				w.ended <- err
				return
			}
		}
	}()
	return w
}

// keptAlive fails unless three more keepalives arrive on the stream.
func (w *streamWatch) keptAlive(t *testing.T, msg string) {
	t.Helper()
	from := w.keepalives.Load()
	require.Eventually(t, func() bool { return w.keepalives.Load() >= from+3 }, 5*time.Second, time.Millisecond, msg)
}

// turningWheel is tenant id's wheel and its loop, once Run has started it.
func turningWheel(t *testing.T, a *App, id tenant.ID) *tenantWheel {
	t.Helper()
	var tw *tenantWheel
	require.Eventually(t, func() bool {
		tw = (*a.keepalives.cur.Load())[id]
		return tw != nil && tw.done != nil
	}, 5*time.Second, time.Millisecond, "tenant %s has no wheel turning", id)
	return tw
}

// The same through the real wiring, over open GET /v1/stream connections
// (#597): each tenant's stream is kept alive by its own tenant's wheel, a
// reload of one tenant's interval is felt by that tenant's open stream and
// no other's, and a tenant no longer served leaves no wheel turning. The
// intervals are real time here, so the assertions are one-sided, the exact
// cadences being the tests' above: keepalives keep arriving, within a
// generous bound, on a stream whose tenant asks for a short interval, and
// none ever arrives on one whose tenant asks for a day, which only another
// tenant's cadence could send.
func TestRun_KeepsEachTenantsStreamsAliveAtItsOwnInterval(t *testing.T) {
	t.Parallel()
	const day = 24 * 60 * 60
	root := writeNestedSettings(t, map[string]map[string]any{"acme": keepalive(2, 1), "globex": keepalive(day, 1)})
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	a := newApp(t, testConfig(t, root), Options{Listener: ln})
	quickKeepalives(a)
	baseURL, stop := runApp(t, a, ln)
	// open returns tenant id's stream once it is on its tenant's wheel.
	open := func(id tenant.ID) *streamWatch {
		t.Helper()
		w := watchStream(openStream(t, baseURL, id.String()))
		require.Eventually(t, func() bool { return a.keepalives.For(id).Len() == 1 }, 5*time.Second, time.Millisecond)
		return w
	}
	reload := func(id tenant.ID, patch map[string]any) {
		t.Helper()
		rewriteSettings(t, filepath.Join(root, id.String()), patch)
		_, adopted, known := a.tenants.ReloadTenant(id, "test")
		require.True(t, known)
		require.True(t, adopted)
	}
	acme, globex := open("acme"), open("globex")
	globexWheel := a.keepalives.For("globex")

	acme.keptAlive(t, "acme's stream is nudged at acme's interval")
	assert.Zero(t, globex.keepalives.Load(), "and globex's is not")

	reload("acme", keepalive(1, 1))
	acme.keptAlive(t, "acme's stream is still nudged after acme's own reload")
	assert.Zero(t, globex.keepalives.Load(), "a reload shortening acme's interval leaves globex's cadence alone")
	assert.Same(t, globexWheel, a.keepalives.For("globex"))

	reload("globex", keepalive(1, 3))
	globex.keptAlive(t, "globex's own reload reshapes its wheel under its open stream")
	assert.Same(t, globexWheel, a.keepalives.For("globex"), "in place")

	acmeLoop := turningWheel(t, a, "acme")
	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	assert.Nil(t, a.keepalives.For("acme"), "a removed tenant has no wheel")
	select {
	case <-acmeLoop.done:
	case <-time.After(5 * time.Second):
		t.Fatal("the removed tenant's wheel is still turning")
	}
	select {
	case err := <-acme.ended:
		assert.NoError(t, err, "its stream is ended cleanly")
	case <-time.After(5 * time.Second):
		t.Fatal("the removed tenant's stream is still open")
	}
	globex.keptAlive(t, "globex's wheel turns on")

	globexLoop := turningWheel(t, a, "globex")
	require.NoError(t, stop())
	select {
	case <-globexLoop.done:
	default:
		t.Fatal("Run returned with a wheel still turning")
	}
}

func gapWindow(minutes int) map[string]any {
	return map[string]any{"stream": map[string]any{"keepalive_interval": 30, "keepalive_buckets": 3, "gap_window_minutes": minutes, "subscriber_queue": 64}}
}

// The embedded queue keeps a written row for replay for its tenant's own
// stream.gap_window_minutes, handed over at boot and again after every
// reload: a tenant whose window is 0 keeps none, until a reload gives it one.
func TestReload_EmbeddedQueueFollowsEachTenantsGapWindow(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": gapWindow(15), "globex": gapWindow(0)})
	a := newApp(t, testConfig(t, root), Options{})

	// The test is the ingest worker: New wires one and Run would start it.
	cons, err := a.mq.CreateConsumer(t.Context(), mq.ConsumerConfig{Durable: ingest.BufferConsumerName, MaxAckPending: 10})
	require.NoError(t, err)
	written := make(chan error, 8)
	stop, _, err := cons.Consume(func(msg *mq.Message) {
		err := a.mq.Record(msg.Ctx, []*mq.Message{msg})
		if err == nil {
			err = msg.DoubleAck(msg.Ctx)
		}
		written <- err
	}, 4)
	require.NoError(t, err)
	t.Cleanup(stop)
	// replayable writes one row of id's and returns what a replay then sends.
	replayable := func(id tenant.ID, row string) []string {
		t.Helper()
		topic := mq.Topic{Tenant: id, Table: "t"}
		require.NoError(t, a.mq.Publish(t.Context(), topic, []byte(row)))
		select {
		case err := <-written:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s was not written", row)
		}
		got := []string{}
		require.NoError(t, a.mq.ReplaySince(t.Context(), topic, time.Time{}, func(data []byte) bool {
			got = append(got, string(data))
			return true
		}))
		return got
	}

	assert.Equal(t, []string{"a1"}, replayable("acme", "a1"), "kept for acme's window")
	assert.Empty(t, replayable("globex", "g1"), "globex keeps no history")

	rewriteSettings(t, filepath.Join(root, "globex"), gapWindow(30))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, []string{"g2"}, replayable("globex", "g2"), "the reload gave globex a window")
	assert.Equal(t, []string{"a1", "a2"}, replayable("acme", "a2"), "and moved nothing of acme's")
}

// A finding about a nested directory itself — a loose file beside the tenant
// folders — refuses boot, like an invalid flat directory.
func TestNew_NestedLooseFileRefusesBoot(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil})
	require.NoError(t, os.WriteFile(filepath.Join(root, "notes.txt"), []byte("scratch"), 0o600))
	a, err := newForTest(t.Context(), t, Options{Config: testConfig(t, root)})
	require.Error(t, err)
	assert.Nil(t, a)
	assert.Contains(t, err.Error(), "settings directory")
}

func TestNew_RefusesInvalidSettingsDirectory(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t, t.TempDir()) // empty: every required file is missing
	a, err := newForTest(t.Context(), t, Options{Config: cfg})
	require.Error(t, err)
	assert.Nil(t, a)
	assert.Contains(t, err.Error(), "settings directory")
}

// jwksServer serves one Ed25519 verification key under kid and returns the
// signer that pairs with it — one tenant's identity provider — and a count
// of the fetches it answered.
func jwksServer(t *testing.T, kid string) (*httptest.Server, ed25519.PrivateKey, *atomic.Int32) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	body, err := json.Marshal(map[string]any{"keys": []map[string]any{{
		"kty": "OKP", "crv": "Ed25519", "alg": "EdDSA", "use": "sig", "kid": kid,
		"x": base64.RawURLEncoding.EncodeToString(pub),
	}}})
	require.NoError(t, err)
	var fetches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv, priv, &fetches
}

// signRole issues a token for role, signed by priv under kid.
func signRole(t *testing.T, priv ed25519.PrivateKey, kid, role string) string {
	t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodEdDSA, jwt.MapClaims{"role": role, "exp": jwt.NewNumericDate(time.Now().Add(time.Hour))})
	tok.Header["kid"] = kid
	signed, err := tok.SignedString(priv)
	require.NoError(t, err)
	return signed
}

// authPatch is a config.json patch pointing the tenant's verifier at jwksURL.
func authPatch(jwksURL string) map[string]any {
	return map[string]any{"auth": map[string]any{"jwks_url": jwksURL, "jwt_secret": testJWTSecret, "audience": "", "issuer": "", "role_claim": "role"}}
}

// analystPipe gives the settings directory at dir one pipe, `p`, that the
// analyst role may run: the one tenant route whose answer tells a token that
// verified (the query runs, and fails against the closed ClickHouse) from
// one that did not (401, the fail-loud denial) without a ClickHouse.
func analystPipe(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, model.FileRoles), []byte(`{"roles": ["analyst"]}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, model.FilePipes), []byte(`{"pipes": [{"name": "p", "sql": "SELECT 1", "allowed_roles": ["analyst"]}]}`), 0o600))
}

// A boot that fails after stores are open releases them, so the same data_dir
// boots again: here the MQ refuses its directory (a regular file in its
// place) once the dedupe store is already open, and a second New on the same
// data_dir must find the Pebble lock released.
func TestNew_LateBootFailureReleasesEverything(t *testing.T) {
	t.Parallel()
	dir := writeSettings(t, map[string]any{"dedupe": map[string]any{
		"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{},
	}})
	cfg := testConfig(t, dir)
	natsDir := filepath.Join(cfg.DataDir, "nats")
	require.NoError(t, os.WriteFile(natsDir, []byte("not a directory"), 0o600))
	a, err := newForTest(t.Context(), t, Options{Config: cfg})
	require.Error(t, err)
	assert.Nil(t, a)
	assert.Contains(t, err.Error(), "mq open")

	require.NoError(t, os.Remove(natsDir))
	a, err = newForTest(t.Context(), t, Options{Config: cfg})
	require.NoError(t, err, "the stores opened before the failure were released")
	assert.True(t, a.dedup.For(tenant.Default).Open())
	assert.NoError(t, a.Close(context.Background()))
}

// An unreachable JWKS endpoint no longer refuses boot: the tenant's verifier
// is in place, fail-closed, so a token of the wrong family is refused (401)
// and one that could not be checked is turned away to retry (503) rather
// than evaluated under the default_role, and the process serves everything
// else.
func TestNew_UnreachableJWKSBootsFailClosed(t *testing.T) {
	t.Parallel()
	dir := writeSettings(t, authPatch("http://"+closedAddr(t)+"/jwks.json"))
	analystPipe(t, dir)
	started := time.Now()
	a := newApp(t, testConfig(t, dir), Options{})
	assert.Less(t, time.Since(started), 5*time.Second, "boot must not wait on the endpoint")

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/pipes/p", nil)
	// Signed with an HMAC secret: the HMAC family, which a JWKS tenant never
	// accepts, fetched or not.
	req.Header.Set("Authorization", "Bearer "+testutil.MakeJWT(t, map[string]any{"role": "analyst"}))
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code, "body: %s", rec.Body.String())
	assert.Contains(t, rec.Body.String(), "invalid token")

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/pipes/p", nil)
	req.Header.Set("Authorization", "Bearer "+signRole(t, priv, "k1", "analyst"))
	rec = httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "30", rec.Header().Get("Retry-After"))
}

// Each tenant verifies tokens with its own folder's auth block, through the
// real wiring: a token acme's identity provider issued runs acme's pipe and
// is refused under globex's header, and pointing acme's folder at another
// provider and reloading it swaps acme's verifier alone.
func TestNew_VerifierPerTenant(t *testing.T) {
	t.Parallel()
	acme, acmeKey, _ := jwksServer(t, "acme-1")
	globex, globexKey, globexFetches := jwksServer(t, "globex-1")
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":   authPatch(acme.URL),
		"globex": authPatch(globex.URL),
	})
	analystPipe(t, filepath.Join(root, "acme"))
	analystPipe(t, filepath.Join(root, "globex"))
	cfg := testConfig(t, root)
	cfg.Auth.OperatorKey = "unit-test-operator-key"
	a := newApp(t, cfg, Options{})

	serve := func(id, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/pipes/p", nil)
		req.Header.Set(tenant.Header, id)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return rec
	}
	// verified reports whether the token passed the pipe's role gate: the
	// query then runs and fails against the closed ClickHouse with a
	// ClickHouse error code — a 503 too, so the body, not the status, tells
	// it from the 503 of a verifier still fetching or the 401 of a refusal.
	verified := func(id, token string) bool {
		return strings.Contains(serve(id, token).Body.String(), `"code":"clickhouse.`)
	}
	eventuallyVerified := func(id, token string) {
		t.Helper()
		require.Eventually(t, func() bool { return verified(id, token) }, 5*time.Second, 10*time.Millisecond,
			"%s's token never verified under %s: the key set is fetched off the boot path", id, id)
	}
	acmeToken := signRole(t, acmeKey, "acme-1", "analyst")
	globexToken := signRole(t, globexKey, "globex-1", "analyst")
	eventuallyVerified("acme", acmeToken)
	eventuallyVerified("globex", globexToken)
	assert.False(t, verified("globex", acmeToken), "acme's token is refused under globex's header")
	assert.False(t, verified("acme", globexToken))
	assert.False(t, verified("acme", testutil.MakeJWT(t, map[string]any{"role": "analyst"})), "an HMAC token never verifies under a JWKS tenant")

	// acme moves to globex's provider; globex's folder is untouched.
	rewriteSettings(t, filepath.Join(root, "acme"), authPatch(globex.URL))
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ops/settings/reload?tenant=acme", nil)
	req.Header.Set("X-Operator-Key", cfg.Auth.OperatorKey)
	a.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	eventuallyVerified("acme", globexToken)
	assert.False(t, verified("acme", acmeToken), "the swap is unconditional: acme's old provider is gone")
	assert.True(t, verified("globex", globexToken))
	assert.False(t, verified("globex", acmeToken))

	// A reload that rejects globex's folder drops its verifier with it — the
	// hooks run on a reload that adopts nothing — and the fixed folder gets
	// a fresh one, fetched again.
	rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ops/settings/reload?tenant=globex", nil)
	req.Header.Set("X-Operator-Key", cfg.Auth.OperatorKey)
	a.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code, "body: %s", rec.Body.String())
	rejected := serve("globex", globexToken)
	assert.Equal(t, http.StatusServiceUnavailable, rejected.Code)
	assert.Contains(t, rejected.Body.String(), "tenant settings are invalid", "a rejected tenant is not served")
	before := globexFetches.Load()
	rewriteSettings(t, filepath.Join(root, "globex"), authPatch(globex.URL))
	rec = httptest.NewRecorder()
	req = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ops/settings/reload?tenant=globex", nil)
	req.Header.Set("X-Operator-Key", cfg.Auth.OperatorKey)
	a.Handler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	eventuallyVerified("globex", globexToken)
	assert.Greater(t, globexFetches.Load(), before, "the fixed folder got a fresh verifier, fetched again")
}

func TestNew_PrometheusInlineMountsOnRouter(t *testing.T) {
	guardGlobals(t)
	cfg := testConfig(t, writeSettings(t, nil))
	cfg.Prometheus = config.Prometheus{Enabled: true, Path: "/metrics"}
	a := newApp(t, cfg, Options{})

	rec := get(t, a.Handler(), "/metrics")
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Contains(t, rec.Body.String(), "wavehouse_", "the private registry serves the process's own instruments")
}

// runApp starts Run on a harness listener and returns the base URL plus a
// stop that cancels Run and reports how it returned.
func runApp(t *testing.T, a *App, ln net.Listener) (baseURL string, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	stop = func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("Run did not return after cancel")
		}
	}
	return "http://" + ln.Addr().String(), stop
}

func httpGet(t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func TestRun_ServesUntilCancelled(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := testConfig(t, writeSettings(t, nil))
	a := newApp(t, cfg, Options{Listener: ln})

	baseURL, stop := runApp(t, a, ln)
	status, body := httpGet(t, baseURL+"/livez")
	assert.Equal(t, http.StatusServiceUnavailable, status)
	assert.Contains(t, body, "schema discovery")

	assert.NoError(t, stop(), "a cancelled Run is a clean stop")

	// Between Run returning and Close, SIGHUP must still be captured: its
	// default disposition is terminate, so if the registration had been
	// released at the start of the stop this signal would kill the test
	// binary. Sent to the process itself; the sighup loop has already
	// returned, so the signal is simply discarded.
	require.NoError(t, syscall.Kill(syscall.Getpid(), syscall.SIGHUP))
	time.Sleep(50 * time.Millisecond)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/livez", nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	assert.Error(t, err, "the listener is closed after Run returns")
}

func TestRun_PrometheusSidecar(t *testing.T) {
	guardGlobals(t)
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := testConfig(t, writeSettings(t, nil))
	cfg.Prometheus = config.Prometheus{Enabled: true, Path: "/metrics", Port: closedPort(t)}
	a := newApp(t, cfg, Options{Listener: ln})

	baseURL, stop := runApp(t, a, ln)
	rec := get(t, a.Handler(), "/metrics")
	assert.Equal(t, http.StatusNotFound, rec.Code, "dedicated port: nothing mounted on the API router")

	sidecar := fmt.Sprintf("http://127.0.0.1:%d/metrics", cfg.Prometheus.Port)
	var status int
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, sidecar, nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		status = resp.StatusCode
		return true
	}, 5*time.Second, 20*time.Millisecond, "sidecar never came up")
	assert.Equal(t, http.StatusOK, status)

	status, _ = httpGet(t, baseURL+"/version")
	assert.Equal(t, http.StatusOK, status)
	assert.NoError(t, stop())
}

func TestRun_ListenFailureStopsEverything(t *testing.T) {
	t.Parallel()
	// Hold the wildcard address the server binds (":port"), not loopback: a
	// process already on the port holds the same address, and macOS allows a
	// wildcard bind while only 127.0.0.1:port is held (Linux refuses both),
	// which turned this test into a hang there.
	var lc net.ListenConfig
	taken, err := lc.Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	defer func() { _ = taken.Close() }()
	cfg := testConfig(t, writeSettings(t, nil))
	cfg.Server.Port = taken.Addr().(*net.TCPAddr).Port
	a := newApp(t, cfg, Options{})

	// Bounded so a bind that unexpectedly succeeds fails the assertion below
	// (a cancelled Run returns nil) instead of blocking until the package
	// timeout kills the binary with no output.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = a.Run(ctx)
	require.Error(t, err, "boot must fail immediately when the port is taken")
	assert.True(t, strings.HasPrefix(err.Error(), "http server: "), "the failing component names itself: %v", err)
	// Eventually: AfterFunc runs stopCancel on its own goroutine, which Run
	// does not join, so the cancel may land a beat after Run returns.
	assert.Eventually(t, func() bool { return a.stopCtx.Err() != nil }, time.Second, time.Millisecond,
		"a component failure begins the stop, so a reload mid-hook gives up too")
}

// dyingConsumerBroker is the real broker, except that the ingest worker's
// consumer reports that delivery ended shortly after it starts — what a
// deleted durable or a closed MQ connection looks like from the worker.
type dyingConsumerBroker struct {
	mq.Broker
	reason error
}

func (b dyingConsumerBroker) CreateConsumer(context.Context, mq.ConsumerConfig) (mq.Consumer, error) {
	return dyingConsumer{reason: b.reason}, nil
}

type dyingConsumer struct{ reason error }

func (c dyingConsumer) Consume(func(*mq.Message), int) (func(), <-chan error, error) {
	failed := make(chan error, 1)
	failed <- c.reason
	return func() {}, failed, nil
}

func TestRun_DeadIngestWorkerStopsEverything(t *testing.T) {
	t.Parallel()
	a := newApp(t, testConfig(t, writeSettings(t, nil)), Options{})
	// The worker takes its consumer from a.mq when Run starts it.
	a.mq = dyingConsumerBroker{Broker: a.mq, reason: fmt.Errorf("%w: consumer deleted", mq.ErrDeliveryEnded)}

	// Bounded so a worker failure that goes unnoticed fails the assertion
	// below (a cancelled Run returns nil) instead of serving forever — which
	// is exactly the silent stall this guards against.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err := a.Run(ctx)
	require.ErrorIs(t, err, mq.ErrDeliveryEnded, "an API that accepts events nothing writes must not keep running")
	assert.True(t, strings.HasPrefix(err.Error(), "ingest worker: "), "the failing component names itself: %v", err)
}

func TestClose_AbandonsAStuckCloseAtTheDeadline(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	a := &App{}
	a.stopCtx, a.stopCancel = context.WithCancel(context.Background())
	// Wired first, so it is released last — after the stuck one.
	earlierReleased := false
	a.add(component{name: "earlier", close: func(context.Context) error {
		earlierReleased = true
		return nil
	}})
	a.add(component{name: "stuck", close: func(context.Context) error {
		<-release // ignores its context, like a local store's Close
		return nil
	}})
	a.add(component{name: "fine", close: func(context.Context) error { return nil }})

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	err := a.Close(ctx)
	assert.Less(t, time.Since(started), time.Second, "the release budget bounds a close that ignores it")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "stuck: abandoned at the release deadline")
	assert.Contains(t, err.Error(), "earlier: not released, budget spent")
	assert.False(t, earlierReleased, "a close after the abandoned one would overlap it and break the reverse order")
	assert.NotContains(t, err.Error(), "fine")
}

// openStream opens GET /v1/stream?table=events for tenant id ("" sends no
// header) and returns its body once the ": connected" preamble arrives.
func openStream(t *testing.T, baseURL, id string) io.Reader {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/stream?table=events", nil)
	require.NoError(t, err)
	if id != "" {
		req.Header.Set(tenant.Header, id)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	buf := make([]byte, 64)
	n, err := resp.Body.Read(buf)
	require.NoError(t, err)
	require.Contains(t, string(buf[:n]), ": connected", "the stream is open")
	return resp.Body
}

// endsCleanly fails unless the server ends the stream within a second, and
// with the clean end of the response rather than a broken connection.
func endsCleanly(t *testing.T, stream io.Reader) {
	t.Helper()
	read := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(stream)
		read <- err
	}()
	select {
	case err := <-read:
		assert.NoError(t, err, "the server ended the stream cleanly")
	case <-time.After(time.Second):
		t.Fatal("the stream is still open")
	}
}

// A stream is a connection to close, not work to drain: the stop ends every
// open one at once rather than waiting out server.shutdown_timeout. A reload
// that stops serving a tenant — its folder rejected or removed — ends that
// tenant's streams the same way, and no other tenant's; the client's
// reconnect then meets the tenant's 503 or 404. A flat directory never stops
// serving tenant 0, so a reload it rejects leaves the stream open.
func TestRun_StopEndsOpenStreams(t *testing.T) {
	t.Parallel()
	start := func(t *testing.T, settingsDir string) (a *App, baseURL string, stop func() error) {
		t.Helper()
		var lc net.ListenConfig
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		a = newApp(t, testConfig(t, settingsDir), Options{Listener: ln})
		baseURL, stop = runApp(t, a, ln)
		return a, baseURL, stop
	}
	// registered waits for tenant id's stream to join the hub: openStream
	// returns at the ": connected" preamble, which the handler writes first.
	registered := func(t *testing.T, a *App, id tenant.ID) {
		t.Helper()
		topic := mq.Topic{Tenant: id, Table: "events"}
		require.Eventually(t, func() bool { return a.hub.Len(topic) == 1 }, 5*time.Second, 5*time.Millisecond)
	}

	t.Run("the stop", func(t *testing.T) {
		t.Parallel()
		_, baseURL, stop := start(t, writeSettings(t, nil))
		resp := openStream(t, baseURL, "")
		started := time.Now()
		assert.NoError(t, stop())
		assert.Less(t, time.Since(started), time.Second, "the open stream held the stop for the drain budget")
		endsCleanly(t, resp)
	})

	t.Run("a reload that stops serving the tenant", func(t *testing.T) {
		t.Parallel()
		root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})
		a, baseURL, stop := start(t, root)
		defer func() { assert.NoError(t, stop()) }()
		reconnect := func(id string) int {
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/v1/stream?table=events", nil)
			require.NoError(t, err)
			req.Header.Set(tenant.Header, id)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			_ = resp.Body.Close()
			return resp.StatusCode
		}
		acme, globex := openStream(t, baseURL, "acme"), openStream(t, baseURL, "globex")
		registered(t, a, "acme")
		registered(t, a, "globex")

		rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
		_, adopted, known := a.tenants.ReloadTenant("globex", "test")
		require.True(t, known)
		require.False(t, adopted)
		endsCleanly(t, globex)
		assert.Equal(t, 1, a.hub.Len(mq.Topic{Tenant: "acme", Table: "events"}), "acme's stream stays open")
		assert.Equal(t, http.StatusServiceUnavailable, reconnect("globex"), "rejected: retried until its folder is fixed")

		require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
		a.tenants.Reload("test")
		endsCleanly(t, acme)
		assert.Equal(t, http.StatusNotFound, reconnect("acme"), "removed: the client stops")
	})

	t.Run("a reload the flat directory rejects", func(t *testing.T) {
		t.Parallel()
		dir := writeSettings(t, nil)
		a, baseURL, stop := start(t, dir)
		resp := openStream(t, baseURL, "")
		registered(t, a, tenant.Default)
		rewriteSettings(t, dir, invalidQuery)
		_, adopted := a.tenants.Reload("test")
		require.False(t, adopted)
		// An evicted stream leaves the hub only once its handler returns.
		assert.Never(t, func() bool { return a.hub.Len(mq.Topic{Tenant: tenant.Default, Table: "events"}) == 0 },
			200*time.Millisecond, 10*time.Millisecond, "tenant 0 keeps its previous settings, and its stream")
		assert.NoError(t, stop())
		endsCleanly(t, resp)
	})
}

// poolSettings is a config.json patch: the seed's clickhouse block pointed
// at addr with the native pool sized to open.
func poolSettings(addr string, open int) map[string]any {
	return map[string]any{"clickhouse": map[string]any{
		"addr": addr, "http_port": 8123, "http_scheme": "http", "database": "default", "username": "default", "password": "", "query_timeout": 30, "insert_timeout": 30,
		"tls":     map[string]any{"enabled": false, "ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": false, "server_name": ""},
		"headers": map[string]any{}, "max_open_conns": open, "max_idle_conns": 5,
	}}
}

// TestNew_RefusesAPoolAboveTheCeiling: clickhouse.max_total_conns is boot
// config and the settings pool must fit under it, so an impossible pair
// refuses to boot naming both numbers (#530).
func TestNew_RefusesAPoolAboveTheCeiling(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t, writeSettings(t, poolSettings(refusedAddr(t), 10)))
	cfg.ClickHouse.MaxTotalConns = 4
	_, err := newForTest(t.Context(), t, Options{Config: cfg})
	require.ErrorContains(t, err, "clickhouse.max_open_conns 10")
	require.ErrorContains(t, err, "clickhouse.max_total_conns 4")
}

// TestReload_PoolAboveTheCeilingKeepsTheConnection: a reload that raises the
// pool above the ceiling is refused whole — the connection keeps its wiring,
// not just its size — and the next reload that fits applies.
func TestReload_PoolAboveTheCeilingKeepsTheConnection(t *testing.T) {
	boot, moved := refusedAddr(t), "127.0.0.1:9"
	dir := writeSettings(t, poolSettings(boot, 10))
	cfg := testConfig(t, dir)
	cfg.ClickHouse.MaxTotalConns = 10
	a := newApp(t, cfg, Options{})
	require.Equal(t, boot, a.pools.For(tenant.Default).Identity().Addr)

	logs := logtest.Capture(t, slog.LevelError)
	refused := poolSettings(moved, 20)
	refused["clickhouse"].(map[string]any)["database"] = "moved_db"
	rewriteSettings(t, dir, refused)
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, boot, a.pools.For(tenant.Default).Identity().Addr, "the refused reload leaves the connection as it was")
	_, database := a.discoverySource(tenant.Default)()
	assert.Equal(t, a.pools.For(tenant.Default).Identity().Database, database, "discovery reads the kept pool's database")
	assert.NotEqual(t, "moved_db", database, "not the adopted document's")
	assert.Contains(t, logs.String(), "clickhouse pools reconciled in part")
	assert.Contains(t, logs.String(), "clickhouse.max_open_conns 20")
	assert.Contains(t, logs.String(), "tenant 0 keeps its previous pool")

	rewriteSettings(t, dir, poolSettings(moved, 10))
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Equal(t, moved, a.pools.For(tenant.Default).Identity().Addr, "the next reload that fits applies")
}

// chSettings is a config.json patch: the seed's clickhouse block pointed at
// addr as user, with the native pool sized to open.
func chSettings(addr, user string, open int) map[string]any {
	p := poolSettings(addr, open)
	p["clickhouse"].(map[string]any)["username"] = user
	return p
}

// A nested directory gets one pool per tuple among its tenants (#583 story
// 6): tenants naming the same address, database, user and tls share one
// Manager, sized to their largest ask; a tenant naming another gets its own.
// A reload that changes one sharer's username moves that tenant to a pool of
// its own and leaves the other on the very same Manager, resized to its own
// ask — the worked example of the story.
func TestNew_NestedPoolsFollowEachTenantsTuple(t *testing.T) {
	t.Parallel()
	shared, other := refusedAddr(t), refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":    chSettings(shared, "default", 10),
		"globex":  chSettings(shared, "default", 20),
		"initech": chSettings(other, "default", 10),
	})
	a := newApp(t, testConfig(t, root), Options{})

	acme, globex, initech := a.pools.For("acme"), a.pools.For("globex"), a.pools.For("initech")
	require.NotNil(t, acme)
	assert.Same(t, acme, globex, "one tuple, one pool")
	assert.NotSame(t, acme, initech)
	assert.Equal(t, 20, acme.Sizes().MaxOpenConns, "the largest ask among the sharers")
	assert.Equal(t, []tenant.ID{"acme", "globex"}, a.pools.SharingTables("acme"))
	assert.NotNil(t, a.discoveries.For("acme"))
	assert.NotNil(t, a.discoveries.For("initech"))
	assert.NotSame(t, a.discoveries.For("acme"), a.discoveries.For("globex"), "one registry per tenant, shared pool or not")

	rewriteSettings(t, filepath.Join(root, "globex"), chSettings(shared, "reporting", 20))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Same(t, acme, a.pools.For("acme"), "acme keeps its Manager")
	assert.NotSame(t, acme, a.pools.For("globex"), "globex moved to a pool of its own")
	assert.Equal(t, "reporting", a.pools.For("globex").Identity().Username)
	assert.Equal(t, 10, acme.Sizes().MaxOpenConns, "acme's pool shrank to acme's ask")
	assert.Same(t, initech, a.pools.For("initech"))
	assert.Equal(t, []tenant.ID{"acme", "globex"}, a.pools.SharingTables("acme"), "same address and database: still the same tables")
}

// A nested directory's pools must fit the ceiling together, and at boot the
// tenant whose pool would cross it is served on none — the registry's rule
// for the shape, as the ingest limits, the queue budget and the dedupe
// stores follow it (#955) — logged and counted, failing closed on its
// ClickHouse side as after a reload's refusal, while every other tenant
// boots on its pool; the next reload that frees the budget opens it. A flat
// directory's one pool refuses boot (TestNew_RefusesAPoolAboveTheCeiling).
func TestNew_NestedPoolAboveTheCeilingServesTheTenantOnNone(t *testing.T) {
	t.Parallel()
	a1, a2 := refusedAddr(t), refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":   chSettings(a1, "default", 10),
		"globex": chSettings(a2, "default", 10),
	})
	cfg := testConfig(t, root)
	cfg.ClickHouse.MaxTotalConns = 15
	a := newApp(t, cfg, Options{})
	acme := a.pools.For("acme")
	require.NotNil(t, acme, "placed first, in id order, it fits")
	assert.Nil(t, a.pools.For("globex"), "at 20 it would cross the ceiling: on no pool")
	stats := a.tenants.Stats()
	assert.Equal(t, int64(1), stats.ReconcileFailures["clickhouse"])
	assert.False(t, stats.LastSuccessful, "the boot adoption is partial")

	rewriteSettings(t, filepath.Join(root, "acme"), chSettings(a1, "default", 5))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	require.NotNil(t, a.pools.For("globex"), "opened once a sharer made room")
	assert.Same(t, acme, a.pools.For("acme"), "resized, not reopened")
	assert.True(t, a.tenants.Stats().LastSuccessful)
}

// A nested directory none of whose pools fits — the ceiling under every
// tenant's ask — still boots, as it does for the ingest limits and for
// discovery when no tenant is usable: every tenant is on no pool, and the
// next reload retries.
func TestNew_NestedPoolsAllAboveTheCeilingStillBoot(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil}))
	cfg.ClickHouse.MaxTotalConns = 5 // under the seed's max_open_conns 10
	a := newApp(t, cfg, Options{})
	assert.Nil(t, a.pools.For("acme"))
	assert.Nil(t, a.pools.For("globex"))
	assert.Equal(t, int64(1), a.tenants.Stats().ReconcileFailures["clickhouse"])
}

// A reload whose new tenant's pool would put the pools over the ceiling
// leaves that tenant on no pool — it fails closed, its schema never
// discovered — and the open pools untouched; the next reload that frees the
// budget opens it.
func TestReload_CeilingRefusesAThirdTupleThenOpensIt(t *testing.T) {
	a1, a2, a3 := refusedAddr(t), refusedAddr(t), refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":   chSettings(a1, "default", 10),
		"globex": chSettings(a2, "default", 10),
	})
	cfg := testConfig(t, root)
	cfg.ClickHouse.MaxTotalConns = 25
	a := newApp(t, cfg, Options{})
	acme, globex := a.pools.For("acme"), a.pools.For("globex")

	logs := logtest.Capture(t, slog.LevelError)
	require.NoError(t, os.Rename(writeSettings(t, chSettings(a3, "default", 10)), filepath.Join(root, "initech")))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Nil(t, a.pools.For("initech"), "not opened")
	assert.Contains(t, logs.String(), "clickhouse pools reconciled in part")
	assert.Contains(t, logs.String(), "not opened for tenant initech")
	assert.Contains(t, logs.String(), "at 30, above clickhouse.max_total_conns 25")
	assert.Same(t, acme, a.pools.For("acme"))
	assert.Same(t, globex, a.pools.For("globex"))

	// The tenant is served — its settings are fine — but fails closed on
	// its ClickHouse side: no pool, so no discovery, so no table is known.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ingest?table=clicks", strings.NewReader(`{"page": "/"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(tenant.Header, "initech")
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "5", rec.Header().Get("Retry-After"))

	rewriteSettings(t, filepath.Join(root, "acme"), chSettings(a1, "default", 5))
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	require.NotNil(t, a.pools.For("initech"), "opened once a sharer made room")
	assert.Same(t, acme, a.pools.For("acme"))
	assert.Equal(t, 5, acme.Sizes().MaxOpenConns)
}

// A tenant the registry stops serving — its folder rejected, then removed —
// releases what it held: its pool, its schema registry and the loop
// refreshing it, its verifier, and its dedupe store, its seen ids kept. Once
// removed its routes answer 404, the ingest worker is handed no ClickHouse
// and a DLQ switch that reads on for it — its queued rows are parked — and a
// /livez diagnostic naming it goes back to the no-tenant line; the tenant
// beside it keeps its own. Restoring the folder restores the tenant over a
// fresh pool, registry and verifier, and an id it sent before the removal is
// still a duplicate. Its open streams end too: TestRun_StopEndsOpenStreams.
func TestReload_TenantGoneReleasesItsPoolAndRegistry(t *testing.T) {
	t.Parallel()
	jwks, _, fetches := jwksServer(t, "acme-1")
	acmeSettings := authPatch(jwks.URL)
	acmeSettings["dedupe"] = map[string]any{"enabled": true, "id_field": "event_id", "require_id": false, "retention": "0", "tables": map[string]any{}}
	root := writeNestedSettings(t, map[string]map[string]any{"acme": acmeSettings, "globex": nil})
	a := newApp(t, testConfig(t, root), Options{})
	acme, acmeRegistry, acmeDedup := a.pools.For("acme"), a.discoveries.For("acme"), a.dedup.For("acme")
	require.NotNil(t, acme)
	require.NotNil(t, acmeRegistry)
	require.NotNil(t, a.pools.For("globex"))
	loops := *a.discoveries.cur.Load()
	stopped := func(id tenant.ID) bool {
		select {
		case <-loops[id].done:
			return true
		case <-time.After(5 * time.Second):
			return false
		}
	}
	pipe := func(id string) string {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/pipes/nope", nil)
		req.Header.Set(tenant.Header, id)
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return fmt.Sprintf("%d %s", rec.Code, rec.Body.String())
	}
	dup, err := dedupetest.Mark(t.Context(), acmeDedup, eventKey)
	require.NoError(t, err)
	require.False(t, dup)
	require.Eventually(t, func() bool { return fetches.Load() > 0 }, 5*time.Second, 10*time.Millisecond, "acme's key set is fetched off the boot path")

	rewriteSettings(t, filepath.Join(root, "globex"), invalidQuery)
	_, adopted, known := a.tenants.ReloadTenant("globex", "test")
	require.True(t, known)
	require.False(t, adopted)
	assert.Nil(t, a.pools.For("globex"), "a rejected tenant is on no pool")
	assert.Nil(t, a.discoveries.For("globex"), "and has no registry")
	assert.True(t, stopped("globex"), "nor a loop refreshing one")
	assert.Same(t, acme, a.pools.For("acme"))
	assert.Same(t, acmeRegistry, a.discoveries.For("acme"))

	// Adopted in part from here on: globex's folder stays rejected. No
	// tenant has completed a first discovery, and the diagnostic names acme.
	a.discoveries.onAttempt(t.Context(), "acme", errors.New("connection refused"))
	require.Contains(t, get(t, a.Handler(), "/livez").Body.String(), "tenant acme")
	require.NoError(t, os.RemoveAll(filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	assert.Nil(t, a.pools.For("acme"))
	assert.Nil(t, a.discoveries.For("acme"))
	assert.True(t, stopped("acme"))
	// A stopped loop's last attempt can land after the reload: its line must
	// not come back.
	a.discoveries.onAttempt(t.Context(), "acme", errors.New("connection refused"))
	assert.False(t, acmeDedup.Open(), "its dedupe store is closed")
	assert.Contains(t, pipe("acme"), "404 {\"error\":\"unknown tenant: acme\"}")
	assert.Empty(t, a.pools.Target("acme").URL, "the worker has no ClickHouse to insert its queued rows into")
	assert.True(t, dlqFor(a.tenants)("acme", "events"), "and parks them")
	livez := get(t, a.Handler(), "/livez")
	assert.Equal(t, http.StatusServiceUnavailable, livez.Code)
	assert.Contains(t, livez.Body.String(), "no tenant has completed a first discovery yet", "the diagnostic went with its tenant")

	fetched := fetches.Load()
	require.NoError(t, os.Rename(writeSettings(t, acmeSettings), filepath.Join(root, "acme")))
	a.tenants.Reload("test")
	assert.Contains(t, pipe("acme"), "pipe not found", "served again")
	assert.NotNil(t, a.pools.For("acme"))
	assert.NotSame(t, acme, a.pools.For("acme"), "over a fresh pool")
	assert.NotNil(t, a.discoveries.For("acme"))
	assert.NotSame(t, acmeRegistry, a.discoveries.For("acme"), "and a fresh registry")
	assert.Eventually(t, func() bool { return fetches.Load() > fetched }, 5*time.Second, 10*time.Millisecond, "and a fresh verifier, fetching the key set again")
	dup, err = dedupetest.Mark(t.Context(), a.dedup.For("acme"), eventKey)
	require.NoError(t, err)
	assert.True(t, dup, "an id acme sent before the removal is still a duplicate")
}

// Over a nested directory the probes read every tenant together: /livez is
// degraded while no tenant has completed a first discovery, names the tenant
// in its diagnostic, and turns 200 for good at the first success, whatever
// another tenant's discovery does afterwards; /readyz then pings every open
// pool and names each one that does not answer.
func TestNew_NestedProbesFollowTheFirstTenantToLoad(t *testing.T) {
	t.Parallel()
	root := writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})
	a := newApp(t, testConfig(t, root), Options{})

	rec := get(t, a.Handler(), "/livez")
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "schema discovery")
	// The loops' first attempts fail at once against closed ports and
	// name their tenant; boot itself starts with the no-tenant diagnostic.
	assert.Eventually(t, func() bool {
		body := get(t, a.Handler(), "/livez").Body.String()
		return strings.Contains(body, "tenant acme") || strings.Contains(body, "tenant globex")
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, http.StatusServiceUnavailable, get(t, a.Handler(), "/readyz").Code, "not ready while degraded, before any ping")

	// The first success anywhere, as the loops report it.
	a.discoveries.onLoaded("acme")
	assert.Equal(t, http.StatusOK, get(t, a.Handler(), "/livez").Code)
	a.discoveries.onAttempt(t.Context(), "globex", errors.New("connection refused"))
	assert.Equal(t, http.StatusOK, get(t, a.Handler(), "/livez").Code, "sticky: another tenant's outage is not a probe failure")
	online := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/health", nil)
	online.Header.Set(tenant.Header, "globex")
	rec = httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, online)
	assert.Equal(t, http.StatusOK, rec.Code, "the SDK ping mirrors /livez, for the tenant still failing too")

	rec = get(t, a.Handler(), "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	for _, id := range []tenant.ID{"acme", "globex"} {
		assert.Contains(t, rec.Body.String(), a.pools.For(id).Identity().Addr, "every pool that did not answer is named")
	}
}

// Before a tenant's first discovery a table lookup is a 503 with
// Retry-After, not a 404: in a flat directory during the degraded boot, and
// in a nested one per tenant.
func TestNew_SchemaNotLoadedIs503(t *testing.T) {
	t.Parallel()
	ingest := func(t *testing.T, a *App, id string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ingest?table=clicks", strings.NewReader(`{"page": "/"}`))
		req.Header.Set("Content-Type", "application/json")
		if id != "" {
			req.Header.Set(tenant.Header, id)
		}
		rec := httptest.NewRecorder()
		a.Handler().ServeHTTP(rec, req)
		return rec
	}
	t.Run("flat, degraded boot", func(t *testing.T) {
		t.Parallel()
		a := newApp(t, testConfig(t, writeSettings(t, nil)), Options{})
		rec := ingest(t, a, "")
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
		assert.Equal(t, "5", rec.Header().Get("Retry-After"))
		assert.Contains(t, rec.Body.String(), "schema not loaded yet")
	})
	t.Run("nested, per tenant", func(t *testing.T) {
		t.Parallel()
		a := newApp(t, testConfig(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil})), Options{})
		rec := ingest(t, a, "acme")
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
		assert.Equal(t, "5", rec.Header().Get("Retry-After"))
		rec = get(t, a.Handler(), "/v1/ops/schema?tenant=acme")
		assert.Equal(t, http.StatusForbidden, rec.Code, "the ops tree keeps its gate")
	})
}

// fakeClickHouse stands in for the ClickHouse servers: a registry built
// after newFakeClickHouse discovers the tables named for the database its
// tenant's pool was opened for, and from that pool itself — a closed port —
// for a database with none named.
type fakeClickHouse struct {
	mu    sync.Mutex
	conns map[string]driver.Conn
}

// set names the tables of database.
func (f *fakeClickHouse) set(database string, tables ...string) {
	schemas := make([]*discovery.TableSchema, 0, len(tables))
	for _, name := range tables {
		schemas = append(schemas, &discovery.TableSchema{Name: name, Columns: []discovery.Column{{Name: "id", Type: "String"}}})
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conns[database] = testutil.NewSchemaConn(schemas)
}

func (f *fakeClickHouse) conn(database string) driver.Conn {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns[database]
}

// newFakeClickHouse starts every served tenant's discovery over against
// databases (database → its tables) and waits for each to load. The source
// stays the production one, the fake replacing only the connection.
func newFakeClickHouse(t *testing.T, a *App, databases map[string][]string) *fakeClickHouse {
	t.Helper()
	f := &fakeClickHouse{conns: map[string]driver.Conn{}}
	for database, tables := range databases {
		f.set(database, tables...)
	}
	a.discoveries.build = func(id tenant.ID, _ *settings.Store) *discovery.SchemaRegistry {
		source := a.discoverySource(id)
		return discovery.NewSchemaRegistry(func() (driver.Conn, string) {
			conn, database := source()
			if fake := f.conn(database); conn != nil && fake != nil {
				return fake, database
			}
			return conn, database
		}, id, perTenant(a.tenants, (*settings.Store).SchemaRefreshInterval))
	}
	var served []tenant.ID
	for id := range a.tenants.All() {
		served = append(served, id)
	}
	a.discoveries.drop(served)
	a.discoveries.reconcile(a.tenants)
	for _, id := range served {
		require.Eventually(t, a.discoveries.For(id).Loaded, 5*time.Second, 10*time.Millisecond, "tenant %s", id)
	}
	return f
}

// databaseSettings is chSettings with the database named.
func databaseSettings(addr, database string) map[string]any {
	p := chSettings(addr, "default", 10)
	p["clickhouse"].(map[string]any)["database"] = database
	return p
}

// A reload that moves a tenant to another ClickHouse database starts its
// schema discovery over (#638): the schema it held is dropped with the
// reload, so no lookup is answered from the previous database's, and the new
// database's tables are discovered at once rather than at the next
// schema.refresh_interval (60 seconds here). The tenant beside it, and a
// reload that moves nobody, keep the registry and the loop they had.
func TestReload_MovedTenantDiscoversTheNewDatabase(t *testing.T) {
	t.Parallel()
	addr := refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{
		"acme":   databaseSettings(addr, "default"),
		"globex": databaseSettings(addr, "default"),
	})
	a := newApp(t, testConfig(t, root), Options{})
	newFakeClickHouse(t, a, map[string][]string{"default": {"events"}, "moved_db": {"orders"}})
	acme, globex := a.discoveries.For("acme"), a.discoveries.For("globex")
	require.NotNil(t, acme.Get("events"))
	loops := *a.discoveries.cur.Load()

	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	assert.Same(t, acme, a.discoveries.For("acme"), "nobody moved, nobody starts over")
	assert.Same(t, globex, a.discoveries.For("globex"))

	rewriteSettings(t, filepath.Join(root, "acme"), databaseSettings(addr, "moved_db"))
	_, adopted = a.tenants.Reload("test")
	require.True(t, adopted)
	moved := a.discoveries.For("acme")
	require.NotNil(t, moved)
	assert.NotSame(t, acme, moved, "a fresh registry")
	assert.Nil(t, moved.Get("events"), "never the previous database's schema")
	select {
	case <-loops["acme"].done:
	case <-time.After(5 * time.Second):
		t.Fatal("the loop refreshing the previous registry did not stop")
	}
	require.Eventually(t, moved.Loaded, 5*time.Second, 10*time.Millisecond, "discovered without waiting for schema.refresh_interval")
	_, err := moved.Lookup("orders")
	require.NoError(t, err, "the new database's table")
	_, err = moved.Lookup("events")
	require.ErrorIs(t, err, discovery.ErrUnknownTable, "the previous database's table")

	assert.Same(t, globex, a.discoveries.For("globex"), "the tenant that stayed is untouched")
	assert.Same(t, loops["globex"], (*a.discoveries.cur.Load())["globex"], "its loop too")
	assert.NotNil(t, globex.Get("events"))
}

// A flat directory's tenant 0 moves the same way.
func TestReload_MovedTenantDiscoversTheNewDatabase_Flat(t *testing.T) {
	t.Parallel()
	addr := refusedAddr(t)
	dir := writeSettings(t, databaseSettings(addr, "default"))
	a := newApp(t, testConfig(t, dir), Options{})
	newFakeClickHouse(t, a, map[string][]string{"default": {"events"}, "moved_db": {"orders"}})
	before := a.Registry()
	require.NotNil(t, before.Get("events"))

	rewriteSettings(t, dir, databaseSettings(addr, "moved_db"))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	moved := a.Registry()
	require.NotNil(t, moved)
	assert.NotSame(t, before, moved)
	assert.Nil(t, moved.Get("events"), "never the previous database's schema")
	require.Eventually(t, moved.Loaded, 5*time.Second, 10*time.Millisecond)
	assert.NotNil(t, moved.Get("orders"))
}

// A moved tenant whose first discovery of the new database fails answers
// like any tenant before its first discovery — 503 with Retry-After, for a
// table the previous database had too — with the failure logged under its
// tenant, and its loop keeps retrying until the database answers.
func TestReload_MovedTenantFailedDiscoveryIsRetried(t *testing.T) {
	addr := refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{"acme": databaseSettings(addr, "default")})
	a := newApp(t, testConfig(t, root), Options{})
	fake := newFakeClickHouse(t, a, map[string][]string{"default": {"events"}})
	// Retried within milliseconds, not the shipped 2s doubling to 60s with
	// jitter, so the retry that finds the database does not wait on chance.
	a.discoveries.mu.Lock()
	a.discoveries.backoff, a.discoveries.maxBackoff = 10*time.Millisecond, 20*time.Millisecond
	a.discoveries.mu.Unlock()

	logs := logtest.Capture(t, slog.LevelWarn)
	// No fake names moved_db: its discovery dials the refusing port.
	rewriteSettings(t, filepath.Join(root, "acme"), databaseSettings(addr, "moved_db"))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "schema discovery retry failed") }, 5*time.Second, 10*time.Millisecond)
	assert.Contains(t, logs.String(), `"tenant":"acme"`)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/ingest?table=events", strings.NewReader(`{"id": "1"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(tenant.Header, "acme")
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "5", rec.Header().Get("Retry-After"))
	assert.Contains(t, rec.Body.String(), "schema not loaded yet")

	fake.set("moved_db", "orders")
	moved := a.discoveries.For("acme")
	require.Eventually(t, moved.Loaded, 15*time.Second, 10*time.Millisecond, "the loop kept retrying")
	assert.NotNil(t, moved.Get("orders"))
	assert.Nil(t, moved.Get("events"))
}

// registryAtInvalidation is a cache that records, at each InvalidateTenant,
// the tenants that still had a schema registry.
type registryAtInvalidation struct {
	*testutil.MockCache
	registry func(tenant.ID) *discovery.SchemaRegistry

	mu   sync.Mutex
	held []tenant.ID
}

func (c *registryAtInvalidation) InvalidateTenant(ctx context.Context, id tenant.ID) error {
	if c.registry(id) != nil {
		c.mu.Lock()
		c.held = append(c.held, id)
		c.mu.Unlock()
	}
	return c.MockCache.InvalidateTenant(ctx, id)
}

// A moved tenant's registry is gone before its cache is invalidated: the
// invalidation may wait on its backend with the tenant already on its new
// pool, and a request arriving meanwhile must not find the previous
// database's schema.
func TestReload_MovedTenantRegistryIsDroppedBeforeTheCacheInvalidation(t *testing.T) {
	t.Parallel()
	addr := refusedAddr(t)
	root := writeNestedSettings(t, map[string]map[string]any{"acme": databaseSettings(addr, "default")})
	a := newApp(t, testConfig(t, root), Options{})
	newFakeClickHouse(t, a, map[string][]string{"default": {"events"}, "moved_db": {"orders"}})
	recorder := &registryAtInvalidation{MockCache: &testutil.MockCache{}, registry: a.discoveries.For}
	a.cache = recorder

	rewriteSettings(t, filepath.Join(root, "acme"), databaseSettings(addr, "moved_db"))
	_, adopted := a.tenants.Reload("test")
	require.True(t, adopted)
	require.Equal(t, []tenant.ID{"acme"}, recorder.GetTenants())
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	assert.Empty(t, recorder.held, "no registry while the cache is invalidated")
}

// stuckConn is a connection whose first query, once entered, ignores its
// context and answers only when released.
type stuckConn struct {
	driver.Conn
	entered, release chan struct{}
	once             sync.Once
}

func (c *stuckConn) QueryRow(context.Context, string, ...any) driver.Row {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return testutil.UTCRow{}
}

func (c *stuckConn) Query(context.Context, string, ...any) (driver.Rows, error) {
	return nil, errors.New("stuck connection")
}

// A loop a reload stopped in the middle of a refresh is still running when
// the reload returns: Close waits for it with the loops of the served
// tenants, and names its tenant when the release budget ends first.
func TestClose_WaitsForALoopAReloadStopped(t *testing.T) {
	t.Parallel()
	conn := &stuckConn{entered: make(chan struct{}), release: make(chan struct{})}
	// Released on every way out, so a failed assertion leaves no loop stuck.
	release := sync.OnceFunc(func() { close(conn.release) })
	defer release()
	d := newDiscoveries(t.Context(), nil, func(context.Context, tenant.ID, error) {}, func(tenant.ID) {}, nil)
	d.adopt("acme", discovery.NewSchemaRegistry(func() (driver.Conn, string) { return conn, "default" }, "acme",
		func(tenant.ID) time.Duration { return time.Hour }))
	loop := (*d.cur.Load())["acme"]
	<-conn.entered

	d.drop([]tenant.ID{"acme"})
	require.Nil(t, d.For("acme"))
	budget, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := d.close(budget)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "tenant acme not stopped")

	release()
	require.NoError(t, d.close(t.Context()), "a later close waits for it still")
	select {
	case <-loop.done:
	default:
		t.Fatal("close returned before the loop ended")
	}
}

// Close stops every tenant's discovery loop within the release budget, and
// the pools after them.
func TestClose_StopsTheDiscoveryLoops(t *testing.T) {
	t.Parallel()
	a := newApp(t, testConfig(t, writeNestedSettings(t, map[string]map[string]any{"acme": nil, "globex": nil})), Options{})
	loops := *a.discoveries.cur.Load()
	require.Len(t, loops, 2)
	require.NoError(t, a.Close(context.Background()))
	for id, td := range loops {
		select {
		case <-td.done:
		case <-time.After(5 * time.Second):
			t.Fatalf("the loop of tenant %s did not stop", id)
		}
	}
	assert.Nil(t, a.discoveries.For("acme"))
	assert.Nil(t, a.pools.For("acme"))
}

// eventKey is the one dedupe key the tenant-lifecycle tests mark.
var eventKey = dedupe.Key{Table: "events", ID: "e1"}

// TestNew_ZeroPublishesClosedCounters boots with both labels aggregated and
// checks that the SSE counters New builds are exported at 0 before any
// stream opened, so an increase() alert sees the first drop (#905). Only
// instruments New builds can be checked here: a package-level counter binds
// to the first meter provider of the test binary, which an earlier test owns.
func TestNew_ZeroPublishesClosedCounters(t *testing.T) {
	guardGlobals(t)
	cfg := testConfig(t, writeSettings(t, nil))
	cfg.Prometheus = config.Prometheus{Enabled: true, Path: "/metrics"}
	a := newApp(t, cfg, Options{})

	body := get(t, a.Handler(), "/metrics").Body.String()
	for _, series := range []string{
		`wavehouse_sse_frames_sent_total\{[^}]*kind="keepalive"[^}]*\} 0`,
		`wavehouse_sse_bytes_sent_total\{[^}]*kind="event"[^}]*\} 0`,
		`wavehouse_sse_dropped_frames_total\{[^}]*kind="event"[^}]*reason="buffer_full"[^}]*\} 0`,
	} {
		assert.Regexp(t, `(?m)^`+series+`$`, body)
	}
	assert.NotContains(t, body, `tenant="`)
	assert.NotContains(t, body, `table="`)
}
