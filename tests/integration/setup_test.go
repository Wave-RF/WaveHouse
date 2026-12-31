//go:build integration

// Package tests contains integration tests for WaveHouse. The package brings
// up a single ClickHouse testcontainer and, against it, the production wiring
// (app.New: embedded NATS, ingest worker, hub, the API server) in
// TestMain, then exposes that environment to every test in the package via
// env(). Each test creates its own ClickHouse table for data
// isolation; the shared infra avoids the per-test container churn that drove
// flakes and slow runs in the previous monolithic file.
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Wave-RF/WaveHouse/internal/app"
	"github.com/Wave-RF/WaveHouse/internal/chversion"
	"github.com/Wave-RF/WaveHouse/internal/config"
	"github.com/Wave-RF/WaveHouse/internal/discovery"
	"github.com/Wave-RF/WaveHouse/internal/ingest"
	"github.com/Wave-RF/WaveHouse/internal/mq"
	"github.com/Wave-RF/WaveHouse/internal/mq/natstest"
	"github.com/Wave-RF/WaveHouse/internal/testutil"
	"github.com/Wave-RF/WaveHouse/internal/testutil/storedir"
	"github.com/Wave-RF/WaveHouse/internal/typelayer"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
	"github.com/Wave-RF/WaveHouse/pkg/settings"
	"github.com/Wave-RF/WaveHouse/pkg/tenant"
)

const (
	testCHPassword = "test"
	testCHDatabase = "default"
	testCHUser     = "default"
	// testOperatorKey is the shared app's operator key: the settings reload
	// route takes it whatever policy is adopted.
	testOperatorKey = "it-shared-operator-key"
)

// The suite's default roles.json and policies.json: default_role is the admin
// role, so a plain unauthenticated request runs as a privileged caller.
// suiteRoles is what every roles.json the suite adopts declares: admin, and
// member, the role writeTestSettings' claim-scoped pipes allow, so a policy a
// test adopts never drops a role a pipe names (the reload would refuse it).
var (
	suiteRoles      = []string{"admin", "member"}
	defaultRoles    = mustJSON(settings.RolesFile{Roles: suiteRoles})
	defaultPolicies = []byte(`{"default_role": "admin"}`)
)

// mustJSON is v as JSON, for the suite's fixed documents.
func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// testEnv holds the shared infrastructure available to every test.
type testEnv struct {
	ch         *chInstance
	chConn     driver.Conn
	chHTTPURL  string
	embeddedMQ mq.Broker
	baseURL    string // the wired API server, e.g. http://127.0.0.1:41234
	registry   *discovery.SchemaRegistry
	// types is the wired app's type layer, bound from the default tenant's
	// discovery by the app's own refresh hook.
	types *typelayer.Engine
	// settingsDir is the shared app's settings directory, which withPolicy
	// rewrites and reloads.
	settingsDir string
	// dynamoEndpoint is dynamodb-local, for the DynamoDB dedupe backend's
	// tests; the wired app does not use it.
	dynamoEndpoint string
}

var sharedEnv *testEnv

// env returns the package-shared environment. Tests must call this rather
// than build their own.
func env(t *testing.T) *testEnv {
	t.Helper()
	if sharedEnv == nil {
		t.Fatal("sharedEnv not initialized — TestMain must run first")
	}
	return sharedEnv
}

// tableCounter generates unique table-name suffixes per test so concurrent
// (or sequentially-run) tests don't collide on table state.
var tableCounter atomic.Uint64

// createTable creates a uniquely-named ClickHouse table for the calling test
// and registers cleanup to drop it. The schema registry is refreshed after
// creation so the API discovers the new table. Returns the table name.
// Parallel tests create tables concurrently: the registry never lets a
// refresh that started before this one replace what this one published.
//
// Pass the column DDL fragment without the wrapping `()` — for example:
//
//	createTable(t, "user_id String, value Float64", "ORDER BY user_id")
func createTable(t *testing.T, columns, tableOpts string) string {
	t.Helper()

	// Sanitize the test name into a valid CH identifier.
	safe := strings.NewReplacer("/", "_", " ", "_", "-", "_").Replace(t.Name())
	name := fmt.Sprintf("it_%s_%d", strings.ToLower(safe), tableCounter.Add(1))

	ctx := context.Background()
	stmt := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s (%s) ENGINE = MergeTree() %s",
		name, columns, tableOpts,
	)
	if err := sharedEnv.chConn.Exec(ctx, stmt); err != nil {
		t.Fatalf("create test table %s: %v", name, err)
	}

	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = sharedEnv.chConn.Exec(dropCtx, "DROP TABLE IF EXISTS "+name)
	})

	if err := sharedEnv.registry.Refresh(ctx); err != nil {
		t.Fatalf("refresh schema registry: %v", err)
	}
	return name
}

func TestMain(m *testing.M) {
	go buildWavehouseBinary()
	code, cleanup := setup()
	if code != 0 {
		cleanup()
		removeRolesBinary()
		os.Exit(code)
	}
	<-binaryBuilt

	exit := m.Run()
	cleanup()
	removeRolesBinary()
	os.Exit(exit)
}

// setup brings up the shared testcontainer and runs the wired app against
// it. Returns a non-zero code on any failure plus a cleanup func that is
// always safe to call (it tracks which resources actually started).
func setup() (int, func()) {
	ctx := context.Background()

	cleanups := newCleanupStack()
	cleanup := func() { cleanups.run() }

	ch, err := startClickHouse(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration setup: clickhouse: %v\n", err)
		return 1, cleanup
	}
	cleanups.push(func() {
		if ch.conn != nil {
			_ = ch.conn.Close()
		}
		_ = ch.container.Terminate(context.Background())
	})

	ddb, endpoint, err := startDynamoDBLocal(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration setup: dynamodb-local: %v\n", err)
		return 1, cleanup
	}
	cleanups.push(func() { _ = ddb.Terminate(context.Background()) })

	settingsDir, err := writeTestSettings(ch)
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration setup: settings: %v\n", err)
		return 1, cleanup
	}
	cleanups.push(func() { removeTestSettings(settingsDir) })

	// The wired app on a harness listener: the same construction the binary
	// uses (embedded NATS in-process, the ingest worker, hub bridge, every
	// handler), so the suite exercises the real wiring rather than a
	// hand-built subset that drifts from it.
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "integration setup: listen: %v\n", err)
		return 1, cleanup
	}
	// Scratch directories are removed after the app closes (LIFO).
	dataDir := mustTempDir()
	cleanups.push(func() { _ = os.RemoveAll(dataDir) })
	cfg := &config.Config{
		DataDir: dataDir,
		// The suite's client dials from loopback and plays the proxy, so
		// a traceparent it sends is joined (TestOTel_IngestTraceContinuity).
		Server: config.Server{ShutdownTimeout: 10, TrustedProxies: []string{"127.0.0.1", "::1"}},
		// Autofetch into the per-user cache, as a fresh checkout needs.
		ClickHouse: config.ClickHouse{ChtypesAutofetch: true},
		Auth:       config.Auth{OperatorKey: testOperatorKey},
		MQ:         embeddedMQ(),
		Cache:      config.Cache{Backend: config.CacheLocal, L1MaxCost: 1 << 30}, // 1 GB
		Dedupe:     config.Dedupe{Backend: config.DedupePebble},
		Coord:      config.Coord{Backend: config.CoordLocal},
		Ingest:     parseLimits(),
		Roles:      config.AllRoles(),
		Settings:   config.Settings{Dir: settingsDir},
	}
	// The api role opens the type layer, which fetches the chtypes artifact
	// for the container's ClickHouse line when the first tenant binds, unless
	// the per-user cache already holds it.
	a, err := app.New(ctx, app.Options{Config: cfg, Listener: ln})
	if err != nil {
		_ = ln.Close()
		fmt.Fprintf(os.Stderr, "integration setup: app: %v\n", err)
		return 1, cleanup
	}
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- a.Run(runCtx) }()
	cleanups.push(func() {
		stop()
		if err := <-runDone; err != nil {
			fmt.Fprintf(os.Stderr, "integration teardown: run: %v\n", err)
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = a.Close(closeCtx)
	})

	baseURL := "http://" + ln.Addr().String()
	// Boot tolerates an unreachable ClickHouse (degraded, retrying), but the
	// suite must not: wait for the sticky /livez, which turns 200 only once
	// schema discovery has succeeded.
	if err := waitForLive(ctx, baseURL, 30*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "integration setup: %v\n", err)
		return 1, cleanup
	}

	sharedEnv = &testEnv{
		ch:         ch,
		chConn:     ch.conn,
		chHTTPURL:  ch.httpURL(),
		embeddedMQ: a.MQ(),
		baseURL:    baseURL,
		registry:   a.Registry(),
		types:      a.Types(),

		settingsDir: settingsDir,

		dynamoEndpoint: endpoint,
	}
	return 0, cleanup
}

// writeTestSettings materializes the embedded seed with the ClickHouse block
// pointed at the testcontainer (tenantSettings) and a dev-style policy:
// default_role is the admin role, so the suite's plain unauthenticated
// requests exercise functionality as a privileged caller and can hit
// admin-gated endpoints without minting JWTs. A test that needs a restricted
// role adopts a policy of its own (withPolicy) and sends a token for the role
// (bearer); TestPipe_ClaimBindsOnNumericColumn,
// TestPipe_ValueCannotCloseHeredoc and
// TestPipe_HostileClaimValueMatchesItsLiteral mint one for the member role
// and the claim-scoped pipes written here. The pipes are here, not written by the
// tests, because the flat directory is shared and watched: one test
// rewriting it would reload every test's settings mid-run. The stream budget
// is shrunk to 1 GiB like the e2e fixture so the scratch directory stays
// small.
//
// The directory sits in a scratch parent of its own, removed with it
// (removeTestSettings): the settings watcher watches the parent too, and
// where fsnotify is kqueue (macOS) watching the shared temp directory opens
// and rescans every entry in it, on every change any process makes there.
func writeTestSettings(ch *chInstance) (string, error) {
	files, err := tenantSettings(ch, testCHDatabase)
	if err != nil {
		return "", err
	}
	files[settings.FilePipes] = []byte(`{"pipes": [` +
		`{"name": "tenant_totals", "sql": "SELECT tenant_id, sum(amount) AS total FROM ` + pipeClaimsTable + ` WHERE tenant_id IN {{ jwt.app_metadata.tenant_ids }} GROUP BY tenant_id ORDER BY tenant_id", "allowed_roles": ["member"]}, ` +
		`{"name": "tenant_labels", "sql": "SELECT tenant_id, $t$ AS label, region FROM ` + pipeHeredocTable + ` WHERE tenant_id IN {{ jwt.app_metadata.tenant_ids }} AND region = {{region}} ORDER BY tenant_id", "allowed_roles": ["member"]}, ` +
		`{"name": "tenant_literal", "sql": "SELECT label FROM ` + pipeLiteralTable + ` WHERE tenant_id = {{ jwt.app_metadata.tenant_id }} AND tenant_id IN {{ jwt.app_metadata.tenant_ids }} ORDER BY label", "allowed_roles": ["member"]}` +
		`]}`)
	dir := filepath.Join(mustTempDir(), "settings")
	if err := writeSettingsFiles(dir, files); err != nil {
		return "", err
	}
	return dir, nil
}

// removeTestSettings removes a directory writeTestSettings made, with its
// scratch parent.
func removeTestSettings(dir string) {
	_ = os.RemoveAll(filepath.Dir(dir)) //nolint:gosec // G703: dir is <os.MkdirTemp>/settings from writeTestSettings
}

// tenantSettings is one tenant's four files: the seed with the ClickHouse
// block pointed at the testcontainer's database, tokens verified with the
// testutil.MakeJWT secret (a request without one is still the default_role),
// and the dev-style policy.
func tenantSettings(ch *chInstance, database string) (map[string][]byte, error) {
	files, err := settings.Seed()
	if err != nil {
		return nil, err
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(files[settings.FileConfig], &doc); err != nil {
		return nil, fmt.Errorf("seed config.json: %w", err)
	}
	// The seed's auth block validates no token; the tests that run as a
	// restricted role mint HMAC tokens with the suite's JWT secret (bearer).
	var auth map[string]any
	if err := json.Unmarshal(doc["auth"], &auth); err != nil {
		return nil, fmt.Errorf("seed config.json auth: %w", err)
	}
	auth["jwt_secret"] = testutil.TestJWTSecret
	patch := map[string]any{
		"auth": auth,
		"clickhouse": map[string]any{
			"addr": ch.nativeAddr(), "http_port": mustAtoi(ch.httpPort), "http_scheme": "http",
			"database": database, "username": testCHUser, "password": testCHPassword, "query_timeout": 30, "insert_timeout": 30,
			"tls":     map[string]any{"enabled": false, "ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": false, "server_name": ""},
			"headers": map[string]any{}, "max_open_conns": 10, "max_idle_conns": 5,
		},
		"mq": map[string]any{"max_bytes_gb": 1},
	}
	for key, val := range patch {
		if doc[key], err = json.Marshal(val); err != nil {
			return nil, err
		}
	}
	if files[settings.FileConfig], err = json.MarshalIndent(doc, "", "  "); err != nil {
		return nil, err
	}
	files[settings.FileRoles] = defaultRoles
	files[settings.FilePolicies] = defaultPolicies
	return files, nil
}

// withPolicy adds p's table grants to the shared app's access-control policy
// for the calling test, the way an operator changes one: policies.json
// rewritten, with roles.json declaring every role it grants, then a reload
// through the ops route. The grants come out again when the test ends.
// default_role and admin_role stay the admin role, so unauthenticated
// requests keep running as a privileged caller and a restricted role is
// reached with a token for it (bearer).
//
// Only p.Tables is adopted, and its tables must be the test's own: the
// adopted policy is the union of the grants every running test holds, so
// parallel tests can each hold some without replacing another's.
func withPolicy(t *testing.T, p policy.Policy) {
	t.Helper()
	policyMu.Lock()
	defer policyMu.Unlock()
	for holder, grants := range heldGrants {
		for table := range p.Tables {
			if _, taken := grants[table]; taken && holder != t {
				t.Fatalf("withPolicy: %s already holds grants on %s", holder.Name(), table)
			}
		}
	}
	heldGrants[t] = p.Tables
	adoptHeldGrants(t, true)
	t.Cleanup(func() {
		policyMu.Lock()
		defer policyMu.Unlock()
		delete(heldGrants, t)
		adoptHeldGrants(t, false)
	})
}

// heldGrants is each running test's withPolicy grants; policyMu serializes
// the adoptions of their union.
var (
	policyMu   sync.Mutex
	heldGrants = map[*testing.T]map[string]policy.TablePolicy{}
)

// adoptHeldGrants adopts the union of heldGrants, or the suite's default
// policy when none is held. Under policyMu. A role goes in before the policy
// granting it and comes out after it (grow says which this is), so the
// directory watcher, which may reload between the two files, only ever sees
// a valid pair.
func adoptHeldGrants(t *testing.T, grow bool) {
	t.Helper()
	rolesDoc, policyDoc := defaultRoles, defaultPolicies
	if len(heldGrants) > 0 {
		p := policy.Policy{DefaultRole: "admin", AdminRole: "admin", Tables: map[string]policy.TablePolicy{}}
		roles := map[string]bool{}
		for _, role := range suiteRoles {
			roles[role] = true
		}
		for _, grants := range heldGrants {
			for table, perms := range grants {
				p.Tables[table] = perms
				for role := range perms {
					roles[role] = true
				}
			}
		}
		var err error
		if rolesDoc, err = json.Marshal(settings.RolesFile{Roles: slices.Sorted(maps.Keys(roles))}); err != nil {
			t.Fatalf("roles.json: %v", err)
		}
		if policyDoc, err = json.Marshal(p); err != nil {
			t.Fatalf("policies.json: %v", err)
		}
	}
	rolesFile, policyFile := settingsFile{settings.FileRoles, rolesDoc}, settingsFile{settings.FilePolicies, policyDoc}
	if grow {
		adoptSettings(t, rolesFile, policyFile)
	} else {
		adoptSettings(t, policyFile, rolesFile)
	}
}

// settingsFile is one file of the settings directory and its new content.
type settingsFile struct {
	name string
	data []byte
}

// adoptSettings writes files, in order, into the shared app's settings
// directory and reloads it, failing the test unless the reload adopts them.
// Each file is renamed into place, so the directory watcher never reads one
// half-written.
func adoptSettings(t *testing.T, files ...settingsFile) {
	t.Helper()
	e := env(t)
	for _, f := range files {
		tmp := filepath.Join(filepath.Dir(e.settingsDir), filepath.Base(e.settingsDir)+"."+f.name+".tmp")
		if err := os.WriteFile(tmp, f.data, 0o600); err != nil {
			t.Fatalf("write %s: %v", f.name, err)
		}
		if err := os.Rename(tmp, filepath.Join(e.settingsDir, f.name)); err != nil {
			t.Fatalf("install %s: %v", f.name, err)
		}
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.baseURL+"/v1/ops/settings/reload", nil)
	if err != nil {
		t.Fatalf("reload request: %v", err)
	}
	req.Header.Set("X-Operator-Key", testOperatorKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("settings reload not adopted: %d %s", resp.StatusCode, body)
	}
}

// bearer is an Authorization header value carrying a token for role, signed
// with the shared app's JWT secret, with claims beside the role claim.
func bearer(t *testing.T, role string, claims map[string]any) string {
	t.Helper()
	all := map[string]any{"role": role}
	maps.Copy(all, claims)
	return "Bearer " + testutil.MakeJWT(t, all)
}

// writeSettingsFiles writes one tenant's files into dir.
func writeSettingsFiles(dir string, files map[string][]byte) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// bootApp boots a process of its own over settingsDir, with limits, and returns its
// base URL once it is live.
func bootApp(t *testing.T, settingsDir string, limits config.Ingest) string {
	t.Helper()
	ctx := context.Background()
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	a, err := app.New(ctx, app.Options{Listener: ln, Config: &config.Config{
		DataDir:  storedir.New(t),
		Server:   config.Server{ShutdownTimeout: 10},
		MQ:       embeddedMQ(),
		Cache:    config.Cache{Backend: config.CacheLocal, L1MaxCost: 1 << 20},
		Dedupe:   config.Dedupe{Backend: config.DedupePebble},
		Coord:    config.Coord{Backend: config.CoordLocal},
		Ingest:   limits,
		Roles:    config.AllRoles(),
		Settings: config.Settings{Dir: settingsDir},
	}})
	require.NoError(t, err)
	runCtx, stop := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() { runDone <- a.Run(runCtx) }()
	t.Cleanup(func() {
		stop()
		assert.NoError(t, <-runDone)
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		assert.NoError(t, a.Close(closeCtx))
	})
	baseURL := "http://" + ln.Addr().String()
	require.NoError(t, waitForLive(ctx, baseURL, 30*time.Second))
	return baseURL
}

// waitForLive polls /livez until it returns 200 or the timeout elapses,
// reporting the last response so a degraded boot's diagnostic surfaces.
func waitForLive(ctx context.Context, baseURL string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	last := "no response"
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/livez", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
			last = fmt.Sprintf("%d %s", resp.StatusCode, strings.TrimSpace(string(body)))
		} else {
			last = err.Error()
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("server not live after %s: %s", timeout, last)
}

func mustAtoi(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil {
		panic(fmt.Sprintf("integration setup: port %q is not numeric: %v", s, err))
	}
	return n
}

// chInstance bundles a ClickHouse testcontainer with the connection + ports
// the rest of setup needs. Keeping this as a struct keeps the setup() flow
// readable instead of threading five return values around.
type chInstance struct {
	container  testcontainers.Container
	conn       driver.Conn
	host       string
	nativePort string
	httpPort   string
}

func (c *chInstance) nativeAddr() string { return fmt.Sprintf("%s:%s", c.host, c.nativePort) }
func (c *chInstance) httpURL() string    { return fmt.Sprintf("http://%s:%s", c.host, c.httpPort) }

// startClickHouse starts a ClickHouse testcontainer and returns it plus a
// connected native-protocol driver, the host:port the driver dials, and the
// mapped HTTP port.
//
// ClickHouse opens 9000/tcp early in startup — before it can accept native
// queries. Waiting only on the listening port produced flakes where the
// next chConn call hit "connection reset by peer" mid-handshake. We wait on
// both 9000/tcp AND /ping returning 200, then explicitly Ping the native
// connection before returning. Belt-and-suspenders against the readiness
// race; the dominant flake mode tracked in #70.
func startClickHouse(ctx context.Context) (*chInstance, error) {
	chReq := testcontainers.ContainerRequest{
		// The pinned test ClickHouse: the type layer answers with the
		// artifact for the server's own line (#536).
		Image:        chversion.TestImage,
		ExposedPorts: []string{"9000/tcp", "8123/tcp"},
		Env:          map[string]string{"CLICKHOUSE_PASSWORD": testCHPassword},
		// The tests that stop ClickHouse mid-run stop it as an outage, and the
		// server would otherwise outlast their stop timeout: on SIGTERM, 26.8
		// waits for its idle client connections to close, which takes a
		// native one its 10 s poll interval and an HTTP keep-alive one its
		// 30 s keep-alive timeout. Measured with one idle native connection, a
		// stop took 13 s (5 s on 26.6) and with this setting 1 s.
		Files: []testcontainers.ContainerFile{{
			Reader:            strings.NewReader("<clickhouse><shutdown_wait_unfinished>1</shutdown_wait_unfinished></clickhouse>"),
			ContainerFilePath: "/etc/clickhouse-server/config.d/test_shutdown.xml",
			FileMode:          0o644,
		}, {
			Reader:            strings.NewReader(testUsers()),
			ContainerFilePath: "/etc/clickhouse-server/users.d/test_users.xml",
			FileMode:          0o644,
		}},
		WaitingFor: wait.ForAll(
			wait.ForListeningPort("9000/tcp"),
			wait.ForHTTP("/ping").WithPort("8123/tcp").WithStatusCodeMatcher(func(status int) bool {
				return status == http.StatusOK
			}),
		).WithDeadline(120 * time.Second),
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: chReq,
		Started:          true,
	})
	if err != nil {
		return nil, fmt.Errorf("start container: %w", err)
	}
	ch := &chInstance{container: container}

	if ch.host, err = container.Host(ctx); err != nil {
		return ch, fmt.Errorf("host: %w", err)
	}
	nativePort, err := container.MappedPort(ctx, "9000")
	if err != nil {
		return ch, fmt.Errorf("native port: %w", err)
	}
	ch.nativePort = nativePort.Port()
	httpPort, err := container.MappedPort(ctx, "8123")
	if err != nil {
		return ch, fmt.Errorf("http port: %w", err)
	}
	ch.httpPort = httpPort.Port()

	ch.conn, err = clickhouse.Open(&clickhouse.Options{
		Addr: []string{ch.nativeAddr()},
		Auth: clickhouse.Auth{Database: testCHDatabase, Username: testCHUser, Password: testCHPassword},
	})
	if err != nil {
		return ch, fmt.Errorf("open driver: %w", err)
	}

	// `clickhouse.Open` is lazy. Force the dial here with retries so the
	// first real Exec can't be the one that meets a half-ready server.
	// Surface the last meaningful (non-context) error on timeout rather
	// than the generic context.DeadlineExceeded from the final Ping.
	if err := waitForNativeReady(ctx, ch.conn, 30*time.Second); err != nil {
		return ch, fmt.Errorf("native ping: %w", err)
	}
	return ch, nil
}

// natsImage is the server line the external-NATS tests run against, and the
// one the shipped Helm values pin and the embedded broker runs;
// check-nats-versions keeps them on one line (#817).
const natsImage = "nats:2.15.1-alpine"

// startNATS starts NATS as deployments/nats/values.yaml configures it — its
// accounts, users and permissions, JetStream on file storage — and returns
// its client URL. Nothing is created on it: that is the operator's step.
// The store is a tmpfs, so the container leaves nothing behind.
func startNATS(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	conf, err := natstest.ServerConfig(natstest.ShippedValues(), "/data")
	if err != nil {
		t.Fatalf("nats config: %v", err)
	}
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        natsImage,
			ExposedPorts: []string{"4222/tcp"},
			Tmpfs:        map[string]string{"/data": "rw"},
			Files: []testcontainers.ContainerFile{{
				Reader: bytes.NewReader(conf), ContainerFilePath: "/etc/nats/nats-server.conf", FileMode: 0o644,
			}},
			// The log line alone can precede the host port's forwarding when
			// several containers start at once.
			WaitingFor: wait.ForAll(
				wait.ForLog("Server is ready"),
				wait.ForListeningPort("4222/tcp"),
			).WithDeadline(60 * time.Second),
		},
		Started: true,
	})
	if container != nil {
		t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	}
	if err != nil {
		t.Fatalf("start nats: %v", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "4222/tcp", "nats")
	if err != nil {
		t.Fatalf("nats endpoint: %v", err)
	}
	return endpoint
}

// startDynamoDBLocal starts dynamodb-local in memory (no volume) and
// returns it with its endpoint URL.
func startDynamoDBLocal(ctx context.Context) (testcontainers.Container, string, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "amazon/dynamodb-local:3.3.1",
			Cmd:          []string{"-jar", "DynamoDBLocal.jar", "-inMemory"},
			ExposedPorts: []string{"8000/tcp"},
			WaitingFor:   wait.ForListeningPort("8000/tcp").WithStartupTimeout(60 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("start container: %w", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "8000/tcp", "http")
	if err != nil {
		return container, "", fmt.Errorf("endpoint: %w", err)
	}
	return container, endpoint, nil
}

func waitForNativeReady(ctx context.Context, conn driver.Conn, timeout time.Duration) error {
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var lastReal error
	for {
		err := conn.Ping(pingCtx)
		if err == nil {
			return nil
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			lastReal = err
		}
		if pingCtx.Err() != nil {
			if lastReal != nil {
				return lastReal
			}
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// seedLimits is the ingest worker's batch limits as the seed sets them, for
// a worker started outside internal/app.
func seedLimits(tenant.ID) (ingest.Limits, bool) {
	return ingest.Limits{MaxBatchBytes: 262144, MaxBatchWait: 5 * time.Second, InsertTimeout: 30 * time.Second, RetryBackoffMax: 30 * time.Second}, true
}

// embeddedMQ is the embedded queue with the consumer settings boot config
// defaults to, for a Config built without config.Load (which New refuses
// without them).
func embeddedMQ() config.MQ {
	return config.MQ{Backend: config.MQEmbedded, AckWait: mq.DefaultAckWait, MaxAckPending: mq.DefaultMaxAckPending, Prefetch: mq.DefaultPrefetch}
}

// parseLimits is the boot ingest block config.Load would give an API process.
func parseLimits() config.Ingest {
	return config.Ingest{ParseTimeout: 30 * time.Second, MaxParseTimeout: 5 * time.Minute}
}

func mustTempDir() string {
	dir, err := os.MkdirTemp("", "wavehouse-it-")
	if err != nil {
		panic(fmt.Sprintf("integration setup: temp dir: %v", err))
	}
	return dir
}

// cleanupStack is a LIFO list of cleanup funcs. Pushing during setup and
// running on exit gives a deterministic teardown order regardless of which
// step failed.
type cleanupStack struct{ fns []func() }

func newCleanupStack() *cleanupStack { return &cleanupStack{} }

func (c *cleanupStack) push(fn func()) { c.fns = append(c.fns, fn) }

func (c *cleanupStack) run() {
	for i := len(c.fns) - 1; i >= 0; i-- {
		c.fns[i]()
	}
	c.fns = nil
}
