package config

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
)

// Config is the top-level application configuration.
type Config struct {
	// DataDir is the root for embedded state. NATS JetStream lives at
	// `<DataDir>/nats`; Pebble, holding every tenant's dedupe store while any
	// tenant has dedupe enabled, at `<DataDir>/pebble`.
	// Subdirectory names are conventions, not config — one knob, one mount.
	// In a container this MUST resolve to a host-backed volume; the relative
	// `./data` default is fine for local binary use only.
	DataDir string `yaml:"data_dir" env:"WH_DATA_DIR"`
	// Roles are the components this process runs (every role by default);
	// a Deployment per role differs only in this. See Role.
	Roles []Role `yaml:"roles" env:"WH_ROLES"`
	// InstanceID names this process: a field on every log line once loaded,
	// service.instance.id in its telemetry, and the holder a coord.backend=nats
	// lease names. Empty resolves to <hostname>-<8 hex> at Load.
	InstanceID string     `yaml:"instance_id" env:"WH_INSTANCE_ID"`
	Server     Server     `yaml:"server"`
	ClickHouse ClickHouse `yaml:"clickhouse"`
	MQ         MQ         `yaml:"mq"`
	Ingest     Ingest     `yaml:"ingest"`
	Cache      Cache      `yaml:"cache"`
	Dedupe     Dedupe     `yaml:"dedupe"`
	Coord      Coord      `yaml:"coord"`
	Auth       Auth       `yaml:"auth"`
	OTel       OTel       `yaml:"otel"`
	Prometheus Prometheus `yaml:"prometheus"`
	Profiling  Profiling  `yaml:"profiling"`
	Settings   Settings   `yaml:"settings"`
}

// EnvSettingsDir is the environment variable naming the settings directory —
// the same variable the Settings.Dir struct tag binds. Subcommands
// (`wavehouse validate`) read it directly without loading config, so the name
// is exported here as the single authority; a struct tag must be a literal,
// so a config test pins the tag to this constant to prevent drift.
const EnvSettingsDir = "WH_SETTINGS_DIR"

// EnvConfig names the boot-config file (default: ./config.yaml) and
// EnvLogLevel the minimum log level. Neither is a Config field — the first
// locates the file the struct is read from, the second is read by main
// directly — so they are declared here as the process-level names unboundEnv
// must not flag.
const (
	EnvConfig   = "WH_CONFIG"
	EnvLogLevel = "WH_LOG_LEVEL"
)

// Settings locates the hot-reloadable settings directory — the four JSON
// documents (roles.json, policies.json, pipes.json, config.json) validated by
// pkg/settings. Boot-tier by necessity: it's the pointer the reload
// machinery follows, so it can't live behind itself. REQUIRED, with no
// default: a baked-in path would turn a
// missing mount into silent misconfiguration instead of an explicit operator
// choice, and the binary has no compiled tunable defaults to fall back on —
// `wavehouse bootstrap [dir]` writes the starter directory (the container
// images preset WH_SETTINGS_DIR=/app/settings and expect a mount there).
type Settings struct {
	Dir string `yaml:"dir" env:"WH_SETTINGS_DIR"`
}

// OTel configures the OpenTelemetry pipeline. `enabled` is the master switch;
// when false, no signals are initialized regardless of the per-signal toggles.
// The OTLP destination — endpoint, TLS, custom CA, mutual TLS, and auth headers
// — is configured through the standard OTEL_EXPORTER_OTLP_* environment
// variables read by the OpenTelemetry SDK, not WaveHouse config. See
// docs/src/content/docs/configuration.mdx.
type OTel struct {
	Enabled bool        `yaml:"enabled" env:"WH_OTEL_ENABLED"`
	Traces  OTelTraces  `yaml:"traces"`
	Metrics OTelMetrics `yaml:"metrics"`
	Logs    OTelLogs    `yaml:"logs"`
}

type OTelTraces struct {
	Enabled    bool    `yaml:"enabled" env:"WH_OTEL_TRACES_ENABLED"`
	SampleRate float64 `yaml:"sample_rate" env:"WH_OTEL_TRACES_SAMPLE_RATE"`
}

type OTelMetrics struct {
	Enabled bool `yaml:"enabled" env:"WH_OTEL_METRICS_ENABLED"`
}

// Prometheus controls a Prometheus exposition endpoint served alongside (or
// independently of) the OTLP push exporter. It is its own top-level block so
// operators using Prometheus scraping (Grafana Alloy / Mimir / etc.) don't
// have to hunt through `[otel]` for an output they don't otherwise care about.
// Internally the same OTel MeterProvider drives both — the Prometheus exporter
// is an additional Reader — but the user-facing config keeps the two outputs
// distinct.
//
// Works in any of three combinations: OTel only, Prometheus only, or both. If
// only Prometheus is enabled, the MeterProvider is still created so runtime +
// custom metrics flow to `/metrics`; no OTLP push is attempted.
//
// Port `0` mounts the endpoint on the existing API server router. A non-zero
// port spins up a dedicated HTTP listener — useful for firewalling metrics
// off the public API surface in production.
type Prometheus struct {
	Enabled bool   `yaml:"enabled" env:"WH_PROMETHEUS_ENABLED"`
	Path    string `yaml:"path" env:"WH_PROMETHEUS_PATH"`
	Port    int    `yaml:"port" env:"WH_PROMETHEUS_PORT"`
	// PerTableMetrics keeps the table label on the metrics that carry one.
	// Off, each reports one series summed over every table, on every metric
	// output (the MeterProvider is shared), so a schema with thousands of
	// tables does not become thousands of series per metric.
	PerTableMetrics bool `yaml:"per_table_metrics" env:"WH_METRICS_PER_TABLE"`
	// PerTenantMetrics keeps the tenant label on the metrics tied to a
	// tenant, capped per process (#891). Off, each reports one series summed
	// over every tenant, for deployments with many tenants.
	PerTenantMetrics bool `yaml:"per_tenant_metrics" env:"WH_METRICS_PER_TENANT"`
	// HTTPBodySizeMetrics keeps the HTTP server's request and response body
	// size histograms, the largest families a replica exports; off by default.
	HTTPBodySizeMetrics bool `yaml:"http_body_size_metrics" env:"WH_METRICS_HTTP_BODY_SIZE"`
}

// OTelLogs sample rate applies to OTLP export of DEBUG/INFO only.
// WARN and ERROR always export at 100% — dropping them silently during
// incidents is too dangerous to expose as a knob. Stdout receives 100% of
// records regardless of this rate (sampling for scraped-log pipelines like
// Loki/Promtail belongs at the scraper, not the application).
type OTelLogs struct {
	Enabled    bool    `yaml:"enabled" env:"WH_OTEL_LOGS_ENABLED"`
	SampleRate float64 `yaml:"sample_rate" env:"WH_OTEL_LOGS_SAMPLE_RATE"`
}

// Server holds listener wiring. The CORS allowlist is a tenant tunable and
// lives in the settings directory's config.json (internal/settings), as do
// the SSE keepalive and gap-window knobs (stream.*).
type Server struct {
	Port            int `yaml:"port" env:"WH_SERVER_PORT"`
	ShutdownTimeout int `yaml:"shutdown_timeout" env:"WH_SERVER_SHUTDOWN_TIMEOUT"`
	// TrustedProxies names the reverse proxies whose X-Forwarded-For and
	// traceparent are believed: CIDRs or bare addresses, parsed by
	// TrustedProxyPrefixes. Empty, the default, trusts no peer: the client is
	// the connection's own address and an incoming trace is linked, not joined.
	TrustedProxies []string `yaml:"trusted_proxies" env:"WH_SERVER_TRUSTED_PROXIES"`
}

// ClickHouse holds the connection ceiling and how the type layer gets chtypes
// artifacts. The wiring — address, HTTP port and scheme, database, username,
// password, query timeout, TLS, headers, pool size — is the settings
// directory's `clickhouse` block (hot-reloadable: a change swaps the
// connection; the password is a tenant's own, #529). The ceiling and the
// chtypes keys stay here because each is read once per process: capacity, and
// the registry the type layer opens at boot.
type ClickHouse struct {
	// MaxTotalConns caps the native connections the process may hold open
	// across its pools: the settings directory's clickhouse.max_open_conns
	// must not exceed it. 0, the default, is no ceiling.
	MaxTotalConns int `yaml:"max_total_conns" env:"WH_CH_MAX_TOTAL_CONNS"`
	// ChtypesCache is the chtypes cache root the type layer reads artifacts
	// from and autofetch installs into (typelayer.Config.CacheDir), with
	// CHTYPES_CACHE semantics: the dev SDK uses <dir>/v2-dev, as `chtypes
	// fetch --cache <dir>` does. Empty, the default, is $CHTYPES_CACHE, else
	// ${XDG_CACHE_HOME:-~/.cache}/chtypes/v2-dev. Either way
	// /usr/local/share/chtypes/v2-dev and /opt/chtypes/v2-dev are read after
	// it, as the layout itself.
	// Only a process with the api role reads the three chtypes keys.
	ChtypesCache string `yaml:"chtypes_cache" env:"WH_CHTYPES_CACHE"`
	// ChtypesAutofetch fetches a ClickHouse line no layout holds when its
	// first tenant binds. On by default; off (air-gapped), such a tenant is
	// unavailable and a host with no build made for this chtypes SDK refuses
	// boot.
	ChtypesAutofetch bool `yaml:"chtypes_autofetch" env:"WH_CHTYPES_AUTOFETCH"`
	// ChtypesArtifactsURL is the registries and mirrors a fetch tries, in
	// order, comma-separated (CHTYPES_ARTIFACTS_URL semantics). The 2.0.0-dev
	// SDK ignores it (with one warning) and fetches only from its staging
	// registry; chtypes 2.0.0 honours it again.
	ChtypesArtifactsURL string `yaml:"chtypes_artifacts_url" env:"WH_CHTYPES_ARTIFACTS_URL"`
}

// Ingest bounds how long an API process spends parsing one ingest request's
// body. Its waits for a parse slot are not counted; between windows they have
// the same limit, apart. A tenant's own ingest.parse_timeout (the settings
// directory) replaces ParseTimeout for its requests, up to MaxParseTimeout;
// the rest of the settings directory's ingest block is the worker's batching.
type Ingest struct {
	// ParseTimeout is the limit for a tenant that sets none. A body still
	// being read past it stops at the next parse window and is a 422; a
	// window already running finishes, since the published chtypes library
	// builds decline a cancellable call (option-not-implemented).
	ParseTimeout time.Duration `yaml:"parse_timeout" env:"WH_INGEST_PARSE_TIMEOUT"`
	// MaxParseTimeout is the most a tenant's ingest.parse_timeout may be.
	MaxParseTimeout time.Duration `yaml:"max_parse_timeout" env:"WH_INGEST_MAX_PARSE_TIMEOUT"`
}

func (i Ingest) validate() error {
	if i.ParseTimeout <= 0 {
		return fmt.Errorf("ingest.parse_timeout (WH_INGEST_PARSE_TIMEOUT) must be > 0, got %s", i.ParseTimeout)
	}
	if i.MaxParseTimeout <= 0 {
		return fmt.Errorf("ingest.max_parse_timeout (WH_INGEST_MAX_PARSE_TIMEOUT) must be > 0, got %s", i.MaxParseTimeout)
	}
	if i.ParseTimeout > i.MaxParseTimeout {
		return fmt.Errorf("ingest.parse_timeout (WH_INGEST_PARSE_TIMEOUT) %s is over ingest.max_parse_timeout (WH_INGEST_MAX_PARSE_TIMEOUT) %s", i.ParseTimeout, i.MaxParseTimeout)
	}
	return nil
}

// ChtypesBases is ChtypesArtifactsURL split on commas, blanks dropped; nil
// when empty.
func (c ClickHouse) ChtypesBases() []string {
	var out []string
	for _, b := range strings.Split(c.ChtypesArtifactsURL, ",") {
		if b = strings.TrimSpace(b); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// Auth holds the platform's own credential. The verifier wiring — `jwks_url`,
// `jwt_secret`, `audience`, `issuer`, `role_claim` — is the settings directory's `auth` block
// (hot-reloadable: a change rebuilds the tenant's verifier; the HMAC secret
// is a tenant's own, #529). There is no on/off switch: the middleware always
// runs. A request with no token, or an invalid/expired one, falls back to the
// policy default_role; elevated access requires a valid token whose role
// claim matches a granted role (or the policy admin_role). With neither
// jwt_secret nor jwks_url set, no token can validate, so every request is
// the default role — a pure public deployment.
//
// OperatorKey is an optional non-JWT credential for the operator running the
// deployment: a request presenting it via an "Authorization: Operator <key>"
// header (or the X-Operator-Key alias) is authorized as a full-access platform
// operator, independent of the JWT verifier, and keeps working even if the
// policy is missing/deleted (break-glass recovery, e.g. fixing policies.json). Empty (the default) disables
// it. Treat it as an admin secret.
type Auth struct {
	OperatorKey string `yaml:"operator_key" env:"WH_AUTH_OPERATOR_KEY"`
}

// Role is one part of the work a process can run.
type Role string

const (
	// RoleAPI serves the HTTP API and everything that answers it: schema
	// discovery, the auth verifiers, and the SSE hub with its bridge off the
	// queue and its keepalive wheels. Per process: every API process runs
	// its own.
	RoleAPI Role = "api"
	// RoleIngest runs the ingest worker, queue to ClickHouse. Under nats each
	// shard of the queue is delivered to one ingest process at a time.
	RoleIngest Role = "ingest"
	// RoleDedupe runs the dedupe worker, which takes the records of tenants
	// with dedupe on off the dedupe stage, checks their ids against the
	// dedupe store (which this role alone opens) and publishes the ones not
	// seen before to the ingest queue. Under nats each dedupe shard is
	// delivered to one dedupe process at a time.
	RoleDedupe Role = "dedupe"
)

var allRoles = []Role{RoleAPI, RoleIngest, RoleDedupe}

// AllRoles is every role, the default: one process runs all the work.
func AllRoles() []Role { return slices.Clone(allRoles) }

// Has reports whether this process runs role r.
func (c *Config) Has(r Role) bool { return slices.Contains(c.Roles, r) }

// splitsCache reports whether this process runs exactly one of api and
// ingest: the ingest worker invalidates the cache the API reads, so that
// pair must reach one cache. A process running neither holds no cache.
func (c *Config) splitsCache() bool { return c.Has(RoleAPI) != c.Has(RoleIngest) }

func (c *Config) validateRoles() error {
	if len(c.Roles) == 0 {
		return fmt.Errorf("roles (WH_ROLES) is empty: name at least one of %s", joinRoles(allRoles))
	}
	for i, r := range c.Roles {
		switch {
		case r == "":
			return fmt.Errorf("roles (WH_ROLES) %s has an empty entry", joinRoles(c.Roles))
		case !slices.Contains(allRoles, r):
			return fmt.Errorf("roles (WH_ROLES) %q is not a role; valid: %s", r, joinRoles(allRoles))
		case slices.Contains(c.Roles[:i], r):
			return fmt.Errorf("roles (WH_ROLES) names %q twice", r)
		}
	}
	return nil
}

// validateTopology refuses a role set the selected backends cannot serve.
func (c *Config) validateTopology() error {
	if c.MQ.Backend == MQEmbedded && len(c.Roles) != len(allRoles) {
		return fmt.Errorf("roles %s with mq.backend=embedded: the embedded MQ lives inside this process, and a process without it cannot reach its queue — run every role (%s), or set a shared mq.backend", joinRoles(c.Roles), joinRoles(allRoles))
	}
	if err := c.validateNATSTopology(); err != nil {
		return err
	}
	if c.splitsCache() && c.Cache.Backend == CacheLocal {
		return fmt.Errorf("roles %s with cache.backend=local: api and ingest run in different processes, and the ingest worker's cache invalidation would never reach the API's cache — run api and ingest together, or set cache.backend=redis, one cache every process shares", joinRoles(c.Roles))
	}
	return nil
}

func joinRoles(roles []Role) string {
	names := make([]string, len(roles))
	for i, r := range roles {
		names[i] = string(r)
	}
	return strings.Join(names, ",")
}

// defaultInstanceID is <hostname>-<8 hex>: the hostname for a reader (a
// pod's name), the random suffix so a restarted process is a new instance.
func defaultInstanceID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "wavehouse"
	}
	var suffix [4]byte
	_, _ = rand.Read(suffix[:]) // never fails (crypto/rand)
	return host + "-" + hex.EncodeToString(suffix[:])
}

// defaults is the one definition of every boot-config default: Load starts
// from it, then decodes the YAML over it, then applies WH_* variables over
// that. A key the file sets — to false, 0 or "" too — therefore wins over its
// default, which an `env-default` tag cannot do: cleanenv applies those after
// the decode, to any field still zero, so it can't tell an explicit zero from
// an absent key (#631). A key absent here defaults to its zero value.
// configuration.mdx documents these; a config test pins the two together.
func defaults() Config {
	return Config{
		DataDir:    "./data",
		Roles:      AllRoles(),
		Server:     Server{Port: 8080, ShutdownTimeout: 10},
		ClickHouse: ClickHouse{ChtypesAutofetch: true},
		MQ:         MQ{Backend: MQEmbedded, AckWait: defaultAckWait, MaxAckPending: defaultMaxAckPending, Prefetch: defaultPrefetch, NATS: defaultMQNATS()},
		Ingest:     Ingest{ParseTimeout: 30 * time.Second, MaxParseTimeout: 5 * time.Minute},
		Cache: Cache{
			Backend: CacheLocal, L1MaxCost: 64 << 20,
			Redis: CacheRedisConfig{
				Mode: RedisStandalone, KeyPrefix: "wh",
				Timeout: 100 * time.Millisecond, DialTimeout: time.Second,
				MaxValueBytes: 1 << 20, CompressMinBytes: 1 << 10, VersionTTL: 168 * time.Hour,
			},
		},
		Dedupe: Dedupe{
			Backend: DedupePebble, Lease: 30 * time.Second, ReserveConcurrency: 64, Shards: 1,
			DynamoDB: DedupeDynamoDBConfig{Timeout: 250 * time.Millisecond, MaxAttempts: 3, RetryMode: "standard"},
		},
		Coord: Coord{Backend: CoordLocal},
		OTel: OTel{
			Traces:  OTelTraces{Enabled: true, SampleRate: 1.0},
			Metrics: OTelMetrics{Enabled: true},
			Logs:    OTelLogs{Enabled: true, SampleRate: 1.0},
		},
		Prometheus: Prometheus{Path: "/metrics", PerTableMetrics: true, PerTenantMetrics: true},
		Profiling:  Profiling{Addr: "127.0.0.1:6060"},
	}
}

// Validate checks the loaded configuration for logical consistency.
func (c *Config) Validate() error {
	if c.Server.Port < 1 || c.Server.Port > 65535 {
		return fmt.Errorf("server.port %d out of range 1-65535", c.Server.Port)
	}

	if c.Server.ShutdownTimeout < 0 {
		return fmt.Errorf("server.shutdown_timeout must be non-negative")
	}

	if strings.TrimSpace(c.Settings.Dir) == "" {
		return fmt.Errorf("settings.dir (%s) is required: point it at a settings directory, or create one with `wavehouse bootstrap [dir]`", EnvSettingsDir)
	}

	if c.ClickHouse.MaxTotalConns < 0 {
		return fmt.Errorf("clickhouse.max_total_conns must be >= 0 (0 is no ceiling), got %d", c.ClickHouse.MaxTotalConns)
	}

	for _, b := range c.ClickHouse.ChtypesBases() {
		if !strings.HasPrefix(b, "https://") && !strings.HasPrefix(b, "http://") && !strings.HasPrefix(b, "file://") {
			return fmt.Errorf("clickhouse.chtypes_artifacts_url (WH_CHTYPES_ARTIFACTS_URL): %q is not an http(s):// or file:// URL", b)
		}
	}

	if c.OTel.Enabled {
		// Only validate sample rates for signals that are actually enabled —
		// an unused field shouldn't block startup.
		if c.OTel.Traces.Enabled {
			if r := c.OTel.Traces.SampleRate; r < 0 || r > 1 {
				return fmt.Errorf("otel.traces.sample_rate %g out of range [0.0, 1.0]", r)
			}
		}
		if c.OTel.Logs.Enabled {
			if r := c.OTel.Logs.SampleRate; r < 0 || r > 1 {
				return fmt.Errorf("otel.logs.sample_rate %g out of range [0.0, 1.0]", r)
			}
		}
	}

	// Prometheus exposition is independent of OTel — operators can run it
	// standalone (Alloy scrape, no OTLP push) or alongside OTLP push.
	if c.Prometheus.Enabled {
		p := c.Prometheus
		if p.Port < 0 || p.Port > 65535 {
			return fmt.Errorf("prometheus.port %d out of range [0, 65535]", p.Port)
		}
		if p.Port != 0 && p.Port == c.Server.Port {
			return fmt.Errorf("prometheus.port collides with server.port (%d); use 0 to mount on the API server or pick a different port", p.Port)
		}
		if !strings.HasPrefix(p.Path, "/") {
			return fmt.Errorf("prometheus.path %q must start with '/'", p.Path)
		}
		// Chi registers /metrics before the health routes — a collision here
		// would silently shadow the probe (first-registered-wins) rather than
		// erroring at boot. Fail loud so the misconfig is debuggable. Covers
		// the canonical /livez, /readyz and the deprecated /healthz, /health,
		// /ready aliases.
		for _, reserved := range []string{"/livez", "/readyz", "/healthz", "/health", "/ready"} {
			if p.Path == reserved {
				return fmt.Errorf("prometheus.path %q conflicts with reserved endpoint", p.Path)
			}
		}
		// Same-port mode mounts the (unauthenticated) metrics handler on the
		// main router. A path inside the /v1 namespace would shadow the
		// authenticated API subtree with a public handler — worse than the
		// /livez shadow case because it leaks at an authenticated-looking URL.
		if p.Port == 0 && (p.Path == "/v1" || strings.HasPrefix(p.Path, "/v1/")) {
			return fmt.Errorf("prometheus.path %q conflicts with authenticated /v1 API namespace when prometheus.port is 0", p.Path)
		}
	}

	if err := c.validateProfiling(); err != nil {
		return err
	}
	if err := c.validateTrustedProxies(); err != nil {
		return err
	}
	if err := c.validateRoles(); err != nil {
		return err
	}
	if err := c.validateBackends(); err != nil {
		return err
	}
	if err := c.validateTopology(); err != nil {
		return err
	}
	return c.Ingest.validate()
}

// Load reads config from a YAML file (if it exists) with env var overrides.
// Both sources are strict: a YAML key the Config struct doesn't declare, or
// a WH_* environment variable no field binds, is an error naming every
// offender, so a tunable that moved to the settings directory (or a typo)
// can't be silently ignored. The environment always carries unrelated
// names, so only the WH_ prefix is checked there. Boot is the validator for
// this half of configuration — there is no dry run; a refused boot is the
// loud signal.
func Load(path string) (*Config, error) {
	if err := rejectUnboundEnv(os.Environ()); err != nil {
		return nil, err
	}
	cfg := defaults()
	if _, err := os.Stat(path); err == nil {
		if err := cleanenv.ReadConfig(path, &cfg); err != nil {
			return nil, fmt.Errorf("read config: %w", err)
		}
		if err := rejectUnknownKeys(path); err != nil {
			return nil, err
		}
	} else {
		if err := cleanenv.ReadEnv(&cfg); err != nil {
			return nil, fmt.Errorf("read env: %w", err)
		}
	}

	for i, r := range cfg.Roles {
		cfg.Roles[i] = Role(strings.TrimSpace(string(r)))
	}
	cfg.MQ.NATS.trimURLs()
	if cfg.InstanceID = strings.TrimSpace(cfg.InstanceID); cfg.InstanceID == "" {
		cfg.InstanceID = defaultInstanceID()
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	return &cfg, nil
}
