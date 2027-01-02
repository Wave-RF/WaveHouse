// Package settings defines the on-disk settings directory — the JSON documents
// that hold WaveHouse's hot-reloadable configuration — and Validate, the single
// gate every consumer of that directory runs before adopting its contents.
//
// The directory holds exactly four files: roles.json (the role registry),
// policies.json (the access-control policy), pipes.json (named queries), and
// config.json (behavioral tunables migrated out of boot config) — or, nested,
// one folder per tenant, each holding those four (see Tree). Validate is
// deliberately pure — no network, no ClickHouse, no side effects — so the same
// function can gate the `wavehouse validate` CLI, boot, and a live reload.
// Table/column existence is out of scope by design: WaveHouse is
// Bring-Your-Own-Schema, and schema discovery owns what exists in ClickHouse.
//
// The package is importable from outside the module (#834): a program that
// writes settings directories checks them with ValidateFiles, over bytes,
// using the package from the same release tag as the server, and so with
// exactly the rules that server applies. It imports nothing under internal/
// and none of the server's runtime dependencies; the runtime half — the
// adopted snapshot, the reload triggers, the directory watcher — is
// internal/settings.
package settings

import (
	"time"

	"github.com/Wave-RF/WaveHouse/pkg/pipes"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// The four settings files. Any other entry in the directory is rejected — a
// typoed filename must fail loudly, not be silently ignored. The one
// exception is dot-prefixed entries (vim swap files, the `..data` machinery
// Kubernetes ConfigMap mounts publish through), which are skipped.
const (
	FileRoles    = "roles.json"
	FilePolicies = "policies.json"
	FilePipes    = "pipes.json"
	FileConfig   = "config.json"
)

// Files returns every expected file. All four must exist (an empty document
// is written as {}), so an accidental deletion reads as an error, never as
// "defaults". A function rather than a package variable because Go has no
// const slices — this keeps the set genuinely immutable.
func Files() []string {
	return []string{FileRoles, FilePolicies, FilePipes, FileConfig}
}

// Document is a fully parsed and validated settings directory.
type Document struct {
	// Roles is the role registry every role reference is checked against.
	Roles []string
	// Policy is nil when policies.json is an empty document — no policy,
	// fail closed (matching the deleted-policy semantics of the store).
	Policy *policy.Policy
	Pipes  []pipes.NamedQuery
	Config TenantConfig
}

// RolesFile is the shape of roles.json.
type RolesFile struct {
	Roles []string `json:"roles"`
}

// PipesFile is the shape of pipes.json.
type PipesFile struct {
	Pipes []pipes.NamedQuery `json:"pipes"`
}

// TenantConfig is the shape of config.json: the behavioral tunables that
// migrate out of boot config. Boot config (config.yaml/env) keeps only what
// cannot change under a running process — the implementation each layer
// runs on (`mq.backend`, `cache.backend`, `dedupe.backend`,
// `coord.backend`), resource sizing (`data_dir`, `cache.l1_max_cost`,
// `clickhouse.max_total_conns`, the ingest worker's consumer: `mq.ack_wait`,
// `mq.max_ack_pending`, `mq.prefetch`), listeners, the observability
// exporters — and the process-level secrets (`auth.operator_key`,
// `cache.redis.password`).
// A tenant's own secrets — `clickhouse.password`, `auth.jwt_secret` — live
// here with the wiring they belong to, so they reload with it (#529). Every
// block and every top-level key inside it is REQUIRED, but dedupe.retention
// (missing means "0", forever) and ingest.parse_timeout (missing means boot
// config's ingest.parse_timeout): the binary carries no other compiled
// default, so the adopted snapshot is exactly what the files say.
// Defaults live in the seed directory (see Seed) that `wavehouse
// bootstrap` writes. The fields are pointers only so Validate can tell
// "absent" from the zero value and report it by path.
type TenantConfig struct {
	ClickHouse *ClickHouseConfig `json:"clickhouse"`
	Auth       *AuthConfig       `json:"auth"`
	Dedupe     *DedupeConfig     `json:"dedupe"`
	DLQ        *DLQConfig        `json:"dlq"`
	Ingest     *IngestConfig     `json:"ingest"`
	Query      *QueryConfig      `json:"query"`
	Schema     *SchemaConfig     `json:"schema"`
	Stream     *StreamConfig     `json:"stream"`
	MQ         *MQConfig         `json:"mq"`
	CORS       *CORSConfig       `json:"cors"`
}

// ClickHouseConfig is the ClickHouse wiring, password included. A reload
// applies it unconditionally: a change to addr, database, username,
// password or tls moves the tenant to the pool of its new tuple, the pool
// sizes resize its pool, and the rest needs no new connection; reachability
// is a runtime concern (schema discovery, /readyz), never a reload one. A
// pool that cannot be opened — a certificate file that cannot be read or
// parsed, options the driver refuses, or the boot config's connection
// ceiling (`clickhouse.max_total_conns`) — is the exception: a reload
// leaves the tenant on the pool it had, or on none when it had none, and
// boot refuses over a flat settings directory or serves the tenant on no
// pool over a nested one.
type ClickHouseConfig struct {
	// Addr is the native-protocol host:port (schema discovery, /readyz, the
	// storage metrics); queries and inserts go over the HTTP interface.
	Addr *string `json:"addr"`
	// HTTPPort and HTTPScheme address the HTTP interface (structured queries,
	// pipes, ingest INSERTs and the raw-SQL proxy) on the same host as Addr.
	HTTPPort   *int    `json:"http_port"`
	HTTPScheme *string `json:"http_scheme"`
	Database   *string `json:"database"`
	Username   *string `json:"username"`
	// Password pairs with Username; may be empty (a passwordless user).
	Password *string `json:"password"`
	// QueryTimeout is the deadline in seconds (>= 1) of a call on the query
	// paths: structured queries, pipes (writes included) and the raw-SQL proxy.
	QueryTimeout *int `json:"query_timeout"`
	// InsertTimeout is the deadline in seconds (>= 1) of each INSERT the
	// ingest worker sends for the tenant's batches, row-by-row isolation
	// included; a timed-out insert is retried with backoff, unless its
	// flush cut it short ahead of the ack wait, when it goes back to the
	// queue at once. With ingest.max_batch_wait_ms it must stay under the
	// queue's redelivery timeout (boot config's `mq.ack_wait`) less a tenth
	// of it, at most 5s, and the 5s a replay history write may take, which
	// only the server can check: see internal/app.
	InsertTimeout *int `json:"insert_timeout"`
	// TLS is the TLS wiring of both hops: `enabled` switches the native
	// protocol to TLS, `http_scheme` stays the HTTP hop's switch, and the
	// material applies to whichever hop uses TLS. Paths, checked for shape
	// only — the files are read when the connection is (re)built.
	TLS *ClickHouseTLS `json:"tls"`
	// Headers are set on every HTTP-interface request (structured queries,
	// pipes, ingest INSERTs, the raw-SQL proxy) ahead of WaveHouse's own
	// credential and content-type headers, which therefore win. The native
	// protocol (discovery, /readyz) carries none.
	Headers map[string]string `json:"headers"`
	// MaxOpenConns and MaxIdleConns size the native driver's pool: each
	// >= 1, open >= idle. MaxOpenConns also caps the HTTP connections
	// structured queries and pipes hold.
	MaxOpenConns *int `json:"max_open_conns"`
	MaxIdleConns *int `json:"max_idle_conns"`
}

// ClickHouseTLS is the `clickhouse.tls` block. Every key is required, like
// the rest of config.json; cert_file and key_file go together.
type ClickHouseTLS struct {
	Enabled            *bool   `json:"enabled"`
	CAFile             *string `json:"ca_file"`
	CertFile           *string `json:"cert_file"`
	KeyFile            *string `json:"key_file"`
	InsecureSkipVerify *bool   `json:"insecure_skip_verify"`
	ServerName         *string `json:"server_name"`
}

// AuthConfig is the JWT verifier wiring, the HMAC secret included; the
// operator key is boot config (`auth.operator_key`), a credential of the
// platform, not of a tenant. A reload that changes it rebuilds the tenant's
// verifier; until a JWKS endpoint's key set has been fetched, a
// token-bearing request is refused (503) rather than verified.
type AuthConfig struct {
	// JWKSURL, when non-empty, makes JWKS the sole verifier (the HMAC
	// secret is then ignored). Must be an absolute http(s) URL.
	JWKSURL *string `json:"jwks_url"`
	// JWTSecret is the HMAC secret tokens are verified with when JWKSURL is
	// empty; with both empty no token validates, and every request is the
	// policy default_role.
	JWTSecret *string `json:"jwt_secret"`
	// Audience, when non-empty, must be in a token's aud claim, and Issuer,
	// when non-empty, must be its iss claim, under either verifier: the
	// signature says who holds the key, not which application the token was
	// minted for. A token without the claim is refused too. Empty checks
	// nothing.
	Audience *string `json:"audience"`
	Issuer   *string `json:"issuer"`
	// RoleClaim is the dot-separated claim path the role is read from.
	RoleClaim *string `json:"role_claim"`
}

// DedupeConfig tunes dedupe behavior, including the switch itself: a reload
// that flips enabled opens or closes the tenant's store on the fly
// (dedupe.Managed, one per tenant, each a share of the one embedded Pebble
// instance), so the whole block is tenant-owned.
//
// id_field and require_id are required here; retention is optional, and
// missing means "0" (forever). Every field is optional per table: a table
// override inherits whichever field it doesn't name. An empty,
// whitespace-only, or whitespace-padded id_field is rejected at every level,
// so the effective id_field can never be empty or silently unmatchable.
type DedupeConfig struct {
	Enabled   *bool   `json:"enabled"`
	IDField   *string `json:"id_field"`
	RequireID *bool   `json:"require_id"`
	// Retention is how long a committed id stays a duplicate, as a Go
	// duration ("720h"); "0", or leaving it out, keeps it forever. A change
	// applies to ids committed after it.
	Retention *string `json:"retention,omitempty"`
	// Tables holds per-table overrides keyed by ClickHouse table name (#222).
	// Names are format-checked only — existence is schema discovery's runtime
	// concern, same as policies.json table keys.
	Tables map[string]TableDedupe `json:"tables,omitempty"`
}

// TableDedupe is one table's dedupe override; it overrides only the fields it
// names.
type TableDedupe struct {
	IDField   *string `json:"id_field,omitempty"`
	RequireID *bool   `json:"require_id,omitempty"`
	Retention *string `json:"retention,omitempty"`
}

// MinDedupeRetention is the shortest finite dedupe retention: the embedded
// queue's duplicate window (mq.EmbeddedDuplicateWindow). A record is
// published under an idempotency key derived from its id, so an id re-sent
// after a shorter retention but inside the window is claimed again and then
// dropped by the queue as a copy, while the client is told it was accepted.
const MinDedupeRetention = 2 * time.Minute

// DLQConfig gates the Dead Letter Queue: whether a row ClickHouse still
// rejects after the row-by-row isolation retry is parked on the tenant's dead-letter
// queue (and its original acked) or left unacked to be redelivered
// indefinitely. The queue is opened when the tenant is first served — empty
// until something lands on it — so the switch is purely behavioral and
// resolves per table through the same override cascade as dedupe.
type DLQConfig struct {
	Enabled *bool `json:"enabled"`
	// Tables holds per-table overrides keyed by ClickHouse table name.
	Tables map[string]TableDLQ `json:"tables,omitempty"`
}

// TableDLQ is one table's DLQ override.
type TableDLQ struct {
	Enabled *bool `json:"enabled,omitempty"`
}

// IngestConfig tunes how the ingest worker batches the tenant's tables: a
// table's batch is flushed to ClickHouse once its rows' JSON reaches
// max_batch_bytes, or max_batch_wait_ms after the batch's first row,
// whichever comes first (a flush asked for while the table's previous one
// runs starts when it ends), and a reload applies to the next batch. The
// right values depend on the tenant's row width and rate, which is why they
// are the tenant's; the consumer the batches come through — the redelivery
// timeout, the rows delivered and unacked, the prefetch — is boot config
// (`mq.*`), sized once per process. ParseTimeout alone is the API's.
type IngestConfig struct {
	// MaxBatchBytes is the size at which a table's batch is flushed: the
	// sum of its rows' JSON (each envelope's `row`, one JSONCompactEachRow
	// line), an estimate of the uncompressed INSERT body. Must be >= 1. A
	// batch never holds more rows than the consumer has delivered and not
	// yet acked (boot config's `mq.max_ack_pending`), so a target above
	// that many rows of the table's typical width is only ever reached by
	// the timer.
	MaxBatchBytes *int `json:"max_batch_bytes"`
	// MaxBatchWaitMS is the time after the first row of a table's batch at
	// which the batch is flushed, in milliseconds (a flush asked for while
	// the table's previous insert is still running starts when that insert
	// ends). Must be >= 1. With the insert's own deadline
	// (clickhouse.insert_timeout) it must stay under the queue's redelivery
	// timeout (boot config's `mq.ack_wait`) less a tenth of it, at most 5s,
	// and the 5s a replay history write may take, which only the server
	// can check: see internal/app.
	MaxBatchWaitMS *int `json:"max_batch_wait_ms"`
	// RetryBackoffMax caps, in seconds (>= 1), the backoff a ClickHouse
	// that cannot take the tenant's inserts is retried under: the delay
	// doubles from a second up to it, jittered.
	RetryBackoffMax *int `json:"retry_backoff_max"`
	// ParseTimeout is the API's, not the worker's: how long, in seconds
	// (>= 1), validating one of the tenant's ingest request bodies may take.
	// Optional: absent, boot config's ingest.parse_timeout applies. It may
	// not exceed boot config's ingest.max_parse_timeout, which only the
	// server can check: see internal/app.
	ParseTimeout *int `json:"parse_timeout,omitempty"`
}

// QueryConfig holds query-shaping defaults. Server-wide *resource* limits
// (memory, rows scanned, execution time) deliberately live in ClickHouse
// itself — its settings profiles and quotas — so they apply uniformly to
// every query; this block holds the result-LIMIT default and the time-range
// normalization that drives cache hits.
type QueryConfig struct {
	// DefaultMaxRows is the result LIMIT applied to a structured query when
	// the caller and policy specify none. Must be >= 1.
	DefaultMaxRows *int `json:"default_max_rows"`
	// TimestampBucketSeconds truncates a structured query's relative time
	// range to this bucket so near-identical queries share a cache entry.
	// Must be >= 0; 0 disables bucketing.
	TimestampBucketSeconds *int `json:"timestamp_bucket_seconds"`
}

// SchemaConfig tunes ClickHouse schema discovery.
type SchemaConfig struct {
	// RefreshInterval is the auto-refresh period in seconds. Must be >= 1.
	RefreshInterval *int `json:"refresh_interval"`
}

// MaxKeepaliveBuckets caps stream.keepalive_buckets. The wheel ticks once per
// bucket per keepalive_interval, and holds a subscriber set per bucket, so the
// count is both a tenant's tick rate and the size of its ring: at the cap, a
// tenant at the 1-second minimum interval ticks a hundred times a second, and
// its ring is a hundred empty sets. A hundred buckets already spreads the
// writes to 1% of the tenant's streams per tick, past which more buckets buy
// nothing a proxy or client can tell apart.
const MaxKeepaliveBuckets = 100

// MaxSubscriberQueue caps stream.subscriber_queue. Each GET /v1/stream
// connection allocates its queue as it opens, about 40 bytes a slot, and a
// client that falls behind holds up to that many event frames until it reads
// them, so the cap bounds what one connection can make the process allocate.
// A client that far behind is better served by a reconnect with ?since=,
// which replays from the gap window, than by a deeper queue.
const MaxSubscriberQueue = 10_000

// StreamConfig tunes GET /v1/stream: the tenant's SSE keepalive wheel, how
// long the queue keeps a written row for its gap-fill, and each
// connection's outbound queue. Keepalives are set to the proxy in front of
// the tenant's streams, the gap window is its replay budget and the queue is
// how far a slow client may fall behind before frames are dropped, all of
// which change while the server runs.
type StreamConfig struct {
	// KeepaliveInterval is the effective per-connection keepalive period in
	// seconds — the longest a quiet stream goes unwritten before a ":"
	// comment. Must be >= 1. A reload rebuilds the wheel in place; live
	// connections keep streaming.
	KeepaliveInterval *int `json:"keepalive_interval"`
	// KeepaliveBuckets spreads the keepalive writes across the interval so
	// each tick nudges ~1/N of live streams. Must be in 1-MaxKeepaliveBuckets.
	KeepaliveBuckets *int `json:"keepalive_buckets"`
	// GapWindowMinutes is how many minutes a row stays replayable for SSE
	// gap-fill (Last-Event-ID replay) once the ingest worker has written it;
	// a row still waiting to be written is replayable whatever its age. Must
	// be >= 0. On the embedded queue it is the age limit of the tenant's
	// replay history: 0 keeps no written row, and a reload applies it to the
	// rows already kept, a shorter window expiring the older ones at once.
	// Under mq.backend: nats the history stream's max_age, the operator's,
	// decides for every tenant, and this value is only checked against it.
	GapWindowMinutes *int `json:"gap_window_minutes"`
	// SubscriberQueue is each connection's outbound queue, in frames: how
	// many event frames may wait for a slow client before the ones that do
	// not fit are dropped. Must be in 1-MaxSubscriberQueue. Applies to
	// connections opened after a reload.
	SubscriberQueue *int `json:"subscriber_queue"`
}

// MQConfig sizes the tenant's message queue on disk.
type MQConfig struct {
	// MaxBytesGB caps the tenant's ingest queue on the embedded queue, the
	// rows not yet written (its dead-letter queue and its replay history get
	// a tenth of it each, on top). Under mq.backend: nats it is recorded and
	// enforces nothing: the streams' limits are the operator's, and a reload
	// changes none. Must be >= 1. A reload updates the live queues in place:
	// growing takes effect immediately; shrinking below what is currently
	// queued makes the ingest queue refuse new publishes (DiscardNew → 503
	// backpressure) until the worker has written it back under the limit —
	// nothing already queued is dropped — and a dead-letter queue holding
	// more than a tenth of the new budget keeps what it holds rather than
	// dropping its oldest rows. The replay history drops its oldest rows to
	// fit, which are in ClickHouse.
	MaxBytesGB *int `json:"max_bytes_gb"`
}

// CORSConfig carries the per-request CORS allowlist. ["*"] allows any
// browser origin; see corsMiddleware in internal/api for why that is safe
// for a Bearer-token API.
type CORSConfig struct {
	AllowedOrigins []string `json:"allowed_origins"`
}
