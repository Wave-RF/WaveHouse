package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Each layer's implementation is chosen here, once, at boot: `<layer>.backend`
// names it, and the default is today's in-process one. Settings for one
// backend go in `<layer>.<backend>`, a sub-block read only when that backend
// is selected. Adding a backend is its constant in the layer's list, a case
// in the layer's validate for its sub-block, and a case in the layer's
// wire function in internal/app — nothing else in Validate changes.

// MQBackend names the message queue implementation.
type MQBackend string

// MQEmbedded is the NATS JetStream server inside this process, under
// <data_dir>/nats.
const MQEmbedded MQBackend = "embedded"

// MQNATS is a NATS JetStream cluster the operator runs, holding the streams
// and durables deployments/nats describes; every process naming it shares
// one queue. Its settings are the mq.nats block.
const MQNATS MQBackend = "nats"

var mqBackends = []MQBackend{MQEmbedded, MQNATS}

// MQ selects the message queue and tunes the ingest worker's consumer of it,
// the same on either backend. The per-tenant byte budget, mq.max_bytes_gb,
// is a settings-directory key, not this block's; so are the worker's batch
// triggers (ingest.*), which a tenant's row width decides.
type MQ struct {
	Backend MQBackend `yaml:"backend" env:"WH_MQ_BACKEND"`
	// AckWait is the redelivery timeout: a row the worker has not acked
	// within it is delivered again. It must cover a batch's wait and its one
	// INSERT (each tenant's ingest.max_batch_wait_ms plus
	// clickhouse.insert_timeout, which must stay under it less a tenth of
	// it, at most 5s, and the 5s a replay history write may take, checked
	// when the tenant's settings are adopted), or
	// rows still being inserted are redelivered and inserted twice. A flush
	// that runs more INSERTs, or waited behind its table's previous one,
	// stops that margin ahead of it (internal/ingest).
	AckWait time.Duration `yaml:"ack_wait" env:"WH_MQ_ACK_WAIT"`
	// MaxAckPending caps the rows delivered and not yet acked: per tenant
	// queue on the embedded broker, where delivery from the queue pauses at
	// it; under nats it is the rows an ingest process holds, shared out over
	// its shards, whose durables have no cap of their own. The worker holds
	// every delivered row until its batch is acked, so this bounds its
	// memory.
	MaxAckPending int `yaml:"max_ack_pending" env:"WH_MQ_MAX_ACK_PENDING"`
	// Prefetch is how many rows the worker's consumer fetches ahead of the
	// batches, split across the units it consumes; at most MaxAckPending.
	Prefetch int `yaml:"prefetch" env:"WH_MQ_PREFETCH"`
	// NATS is read only when Backend is nats.
	NATS MQNATSConfig `yaml:"nats"`
}

func (m MQ) validate() error {
	if err := checkBackend("mq.backend", "WH_MQ_BACKEND", m.Backend, mqBackends); err != nil {
		return err
	}
	if m.AckWait <= 0 {
		return fmt.Errorf("mq.ack_wait (WH_MQ_ACK_WAIT) must be > 0, got %s", m.AckWait)
	}
	if m.Prefetch < 1 {
		return fmt.Errorf("mq.prefetch (WH_MQ_PREFETCH) must be at least 1, got %d", m.Prefetch)
	}
	if m.MaxAckPending < m.Prefetch {
		return fmt.Errorf("mq.max_ack_pending (WH_MQ_MAX_ACK_PENDING) must be at least mq.prefetch (%d), got %d", m.Prefetch, m.MaxAckPending)
	}
	if m.Backend == MQNATS {
		return m.NATS.validate()
	}
	return nil
}

// CacheBackend names the query-result cache implementation.
type CacheBackend string

const (
	// CacheLocal is the in-process Ristretto cache, sized by
	// cache.l1_max_cost.
	CacheLocal CacheBackend = "local"
	// CacheRedis is one Redis-compatible server shared by every process,
	// configured by cache.redis.
	CacheRedis CacheBackend = "redis"
)

var cacheBackends = []CacheBackend{CacheLocal, CacheRedis}

// Cache selects and sizes the query-result cache. The time-range bucket
// structured queries normalize to is a settings-directory key
// (query.timestamp_bucket_seconds) — query shaping, not process memory.
type Cache struct {
	Backend   CacheBackend     `yaml:"backend" env:"WH_CACHE_BACKEND"`
	L1MaxCost int64            `yaml:"l1_max_cost" env:"WH_CACHE_L1_MAX_COST"`
	Redis     CacheRedisConfig `yaml:"redis"`
}

func (c Cache) validate() error {
	if err := checkBackend("cache.backend", "WH_CACHE_BACKEND", c.Backend, cacheBackends); err != nil {
		return err
	}
	if c.Backend == CacheRedis {
		return c.Redis.validate()
	}
	return nil
}

// DedupeBackend names where ingest dedupe keeps the ids it has seen.
type DedupeBackend string

const (
	// DedupePebble is the Pebble instance inside this process, under
	// <data_dir>/pebble, opened while any tenant has dedupe on. Seen ids are
	// per process.
	DedupePebble DedupeBackend = "pebble"
	// DedupeDynamoDB is a DynamoDB table per dedupe shard, which every tenant
	// and every process share, configured by dedupe.dynamodb.
	DedupeDynamoDB DedupeBackend = "dynamodb"
)

var dedupeBackends = []DedupeBackend{DedupePebble, DedupeDynamoDB}

// Dedupe selects the dedupe store. Whether a tenant dedupes, on which field,
// and for how long are settings-directory keys, not this block's.
type Dedupe struct {
	Backend DedupeBackend `yaml:"backend" env:"WH_DEDUPE_BACKEND"`
	// Lease is how long a claimed id stays pending while its record is
	// published; a claim its request never settles lapses after it.
	Lease time.Duration `yaml:"lease" env:"WH_DEDUPE_LEASE"`
	// ReserveConcurrency bounds the parallel calls one Reserve, Commit or
	// Release makes to a remote backend, and sizes its idle connection pool
	// to match. Pebble ignores it.
	ReserveConcurrency int `yaml:"reserve_concurrency" env:"WH_DEDUPE_RESERVE_CONCURRENCY"`
	// Shards is how many dedupe shards there are. A tenant's table belongs
	// to one, records are deduped a shard at a time and in order, and the
	// dynamodb backend keeps a table per shard, so a slow table holds back
	// its own shard alone. Every process must agree on it.
	Shards   int                  `yaml:"shards" env:"WH_DEDUPE_SHARDS"`
	DynamoDB DedupeDynamoDBConfig `yaml:"dynamodb"`
}

// MaxDedupeShards bounds dedupe.shards: a table per shard under dynamodb,
// and a consumer per shard under nats.
const MaxDedupeShards = 256

// DedupeDynamoDBConfig is the dynamodb backend's block, read only when it is
// selected. Credentials are the AWS SDK's default chain (EKS Pod Identity,
// IRSA, AWS_* variables), never keys here.
type DedupeDynamoDBConfig struct {
	// Table names the tables: the one table at dedupe.shards 1, and
	// <table>-<s> for each shard s past that. WaveHouse never creates one
	// outside dynamodb-local. Required.
	Table string `yaml:"table" env:"WH_DEDUPE_DYNAMODB_TABLE"`
	// Region overrides the SDK chain's (AWS_REGION).
	Region string `yaml:"region" env:"WH_DEDUPE_DYNAMODB_REGION"`
	// Endpoint points the client at dynamodb-local.
	Endpoint    string        `yaml:"endpoint" env:"WH_DEDUPE_DYNAMODB_ENDPOINT"`
	Timeout     time.Duration `yaml:"timeout" env:"WH_DEDUPE_DYNAMODB_TIMEOUT"`
	MaxAttempts int           `yaml:"max_attempts" env:"WH_DEDUPE_DYNAMODB_MAX_ATTEMPTS"`
	RetryMode   string        `yaml:"retry_mode" env:"WH_DEDUPE_DYNAMODB_RETRY_MODE"`
	// CreateTable creates the table at boot if it is missing. Development
	// only: refused unless Endpoint is set.
	CreateTable bool `yaml:"create_table" env:"WH_DEDUPE_DYNAMODB_CREATE_TABLE"`
}

func (d Dedupe) validate() error {
	if err := checkBackend("dedupe.backend", "WH_DEDUPE_BACKEND", d.Backend, dedupeBackends); err != nil {
		return err
	}
	if d.Lease <= 0 {
		return fmt.Errorf("dedupe.lease (WH_DEDUPE_LEASE) must be > 0, got %s", d.Lease)
	}
	if d.ReserveConcurrency <= 0 {
		return fmt.Errorf("dedupe.reserve_concurrency (WH_DEDUPE_RESERVE_CONCURRENCY) must be > 0, got %d", d.ReserveConcurrency)
	}
	if d.Shards < 1 || d.Shards > MaxDedupeShards {
		return fmt.Errorf("dedupe.shards (WH_DEDUPE_SHARDS) must be 1 to %d, got %d", MaxDedupeShards, d.Shards)
	}
	if d.Backend == DedupeDynamoDB {
		return d.DynamoDB.validate()
	}
	return nil
}

func (d DedupeDynamoDBConfig) validate() error {
	switch {
	case strings.TrimSpace(d.Table) == "":
		return errors.New("dedupe.dynamodb.table (WH_DEDUPE_DYNAMODB_TABLE) is required when dedupe.backend is dynamodb")
	case d.Timeout <= 0:
		return fmt.Errorf("dedupe.dynamodb.timeout (WH_DEDUPE_DYNAMODB_TIMEOUT) must be > 0, got %s", d.Timeout)
	case d.MaxAttempts <= 0:
		return fmt.Errorf("dedupe.dynamodb.max_attempts (WH_DEDUPE_DYNAMODB_MAX_ATTEMPTS) must be > 0, got %d", d.MaxAttempts)
	case d.RetryMode != "standard" && d.RetryMode != "adaptive":
		return fmt.Errorf("dedupe.dynamodb.retry_mode (WH_DEDUPE_DYNAMODB_RETRY_MODE) %q: want standard or adaptive", d.RetryMode)
	case d.CreateTable && d.Endpoint == "":
		return errors.New("dedupe.dynamodb.create_table (WH_DEDUPE_DYNAMODB_CREATE_TABLE) is for dynamodb-local only: set dedupe.dynamodb.endpoint, or create the table with your infrastructure code")
	}
	return nil
}

// CoordBackend names where leases are held: the ingest processes' shard
// leases on a shared MQ. Nothing takes one on the embedded MQ.
type CoordBackend string

// CoordLocal holds leases in this process, which is enough while no other
// process shares its queue.
const CoordLocal CoordBackend = "local"

// CoordNATS holds leases in a KV bucket on mq.nats's connection, so every
// process on the shared queue contends for the same ones. It needs
// mq.backend=nats; its settings are the coord.nats block.
const CoordNATS CoordBackend = "nats"

var coordBackends = []CoordBackend{CoordLocal, CoordNATS}

// Coord selects the coordination layer.
type Coord struct {
	Backend CoordBackend `yaml:"backend" env:"WH_COORD_BACKEND"`
	// NATS is read only when Backend is nats.
	NATS CoordNATSConfig `yaml:"nats"`
}

func (c Coord) validate() error {
	if err := checkBackend("coord.backend", "WH_COORD_BACKEND", c.Backend, coordBackends); err != nil {
		return err
	}
	if c.Backend == CoordNATS {
		return c.NATS.validate()
	}
	return nil
}

// checkBackend refuses a backend this build has no implementation for,
// listing the ones it has. env repeats the struct tag's literal: a tag can't
// reference a constant.
func checkBackend[T ~string](key, env string, got T, valid []T) error {
	if slices.Contains(valid, got) {
		return nil
	}
	names := make([]string, len(valid))
	for i, v := range valid {
		names[i] = string(v)
	}
	return fmt.Errorf("%s (%s) %q is not a backend this build has; valid: %s", key, env, got, strings.Join(names, ", "))
}

// The ingest worker's consumer defaults, the mq part of defaults(). They
// mirror mq.DefaultAckWait, mq.DefaultMaxAckPending and mq.DefaultPrefetch,
// which config must not import; window_test.go pins the two.
const (
	defaultAckWait       = 60 * time.Second
	defaultMaxAckPending = 100_000
	defaultPrefetch      = 500
)

// embeddedDuplicateWindow is the embedded ingest stream's duplicate window,
// counted from the stored publish. It mirrors mq.EmbeddedDuplicateWindow,
// which config must not import; window_test.go pins the two.
const embeddedDuplicateWindow = 2 * time.Minute

// maxEmbeddedLease is the longest dedupe.lease the duplicate window covers —
// the largest whole second satisfying the rule below. It is informational
// only: validateBackends checks the rule itself, not this constant, since
// the rule's ceiling steps at each whole second rather than moving linearly
// with the lease.
const maxEmbeddedLease = 59 * time.Second

// ceilSecond rounds d up to the next whole second, as a DynamoDB claim's
// expiry does (epoch seconds, rounded up) — so a claim taken out just before
// the tick it is stamped with can stay live up to a second past the lease.
func ceilSecond(d time.Duration) time.Duration {
	if r := d % time.Second; r != 0 {
		d += time.Second - r
	}
	return d
}

// validateBackends checks every layer's backend and its sub-block, then the
// rules that span two layers.
func (c *Config) validateBackends() error {
	for _, check := range []func() error{c.MQ.validate, c.Cache.validate, c.Dedupe.validate, c.Coord.validate} {
		if err := check(); err != nil {
			return err
		}
	}
	// A dedupe worker that dies between publishing a record to the ingest
	// queue and committing its id leaves the claim to lapse, and the record
	// is then published again under the same idempotency key: at t0+lease at
	// the earliest, up to a second later (DynamoDB rounds a claim's expiry
	// up to the second), and within the next worker's poll of a second. That
	// must still fall inside the embedded duplicate window, with room: lease
	// + ceil(lease) + 1s <= 2m.
	if worst := c.Dedupe.Lease + ceilSecond(c.Dedupe.Lease) + time.Second; c.MQ.Backend == MQEmbedded && worst > embeddedDuplicateWindow {
		return fmt.Errorf("dedupe.lease (WH_DEDUPE_LEASE) %s is over %s with the embedded mq: lease + ceil(lease) + 1s (%s) must fit its %s duplicate window, since a record whose claim lapsed is published again no earlier than that", c.Dedupe.Lease, maxEmbeddedLease, worst, embeddedDuplicateWindow)
	}
	return nil
}

// Distributed reports whether the message queue is shared with other
// processes. The embedded one listens on no port, so while it is selected
// every process is an island: nothing else can reach its queue.
func (c *Config) Distributed() bool { return c.MQ.Backend != MQEmbedded }

// NeedsDataDir reports whether a backend this process opens keeps state
// under data_dir, and so whether boot must probe it (CheckDataDir). Only the
// dedupe role opens the dedupe stores.
func (c *Config) NeedsDataDir() bool {
	return c.MQ.Backend == MQEmbedded || (c.Has(RoleDedupe) && c.Dedupe.Backend == DedupePebble)
}

// Warnings returns what a valid configuration is still likely to get wrong,
// one line each, for boot to log at WARN. None is an error: an ignored block
// is harmless, and the shared-queue ones are correct for a single replica,
// which one process cannot tell from many.
func (c *Config) Warnings() []string {
	out := append(c.natsWarnings(), c.profilingWarnings()...)
	out = append(out, c.trustedProxyWarnings()...)
	out = append(out, c.apiWarnings()...)
	// The dedupe role's: it alone opens the dedupe stores.
	if c.Has(RoleDedupe) && c.Distributed() && c.Dedupe.Backend == DedupePebble {
		out = append(out, "dedupe.backend=pebble with a shared mq.backend dedupes per replica only: an id seen by another replica is not seen by this one")
	}
	return out
}

// apiWarnings are the api role's: a process without it opens no cache it
// reads, and a split's Deployments differ only in roles, so the API's
// warnings cover the ingest role's.
func (c *Config) apiWarnings() []string {
	if !c.Has(RoleAPI) {
		return nil
	}
	var out []string
	if c.Cache.Backend == CacheRedis && c.Cache.Redis.TLS.InsecureSkipVerify {
		out = append(out, "cache.redis.tls.insecure_skip_verify is on: the cache accepts any certificate, so whoever can intercept the connection can read and replace cached query results")
	}
	if c.Cache.Backend != CacheRedis && c.Cache.Redis.hasAddrs() {
		out = append(out, "cache.redis.addrs is set but cache.backend is "+string(c.Cache.Backend)+": the redis block is not read; set cache.backend=redis to share the cache")
	}
	if c.Distributed() && c.Cache.Backend == CacheLocal {
		out = append(out, "cache.backend=local with a shared mq.backend is correct for one replica only: an event ingested on another replica never invalidates this one's cache, so its reads stay stale until the cached entry expires")
	}
	return out
}
