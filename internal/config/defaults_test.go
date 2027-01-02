package config

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// zeroCase is one key whose default is not its zero value (#631's table).
type zeroCase struct {
	key     string // dotted YAML path
	env     string
	zero    any    // the zero value, as written to YAML and as Load must return it
	def     any    // defaults() value, returned when the key is absent
	envVal  string // a non-default, non-zero value set through env
	fromEnv any    // envVal as Load must return it
	get     func(*Config) any
}

// Keys whose zero Validate refuses are in refusedZeros instead.
var zeroCases = []zeroCase{
	{"otel.traces.enabled", "WH_OTEL_TRACES_ENABLED", false, true, "false", false, func(c *Config) any { return c.OTel.Traces.Enabled }},
	{"otel.metrics.enabled", "WH_OTEL_METRICS_ENABLED", false, true, "false", false, func(c *Config) any { return c.OTel.Metrics.Enabled }},
	{"otel.logs.enabled", "WH_OTEL_LOGS_ENABLED", false, true, "false", false, func(c *Config) any { return c.OTel.Logs.Enabled }},
	{"otel.traces.sample_rate", "WH_OTEL_TRACES_SAMPLE_RATE", 0.0, 1.0, "0.25", 0.25, func(c *Config) any { return c.OTel.Traces.SampleRate }},
	{"otel.logs.sample_rate", "WH_OTEL_LOGS_SAMPLE_RATE", 0.0, 1.0, "0.25", 0.25, func(c *Config) any { return c.OTel.Logs.SampleRate }},
	{"server.shutdown_timeout", "WH_SERVER_SHUTDOWN_TIMEOUT", 0, 10, "3", 3, func(c *Config) any { return c.Server.ShutdownTimeout }},
	{"cache.l1_max_cost", "WH_CACHE_L1_MAX_COST", int64(0), int64(64 << 20), "1024", int64(1024), func(c *Config) any { return c.Cache.L1MaxCost }},
	{"prometheus.path", "WH_PROMETHEUS_PATH", "", "/metrics", "/prom", "/prom", func(c *Config) any { return c.Prometheus.Path }},
	{"profiling.addr", "WH_PROFILING_ADDR", "", "127.0.0.1:6060", "127.0.0.1:7070", "127.0.0.1:7070", func(c *Config) any { return c.Profiling.Addr }},
	{"prometheus.per_table_metrics", "WH_METRICS_PER_TABLE", false, true, "false", false, func(c *Config) any { return c.Prometheus.PerTableMetrics }},
	{"prometheus.per_tenant_metrics", "WH_METRICS_PER_TENANT", false, true, "false", false, func(c *Config) any { return c.Prometheus.PerTenantMetrics }},
	{"data_dir", "WH_DATA_DIR", "", "./data", "/var/lib/wh", "/var/lib/wh", func(c *Config) any { return c.DataDir }},
	{"clickhouse.chtypes_autofetch", "WH_CHTYPES_AUTOFETCH", false, true, "false", false, func(c *Config) any { return c.ClickHouse.ChtypesAutofetch }},
	// The cache.redis block is validated only under backend=redis, so under
	// the default backend its zeros load as written.
	{"cache.redis.mode", "WH_CACHE_REDIS_MODE", "", RedisStandalone, RedisCluster, RedisCluster, func(c *Config) any { return c.Cache.Redis.Mode }},
	{"cache.redis.key_prefix", "WH_CACHE_REDIS_KEY_PREFIX", "", "wh", "staging", "staging", func(c *Config) any { return c.Cache.Redis.KeyPrefix }},
	{"cache.redis.timeout", "WH_CACHE_REDIS_TIMEOUT", time.Duration(0), 100 * time.Millisecond, "250ms", 250 * time.Millisecond, func(c *Config) any { return c.Cache.Redis.Timeout }},
	{"cache.redis.dial_timeout", "WH_CACHE_REDIS_DIAL_TIMEOUT", time.Duration(0), time.Second, "500ms", 500 * time.Millisecond, func(c *Config) any { return c.Cache.Redis.DialTimeout }},
	{"cache.redis.max_value_bytes", "WH_CACHE_REDIS_MAX_VALUE_BYTES", 0, 1 << 20, "2048", 2048, func(c *Config) any { return c.Cache.Redis.MaxValueBytes }},
	{"cache.redis.compress_min_bytes", "WH_CACHE_REDIS_COMPRESS_MIN_BYTES", 0, 1 << 10, "2048", 2048, func(c *Config) any { return c.Cache.Redis.CompressMinBytes }},
	{"cache.redis.version_ttl", "WH_CACHE_REDIS_VERSION_TTL", time.Duration(0), 168 * time.Hour, "1h", time.Hour, func(c *Config) any { return c.Cache.Redis.VersionTTL }},
	// So is the mq.nats block, validated only under backend=nats.
	{"mq.nats.subject_prefix", "WH_MQ_NATS_SUBJECT_PREFIX", "", "wh", "acme", "acme", func(c *Config) any { return c.MQ.NATS.SubjectPrefix }},
	{"mq.nats.partitions", "WH_MQ_NATS_PARTITIONS", 0, 1, "4", 4, func(c *Config) any { return c.MQ.NATS.Partitions }},
	{"mq.nats.shards", "WH_MQ_NATS_SHARDS", 0, 32, "8", 8, func(c *Config) any { return c.MQ.NATS.Shards }},
	{"mq.nats.ingest_consumer", "WH_MQ_NATS_INGEST_CONSUMER", "", "wh-ingest", "ingest", "ingest", func(c *Config) any { return c.MQ.NATS.IngestConsumer }},
	{"mq.nats.dedupe_consumer", "WH_MQ_NATS_DEDUPE_CONSUMER", "", "wh-dedupe", "dedupe", "dedupe", func(c *Config) any { return c.MQ.NATS.DedupeConsumer }},
	{"mq.nats.connect_timeout", "WH_MQ_NATS_CONNECT_TIMEOUT", time.Duration(0), 5 * time.Second, "2s", 2 * time.Second, func(c *Config) any { return c.MQ.NATS.ConnectTimeout }},
	{"mq.nats.publish_timeout", "WH_MQ_NATS_PUBLISH_TIMEOUT", time.Duration(0), 5 * time.Second, "2s", 2 * time.Second, func(c *Config) any { return c.MQ.NATS.PublishTimeout }},
	{"mq.nats.topology_wait", "WH_MQ_NATS_TOPOLOGY_WAIT", time.Duration(0), time.Minute, "2s", 2 * time.Second, func(c *Config) any { return c.MQ.NATS.TopologyWait }},
}

// refusedZeros are the non-zero defaults whose zero Validate refuses: written
// in the file, the zero must reach Validate rather than become the default.
// also holds the keys a sub-block's zero needs to be read at all.
var refusedZeros = []struct {
	key  string
	zero any
	err  string
	also map[string]any
}{
	{"server.port", 0, "server.port 0 out of range", nil},
	{"mq.backend", "", `mq.backend (WH_MQ_BACKEND) ""`, nil},
	{"cache.backend", "", `cache.backend (WH_CACHE_BACKEND) ""`, nil},
	{"dedupe.backend", "", `dedupe.backend (WH_DEDUPE_BACKEND) ""`, nil},
	{"coord.backend", "", `coord.backend (WH_COORD_BACKEND) ""`, nil},
	{"roles", []string{}, "roles (WH_ROLES) is empty", nil},
	{"mq.ack_wait", "0s", "mq.ack_wait (WH_MQ_ACK_WAIT) must be > 0", nil},
	{"mq.max_ack_pending", 0, "mq.max_ack_pending (WH_MQ_MAX_ACK_PENDING) must be at least mq.prefetch (500), got 0", nil},
	{"mq.prefetch", 0, "mq.prefetch (WH_MQ_PREFETCH) must be at least 1", nil},
	{"ingest.parse_timeout", "0s", "ingest.parse_timeout (WH_INGEST_PARSE_TIMEOUT) must be > 0", nil},
	{"ingest.max_parse_timeout", "0s", "ingest.max_parse_timeout (WH_INGEST_MAX_PARSE_TIMEOUT) must be > 0", nil},
	{"dedupe.lease", "0s", "dedupe.lease (WH_DEDUPE_LEASE) must be > 0", nil},
	{"dedupe.reserve_concurrency", 0, "dedupe.reserve_concurrency (WH_DEDUPE_RESERVE_CONCURRENCY) must be > 0", nil},
	{"dedupe.shards", 0, "dedupe.shards (WH_DEDUPE_SHARDS) must be 1 to 256", nil},
	{"dedupe.dynamodb.timeout", "0s", "dedupe.dynamodb.timeout (WH_DEDUPE_DYNAMODB_TIMEOUT) must be > 0", dynamoSelected},
	{"dedupe.dynamodb.max_attempts", 0, "dedupe.dynamodb.max_attempts (WH_DEDUPE_DYNAMODB_MAX_ATTEMPTS) must be > 0", dynamoSelected},
	{"dedupe.dynamodb.retry_mode", "", `dedupe.dynamodb.retry_mode (WH_DEDUPE_DYNAMODB_RETRY_MODE) ""`, dynamoSelected},
}

// dynamoSelected is what the dedupe.dynamodb block needs to be read.
var dynamoSelected = map[string]any{"dedupe.backend": "dynamodb", "dedupe.dynamodb.table": "t"}

// yamlAt renders a file setting key to value, and each dotted key of also to
// its value, plus otel.enabled: true so the test can tell the file was read.
func yamlAt(t *testing.T, key string, value any, also ...map[string]any) string {
	t.Helper()
	tree := map[string]any{"otel": map[string]any{"enabled": true}}
	set := func(key string, value any) {
		node := tree
		parts := strings.Split(key, ".")
		for _, p := range parts[:len(parts)-1] {
			sub, ok := node[p].(map[string]any)
			if !ok {
				sub = map[string]any{}
				node[p] = sub
			}
			node = sub
		}
		node[parts[len(parts)-1]] = value
	}
	for _, m := range also {
		for k, v := range m {
			set(k, v)
		}
	}
	set(key, value)
	out, err := yaml.Marshal(tree)
	require.NoError(t, err)
	return string(out)
}

func writeYAML(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// TestLoad_YAMLZeroIsKept is the #631 regression: an explicit false/0/"" in
// the file must survive Load. It fails if defaults are re-applied after the
// decode — by an env-default tag or by any fill-the-zero-fields pass.
func TestLoad_YAMLZeroIsKept(t *testing.T) {
	t.Parallel()
	for _, tc := range zeroCases {
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			cfg, err := Load(writeYAML(t, yamlAt(t, tc.key, tc.zero)))
			require.NoError(t, err)
			assert.Equal(t, tc.zero, tc.get(cfg))
			assert.True(t, cfg.OTel.Enabled, "the file was read")
		})
	}
}

// The issue's repro file, loaded whole: every zero it sets comes back as set.
func TestLoad_IssueReproFile(t *testing.T) {
	t.Parallel()
	cfg, err := Load(writeYAML(t, `
settings:
  dir: ./settings
otel:
  enabled: true
  traces:  { enabled: false, sample_rate: 0 }
  metrics: { enabled: false }
  logs:    { enabled: false, sample_rate: 0 }
cache:
  l1_max_cost: 0
server:
  shutdown_timeout: 0
prometheus:
  path: ""
data_dir: ""
`))
	require.NoError(t, err)
	assert.True(t, cfg.OTel.Enabled)
	assert.False(t, cfg.OTel.Traces.Enabled)
	assert.Zero(t, cfg.OTel.Traces.SampleRate)
	assert.False(t, cfg.OTel.Metrics.Enabled)
	assert.False(t, cfg.OTel.Logs.Enabled)
	assert.Zero(t, cfg.OTel.Logs.SampleRate)
	assert.Zero(t, cfg.Cache.L1MaxCost)
	assert.Zero(t, cfg.Server.ShutdownTimeout)
	assert.Empty(t, cfg.Prometheus.Path)
	assert.Empty(t, cfg.DataDir)
	assert.Equal(t, 8080, cfg.Server.Port, "a key the file leaves out still gets its default")
}

func TestLoad_YAMLZeroIsRefused(t *testing.T) {
	t.Parallel()
	for _, tc := range refusedZeros {
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			_, err := Load(writeYAML(t, yamlAt(t, tc.key, tc.zero, tc.also)))
			require.ErrorContains(t, err, tc.err, "the zero reaches Validate instead of becoming the default")
		})
	}
}

// A file that exists but leaves a key out gets the default, like no file.
func TestLoad_AbsentKeyGetsDefault(t *testing.T) {
	t.Parallel()
	for _, tc := range zeroCases {
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			cfg, err := Load(writeYAML(t, "server:\n  port: 9090\n"))
			require.NoError(t, err)
			assert.Equal(t, tc.def, tc.get(cfg))
			assert.Equal(t, 9090, cfg.Server.Port)
		})
	}
}

// Precedence env > YAML > default, both ways round: env sets a value over a
// YAML zero, and a zero over the default with no file key. Not parallel:
// t.Setenv.
func TestLoad_EnvWinsOverYAMLZeroAndDefault(t *testing.T) {
	for _, tc := range zeroCases {
		t.Run(tc.key+"/over yaml zero", func(t *testing.T) {
			t.Setenv(tc.env, tc.envVal)
			cfg, err := Load(writeYAML(t, yamlAt(t, tc.key, tc.zero)))
			require.NoError(t, err)
			assert.Equal(t, tc.fromEnv, tc.get(cfg))
		})
		t.Run(tc.key+"/zero over yaml value", func(t *testing.T) {
			t.Setenv(tc.env, fmt.Sprint(tc.zero))
			cfg, err := Load(writeYAML(t, yamlAt(t, tc.key, tc.fromEnv)))
			require.NoError(t, err)
			assert.Equal(t, tc.zero, tc.get(cfg))
		})
		t.Run(tc.key+"/zero over default, no file", func(t *testing.T) {
			t.Setenv(tc.env, fmt.Sprint(tc.zero))
			cfg, err := Load(filepath.Join(t.TempDir(), "absent.yaml"))
			require.NoError(t, err)
			assert.Equal(t, tc.zero, tc.get(cfg))
		})
	}
}

// Every non-zero default must be in zeroCases, so a new one gets the
// regression coverage above rather than silently skipping it.
func TestZeroCases_CoverEveryNonZeroDefault(t *testing.T) {
	t.Parallel()
	covered := map[string]bool{}
	for _, tc := range zeroCases {
		covered[tc.key] = true
	}
	for _, tc := range refusedZeros {
		covered[tc.key] = true
	}
	for _, f := range configFields(t) {
		if !f.def.IsZero() {
			assert.True(t, covered[f.key], "%s has a non-zero default but no zeroCases entry", f.key)
		}
	}
}

// cleanenv's env-default is applied after the YAML decode, to any field still
// zero, which is the #631 bug. Defaults belong in defaults().
func TestConfig_NoEnvDefaultTags(t *testing.T) {
	t.Parallel()
	for _, f := range configFields(t) {
		_, has := f.tag.Lookup("env-default")
		assert.False(t, has, "%s: move its env-default into defaults()", f.key)
	}
}

type configField struct {
	key string
	tag reflect.StructTag
	def reflect.Value
}

// configFields walks defaults() and returns every leaf with its dotted YAML
// path — the same tree rejectUnknownKeys walks.
func configFields(t *testing.T) []configField {
	t.Helper()
	var out []configField
	var walk func(prefix string, v reflect.Value)
	walk = func(prefix string, v reflect.Value) {
		for i := range v.NumField() {
			f := v.Type().Field(i)
			key := strings.Split(f.Tag.Get("yaml"), ",")[0]
			if prefix != "" {
				key = prefix + "." + key
			}
			if f.Type.Kind() == reflect.Struct {
				walk(key, v.Field(i))
				continue
			}
			out = append(out, configField{key: key, tag: f.Tag, def: v.Field(i)})
		}
	}
	walk("", reflect.ValueOf(defaults()))
	require.NotEmpty(t, out)
	return out
}

// TestDocs_DefaultsMatchCode ties configuration.mdx's reference tables to
// defaults() and the env tags: every field has exactly one row, the row names
// its env var, and the documented default parses to the value in code.
func TestDocs_DefaultsMatchCode(t *testing.T) {
	t.Parallel()
	doc, err := os.ReadFile("../../docs/src/content/docs/configuration.mdx")
	require.NoError(t, err)
	type row struct{ env, def string }
	rows := map[string][]row{}
	re := regexp.MustCompile("(?m)^\\| `([a-z0-9_.]+)` \\| `(WH_[A-Z0-9_]+)` \\| ([^|]+?) \\|")
	for _, m := range re.FindAllStringSubmatch(string(doc), -1) {
		rows[m[1]] = append(rows[m[1]], row{m[2], m[3]})
	}
	fields := configFields(t)
	keys := map[string]bool{}
	for _, f := range fields {
		keys[f.key] = true
		got := rows[f.key]
		if !assert.Len(t, got, 1, "%s: want exactly one row in configuration.mdx", f.key) {
			continue
		}
		assert.Equal(t, f.tag.Get("env"), got[0].env, "%s: env var", f.key)
		assert.Equal(t, f.def.Interface(), parseDocDefault(t, f.key, got[0].def, f.def.Interface()), "%s: documented default", f.key)
	}
	for k := range rows {
		assert.True(t, keys[k], "configuration.mdx documents %s, which the Config struct does not declare", k)
	}
}

// parseDocDefault reads a table cell as the type of like; a named string
// type (a backend name) converts to that type, and a slice of one splits on
// commas.
func parseDocDefault(t *testing.T, key, cell string, like any) any {
	t.Helper()
	cell = strings.TrimSpace(cell)
	// *(empty)*, *(none)*, *(required)*, and a default derived at boot
	// (`<prefix>_coord`) all read as the field's zero.
	if strings.HasPrefix(cell, "*(") && strings.HasSuffix(cell, ")*") || strings.Contains(cell, "<") {
		cell = ""
	} else {
		cell = strings.Trim(cell, "`")
	}
	var (
		v   any
		err error
	)
	switch like.(type) {
	case string:
		v = cell
	case bool:
		v, err = strconv.ParseBool(cell)
	case int:
		v, err = strconv.Atoi(cell)
	case int64:
		v, err = strconv.ParseInt(cell, 10, 64)
	case float64:
		v, err = strconv.ParseFloat(cell, 64)
	case time.Duration:
		v, err = time.ParseDuration(cell)
	default:
		rt := reflect.TypeOf(like)
		switch {
		case rt.Kind() == reflect.String:
			v = reflect.ValueOf(cell).Convert(rt).Interface()
		case rt.Kind() == reflect.Slice && rt.Elem().Kind() == reflect.String && cell == "":
			v = reflect.Zero(rt).Interface() // cache.redis.addrs: nil
		case rt.Kind() == reflect.Slice && rt.Elem().Kind() == reflect.String: // roles: a comma-separated cell
			parts := strings.Split(cell, ",")
			sv := reflect.MakeSlice(rt, len(parts), len(parts))
			for i, p := range parts {
				sv.Index(i).Set(reflect.ValueOf(p).Convert(rt.Elem()))
			}
			v = sv.Interface()
		default:
			t.Fatalf("%s: no doc parser for %T", key, like)
		}
	}
	require.NoError(t, err, "%s: documented default %q", key, cell)
	return v
}
