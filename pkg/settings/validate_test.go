package settings

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeDir materializes a settings directory from name → content.
func writeDir(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	}
	return dir
}

// validFiles is a complete, correct directory; tests override single entries.
func validFiles() map[string]string {
	return map[string]string{
		FileRoles:    `{"roles": ["public", "analyst", "admin"]}`,
		FilePolicies: `{"default_role": "public", "tables": {"clicks": {"analyst": {"select": {"max_rows": 100}}}}}`,
		FilePipes:    `{"pipes": [{"name": "top_clicks", "sql": "SELECT 1", "allowed_roles": ["analyst"], "parameters": [{"name": "limit", "type": "number"}]}]}`,
		FileConfig:   configJSON(`{"dedupe": {"tables": {"clicks": {"id_field": "click_id"}}}}`),
	}
}

// configJSON returns the seed config.json with patch merged over it, one
// level deep (a patched block's keys replace the seed's, the rest of the
// block is kept). Every key but dedupe.retention and ingest.parse_timeout is
// required, so tests that care about one key build a complete document from
// the seed rather than repeating all of them.
func configJSON(patch string) string {
	seed, err := Seed()
	if err != nil {
		panic(err)
	}
	var base, over map[string]map[string]json.RawMessage
	if err := json.Unmarshal(seed[FileConfig], &base); err != nil {
		panic(err)
	}
	if err := json.Unmarshal([]byte(patch), &over); err != nil {
		panic(err)
	}
	for block, keys := range over {
		if base[block] == nil {
			base[block] = map[string]json.RawMessage{}
		}
		for k, v := range keys {
			base[block][k] = v
		}
	}
	out, err := json.Marshal(base)
	if err != nil {
		panic(err)
	}
	return string(out)
}

// validateBoth is ValidateDir over files written to a directory, checked
// against ValidateFiles over the same bytes: every fixture in this file pins
// the two to the same findings and the same document, which is what lets a
// writer trust the in-memory pass. It returns ValidateDir's result.
func validateBoth(t *testing.T, files map[string]string) (*Document, []Finding) {
	t.Helper()
	doc, findings := ValidateDir(writeDir(t, files))
	bytesByName := make(map[string][]byte, len(files))
	for name, content := range files {
		bytesByName[name] = []byte(content)
	}
	memDoc, memFindings := ValidateFiles(bytesByName)
	assert.Equal(t, findings, memFindings, "ValidateFiles must report what ValidateDir does")
	assert.Equal(t, doc, memDoc, "ValidateFiles must return the document ValidateDir does")
	return doc, findings
}

func findingStrings(findings []Finding) string {
	parts := make([]string, len(findings))
	for i, f := range findings {
		parts[i] = f.String()
	}
	return strings.Join(parts, "\n")
}

func TestValidate_ValidDirectory(t *testing.T) {
	t.Parallel()
	doc, findings := validateBoth(t, validFiles())

	require.Empty(t, findings, "a fully valid directory must produce no findings")
	require.NotNil(t, doc)
	assert.Equal(t, []string{"public", "analyst", "admin"}, doc.Roles)
	require.NotNil(t, doc.Policy)
	assert.Equal(t, "public", doc.Policy.DefaultRole)
	require.Len(t, doc.Pipes, 1)
	assert.Equal(t, "top_clicks", doc.Pipes[0].Name)
	require.NotNil(t, doc.Config.Dedupe)
	assert.Equal(t, "event_id", *doc.Config.Dedupe.IDField)
	require.Contains(t, doc.Config.Dedupe.Tables, "clicks")
	assert.Equal(t, "click_id", *doc.Config.Dedupe.Tables["clicks"].IDField)
	assert.Nil(t, doc.Config.Dedupe.Tables["clicks"].RequireID, "unset override field stays nil (inherit)")
	require.NotNil(t, doc.Config.Schema)
	assert.Equal(t, 60, *doc.Config.Schema.RefreshInterval)
}

// ingest.parse_timeout is optional: absent, the document holds nil, which
// the server reads as boot config's ingest.parse_timeout.
func TestValidate_IngestParseTimeoutIsOptional(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		patch string
		want  *int
	}{
		{"absent", `{}`, nil},
		{"above the boot default", `{"ingest": {"parse_timeout": 60}}`, new(60)},
		{"the least", `{"ingest": {"parse_timeout": 1}}`, new(1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[FileConfig] = configJSON(tt.patch)
			doc, findings := validateBoth(t, files)
			require.Empty(t, findings)
			require.NotNil(t, doc)
			assert.Equal(t, tt.want, doc.Config.Ingest.ParseTimeout)
		})
	}
}

func TestValidate_EmptyDocuments(t *testing.T) {
	t.Parallel()
	doc, findings := validateBoth(t, map[string]string{
		FileRoles: `{}`, FilePolicies: `{}`, FilePipes: `{}`, FileConfig: configJSON(`{}`),
	})

	// Valid — but not silent: the one finding is the no-policy lockout warning,
	// so the total deny announces itself at validation time, not per-403.
	require.NotNil(t, doc)
	assert.False(t, HasErrors(findings))
	require.Len(t, findings, 1)
	assert.Contains(t, findingStrings(findings), "every request will be denied")
	assert.Nil(t, doc.Policy, "an empty policies.json means no policy (fail closed)")
	assert.Empty(t, doc.Roles)
	assert.Empty(t, doc.Pipes)
}

func TestValidate_DirectoryProblems(t *testing.T) {
	t.Parallel()

	t.Run("missing directory", func(t *testing.T) {
		t.Parallel()
		doc, findings := ValidateDir(filepath.Join(t.TempDir(), "nope"))
		assert.Nil(t, doc)
		require.True(t, HasErrors(findings))
		assert.Contains(t, findingStrings(findings), "does not exist")
	})

	t.Run("path is a file", func(t *testing.T) {
		t.Parallel()
		f := filepath.Join(t.TempDir(), "file")
		require.NoError(t, os.WriteFile(f, []byte("x"), 0o600))
		doc, findings := ValidateDir(f)
		assert.Nil(t, doc)
		assert.Contains(t, findingStrings(findings), "not a directory")
	})

	t.Run("missing file", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		delete(files, FileConfig)
		doc, findings := validateBoth(t, files)
		assert.Nil(t, doc)
		assert.Contains(t, findingStrings(findings), "config.json: missing")
	})

	t.Run("unexpected file", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files["polices.json"] = `{}` // the canonical typo
		files["notes.txt"] = "scratch"
		doc, findings := validateBoth(t, files)
		assert.Nil(t, doc)
		out := findingStrings(findings)
		assert.Contains(t, out, "polices.json: unexpected file")
		assert.Contains(t, out, "notes.txt: unexpected file")
	})

	t.Run("unexpected directory", func(t *testing.T) {
		t.Parallel()
		dir := writeDir(t, validFiles())
		require.NoError(t, os.Mkdir(filepath.Join(dir, "backup"), 0o700))
		doc, findings := ValidateDir(dir)
		assert.Nil(t, doc)
		assert.Contains(t, findingStrings(findings), "backup: unexpected directory")
	})

	t.Run("settings file is a directory", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		delete(files, FileRoles)
		dir := writeDir(t, files)
		require.NoError(t, os.Mkdir(filepath.Join(dir, FileRoles), 0o700))
		doc, findings := ValidateDir(dir)
		assert.Nil(t, doc)
		out := findingStrings(findings)
		assert.Contains(t, out, "roles.json: is a directory")
		assert.NotContains(t, out, "missing", "one problem, one finding")
	})

	t.Run("unreadable file", func(t *testing.T) {
		t.Parallel()
		if os.Geteuid() == 0 {
			t.Skip("root ignores file permission bits")
		}
		dir := writeDir(t, validFiles())
		require.NoError(t, os.Chmod(filepath.Join(dir, FileConfig), 0o000))
		doc, findings := ValidateDir(dir)
		assert.Nil(t, doc)
		out := findingStrings(findings)
		assert.Contains(t, out, "config.json: read:")
		assert.NotContains(t, out, "missing", "one problem, one finding")
	})

	t.Run("dot entries ignored", func(t *testing.T) {
		t.Parallel()
		// Editor swap files and the dot-prefixed machinery Kubernetes
		// ConfigMap mounts publish through (`..data` symlink directories) must
		// stay invisible — erroring on them would break the exact mount
		// pattern the cloud fan-out uses.
		files := validFiles()
		files[".roles.json.swp"] = "vim"
		dir := writeDir(t, files)
		require.NoError(t, os.Mkdir(filepath.Join(dir, "..data"), 0o700))
		doc, findings := ValidateDir(dir)
		assert.Empty(t, findings)
		assert.NotNil(t, doc)
	})
}

func TestValidate_FileSyntax(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		file string
		body string
		want string
	}{
		{"empty file", FilePolicies, "", "file is empty"},
		{"whitespace only", FileRoles, "  \n\t", "file is empty"},
		{"byte order mark", FileRoles, "\xef\xbb\xbf{}", "byte order mark"},
		{"duplicate key inside an array element", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "name": "b"}]}`, "pipes[0].name: duplicate key"},
		{"null document", FileRoles, `null`, "document is null"},
		{"null with whitespace", FileConfig, "  null\n", "document is null"},
		{"syntax error", FilePipes, `{"pipes": [`, "unexpected EOF"},
		{"unknown field", FilePolicies, `{"default_roll": "public"}`, "unknown field"},
		{"trailing content", FileConfig, `{} {}`, "trailing content"},
		{"duplicate key", FileConfig, `{"dedupe": {"id_field": "a"}, "dedupe": {"id_field": "b"}}`, "dedupe: duplicate key"},
		{"nested duplicate key", FilePolicies, `{"tables": {"clicks": {"a": {"select": {}}, "a": {"select": {}}}}}`, "tables.clicks.a: duplicate key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[tt.file] = tt.body
			doc, findings := validateBoth(t, files)
			assert.Nil(t, doc)
			require.True(t, HasErrors(findings), "findings: %s", findingStrings(findings))
			assert.Contains(t, findingStrings(findings), tt.want)
			assert.Contains(t, findingStrings(findings), tt.file)
		})
	}
}

func TestValidate_ContentRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		file string
		body string
		want string
	}{
		{"empty role name", FileRoles, `{"roles": [""]}`, "roles[0]: role name must not be empty"},
		{"role whitespace", FileRoles, `{"roles": [" analyst"]}`, "surrounding whitespace"},
		{"duplicate role", FileRoles, `{"roles": ["analyst", "analyst"]}`, "duplicate role"},
		{"check uses _gt", FilePolicies, `{"tables": {"clicks": {"analyst": {"insert": {"check": {"region": {"_gt": "1"}}}}}}}`, "check does not honor"},
		{"operator-less filter", FilePolicies, `{"tables": {"clicks": {"analyst": {"select": {"filter": {"region": {}}}}}}}`, "sets no operator"},
		{"operator-less check", FilePolicies, `{"tables": {"clicks": {"analyst": {"insert": {"check": {"region": {}}}}}}}`, "sets no operator"},
		{"unknown filter operator", FilePolicies, `{"tables": {"clicks": {"analyst": {"select": {"filter": {"region": {"_like": "x"}}}}}}}`, "unknown field"},
		{"filter under insert grant", FilePolicies, `{"tables": {"clicks": {"analyst": {"insert": {"filter": {"region": {"_eq": "x"}}}}}}}`, "unknown field"},
		{"check under select grant", FilePolicies, `{"tables": {"clicks": {"analyst": {"select": {"check": {"region": {"_eq": "x"}}}}}}}`, "unknown field"},
		{"empty grant role", FilePolicies, `{"default_role": "public", "tables": {"clicks": {"": {"select": {}}}}}`, "grant role must not be empty"},
		{"empty allowlist role", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "allowed_roles": [""]}]}`, "allowed_roles[0]: role must not be empty"},
		{"empty pipe name", FilePipes, `{"pipes": [{"name": "", "sql": "SELECT 1"}]}`, "pipe name must not be empty"},
		{"duplicate pipe", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1"}, {"name": "a", "sql": "SELECT 2"}]}`, "duplicate pipe"},
		{"empty pipe sql", FilePipes, `{"pipes": [{"name": "a", "sql": "  "}]}`, "pipe SQL must not be empty"},
		{"bad param type", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "parameters": [{"name": "x", "type": "float"}]}]}`, "unknown type"},
		{"duplicate param", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "parameters": [{"name": "x"}, {"name": "x"}]}]}`, "duplicate parameter"},
		{"reserved jwt parameter", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "parameters": [{"name": "jwt"}]}]}`, `pipes[0].parameters[0]: parameter name "jwt" is reserved`},
		{"reserved jwt placeholder", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT {{jwt}}"}]}`, `pipes[0].sql: placeholder "{{jwt}}" names the reserved parameter "jwt"`},
		{"malformed claim template", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1 WHERE t = {{ jwt.tenant-id }}"}]}`, `unrecognized placeholder "{{ jwt.tenant-id }}"`},
		{"spaced parameter placeholder", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1 LIMIT {{ limit }}"}]}`, `unrecognized placeholder "{{ limit }}"`},
		{"placeholder inside quotes", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1 WHERE id = '{{id}}'"}]}`, `pipes[0].sql: placeholder "{{id}}" inside quotes`},
		{"placeholder inside a comment", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1 -- {{ jwt.tenant_id }}"}]}`, `pipes[0].sql: placeholder "{{ jwt.tenant_id }}" inside a comment`},
		{"empty dedupe id_field", FileConfig, `{"dedupe": {"id_field": ""}}`, "dedupe.id_field: must not be empty"},
		{"whitespace-only dedupe id_field", FileConfig, `{"dedupe": {"id_field": "  "}}`, "dedupe.id_field: must not be empty"},
		{"padded dedupe id_field", FileConfig, `{"dedupe": {"id_field": " click_id"}}`, "surrounding whitespace"},
		{"padded override id_field", FileConfig, `{"dedupe": {"tables": {"clicks": {"id_field": "click_id "}}}}`, "dedupe.tables.clicks.id_field"},
		{"empty override table name", FileConfig, `{"dedupe": {"tables": {"": {"id_field": "x"}}}}`, "table name must not be empty"},
		{"override table whitespace", FileConfig, `{"dedupe": {"tables": {" clicks": {"require_id": true}}}}`, "surrounding whitespace"},
		{"empty override id_field", FileConfig, `{"dedupe": {"tables": {"clicks": {"id_field": ""}}}}`, "dedupe.tables.clicks.id_field: must not be empty"},
		{"negative max rows", FileConfig, `{"query": {"default_max_rows": -1}}`, "must be >= 1"},
		{"zero max rows", FileConfig, `{"query": {"default_max_rows": 0}}`, "must be >= 1"},
		{"missing dedupe block", FileConfig, `{"dlq": {"enabled": true}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "stream": {"keepalive_interval": 1, "keepalive_buckets": 1, "gap_window_minutes": 0}, "mq": {"max_bytes_gb": 1}, "cors": {"allowed_origins": []}}`, "dedupe: required"},
		{"missing dlq block", FileConfig, `{"dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "stream": {"keepalive_interval": 1, "keepalive_buckets": 1, "gap_window_minutes": 0}, "mq": {"max_bytes_gb": 1}, "cors": {"allowed_origins": []}}`, "dlq: required"},
		{"missing dlq.enabled", FileConfig, `{"dlq": {"tables": {}}}`, "dlq.enabled: required"},
		{"missing ingest block", FileConfig, `{"clickhouse": {"addr": "h:9000", "http_port": 8123, "http_scheme": "http", "database": "d", "username": "u", "password": "", "query_timeout": 1, "tls": {"enabled": false, "ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": false, "server_name": ""}, "headers": {}, "max_open_conns": 10, "max_idle_conns": 5}, "auth": {"jwks_url": "", "jwt_secret": "", "audience": "", "issuer": "", "role_claim": "role"}, "dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}, "dlq": {"enabled": true}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "stream": {"keepalive_interval": 1, "keepalive_buckets": 1, "gap_window_minutes": 0}, "mq": {"max_bytes_gb": 1}, "cors": {"allowed_origins": []}}`, "ingest: required"},
		{"missing ingest.max_batch_bytes", FileConfig, `{"ingest": {"max_batch_wait_ms": 5000, "retry_backoff_max": 30}}`, "ingest.max_batch_bytes: required"},
		{"missing ingest.max_batch_wait_ms", FileConfig, `{"ingest": {"max_batch_bytes": 262144, "retry_backoff_max": 30}}`, "ingest.max_batch_wait_ms: required"},
		{"missing ingest.retry_backoff_max", FileConfig, `{"ingest": {"max_batch_bytes": 262144, "max_batch_wait_ms": 5000}}`, "ingest.retry_backoff_max: required"},
		{"zero ingest.retry_backoff_max", FileConfig, `{"ingest": {"retry_backoff_max": 0}}`, "ingest.retry_backoff_max: must be in 1-9223372036 seconds, got 0"},
		{"zero ingest.max_batch_bytes", FileConfig, `{"ingest": {"max_batch_bytes": 0}}`, "ingest.max_batch_bytes: must be >= 1 byte, got 0"},
		{"zero ingest.max_batch_wait_ms", FileConfig, `{"ingest": {"max_batch_wait_ms": 0}}`, "ingest.max_batch_wait_ms: must be in 1-9223372036854 ms, got 0"},
		{"ingest.retry_backoff_max past a duration", FileConfig, `{"ingest": {"retry_backoff_max": 9223372037}}`, "ingest.retry_backoff_max: must be in 1-9223372036 seconds, got 9223372037"},
		{"ingest.max_batch_wait_ms past a duration", FileConfig, `{"ingest": {"max_batch_wait_ms": 9223372036855}}`, "ingest.max_batch_wait_ms: must be in 1-9223372036854 ms, got 9223372036855"},
		{"zero ingest.parse_timeout", FileConfig, configJSON(`{"ingest": {"parse_timeout": 0}}`), "ingest.parse_timeout: must be in 1-9223372036 seconds, got 0"},
		{"negative ingest.parse_timeout", FileConfig, configJSON(`{"ingest": {"parse_timeout": -30}}`), "ingest.parse_timeout: must be in 1-9223372036 seconds, got -30"},
		{"ingest.parse_timeout past a duration", FileConfig, configJSON(`{"ingest": {"parse_timeout": 9223372037}}`), "ingest.parse_timeout: must be in 1-9223372036 seconds, got 9223372037"},
		{"parse timeout as a duration string", FileConfig, configJSON(`{"ingest": {"parse_timeout": "30s"}}`), "parse_timeout"},
		{"batch wait as a duration string", FileConfig, `{"ingest": {"max_batch_wait_ms": "5s"}}`, "max_batch_wait_ms"},
		{"empty dlq override table name", FileConfig, `{"dlq": {"tables": {"": {"enabled": false}}}}`, "table name must not be empty"},
		{"dlq override table whitespace", FileConfig, `{"dlq": {"tables": {"clicks ": {"enabled": false}}}}`, "surrounding whitespace"},
		{"missing query.timestamp_bucket_seconds", FileConfig, `{"query": {"default_max_rows": 1}}`, "query.timestamp_bucket_seconds: required"},
		{"negative timestamp bucket", FileConfig, `{"query": {"timestamp_bucket_seconds": -1}}`, "query.timestamp_bucket_seconds: must be in 0-9223372036 seconds (0 disables bucketing), got -1"},
		{"timestamp bucket past a duration", FileConfig, `{"query": {"timestamp_bucket_seconds": 9223372037}}`, "query.timestamp_bucket_seconds: must be in 0-9223372036 seconds (0 disables bucketing), got 9223372037"},
		{"missing stream block", FileConfig, `{"dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}, "dlq": {"enabled": true}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "cors": {"allowed_origins": []}}`, "stream: required"},
		{"missing stream.keepalive_interval", FileConfig, `{"stream": {"keepalive_buckets": 3, "gap_window_minutes": 15}}`, "stream.keepalive_interval: required"},
		{"missing stream.keepalive_buckets", FileConfig, `{"stream": {"keepalive_interval": 30, "gap_window_minutes": 15}}`, "stream.keepalive_buckets: required"},
		{"missing stream.gap_window_minutes", FileConfig, `{"stream": {"keepalive_interval": 30, "keepalive_buckets": 3}}`, "stream.gap_window_minutes: required"},
		{"zero keepalive interval", FileConfig, `{"stream": {"keepalive_interval": 0}}`, "stream.keepalive_interval: must be in 1-9223372036 seconds, got 0"},
		{"keepalive interval past a duration", FileConfig, `{"stream": {"keepalive_interval": 9223372037}}`, "stream.keepalive_interval: must be in 1-9223372036 seconds, got 9223372037"},
		{"zero keepalive buckets", FileConfig, `{"stream": {"keepalive_buckets": 0}}`, "stream.keepalive_buckets: must be in 1-100"},
		{"too many keepalive buckets", FileConfig, `{"stream": {"keepalive_buckets": 101}}`, "stream.keepalive_buckets: must be in 1-100, got 101"},
		{"negative gap window", FileConfig, `{"stream": {"gap_window_minutes": -1}}`, "stream.gap_window_minutes: must be in 0-153722867 minutes, got -1"},
		{"gap window past a duration", FileConfig, `{"stream": {"gap_window_minutes": 153722868}}`, "stream.gap_window_minutes: must be in 0-153722867 minutes, got 153722868"},
		{"missing stream.subscriber_queue", FileConfig, `{"stream": {"keepalive_interval": 30, "keepalive_buckets": 3, "gap_window_minutes": 15}}`, "stream.subscriber_queue: required"},
		{"zero subscriber queue", FileConfig, `{"stream": {"subscriber_queue": 0}}`, "stream.subscriber_queue: must be in 1-10000, got 0"},
		{"too deep a subscriber queue", FileConfig, `{"stream": {"subscriber_queue": 10001}}`, "stream.subscriber_queue: must be in 1-10000, got 10001"},
		{"keepalive as a duration string", FileConfig, `{"stream": {"keepalive_interval": "30s"}}`, "keepalive_interval"},
		{"missing dedupe.require_id", FileConfig, `{"dedupe": {"id_field": "event_id"}}`, "dedupe.require_id: required"},
		{"missing dedupe.enabled", FileConfig, `{"dedupe": {"id_field": "event_id", "require_id": false, "retention": "0"}}`, "dedupe.enabled: required"},
		{"dedupe.retention not a duration", FileConfig, configJSON(`{"dedupe": {"retention": "30d"}}`), `dedupe.retention: must be a duration such as "720h"`},
		{"dedupe.retention a number", FileConfig, configJSON(`{"dedupe": {"retention": 3600}}`), "retention"},
		{"dedupe.retention negative", FileConfig, configJSON(`{"dedupe": {"retention": "-1h"}}`), "dedupe.retention: must not be negative"},
		{"dedupe.retention under the duplicate window", FileConfig, configJSON(`{"dedupe": {"retention": "1m59s"}}`), `dedupe.retention: "1m59s" is shorter than the ingest queue's 2m0s duplicate window`},
		{"override retention under the duplicate window", FileConfig, configJSON(`{"dedupe": {"tables": {"clicks": {"retention": "30s"}}}}`), "dedupe.tables.clicks.retention: \"30s\" is shorter"},
		{"override retention not a duration", FileConfig, configJSON(`{"dedupe": {"tables": {"clicks": {"retention": "forever"}}}}`), "dedupe.tables.clicks.retention: must be a duration"},
		{"missing query.default_max_rows", FileConfig, `{"query": {}}`, "query.default_max_rows: required"},
		{"missing schema.refresh_interval", FileConfig, `{"schema": {}}`, "schema.refresh_interval: required"},
		{"missing cors.allowed_origins", FileConfig, `{"cors": {}}`, "cors.allowed_origins: required"},
		{"empty config document", FileConfig, `{}`, "cors: required"},
		{"otel is boot config", FileConfig, `{"otel": {"enabled": true}}`, "unknown field"},
		{"missing clickhouse block", FileConfig, `{"auth": {"jwks_url": "", "role_claim": "role"}, "dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}, "dlq": {"enabled": true}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "stream": {"keepalive_interval": 1, "keepalive_buckets": 1, "gap_window_minutes": 0}, "mq": {"max_bytes_gb": 1}, "cors": {"allowed_origins": []}}`, "clickhouse: required"},
		{"missing auth block", FileConfig, `{"clickhouse": {"addr": "h:9000", "http_port": 8123, "http_scheme": "http", "database": "d", "username": "u", "query_timeout": 1}, "dedupe": {"enabled": false, "id_field": "event_id", "require_id": false, "retention": "0"}, "dlq": {"enabled": true}, "query": {"default_max_rows": 1, "timestamp_bucket_seconds": 0}, "schema": {"refresh_interval": 1}, "stream": {"keepalive_interval": 1, "keepalive_buckets": 1, "gap_window_minutes": 0}, "mq": {"max_bytes_gb": 1}, "cors": {"allowed_origins": []}}`, "auth: required"},
		{"missing clickhouse.addr", FileConfig, `{"clickhouse": {"http_port": 8123, "http_scheme": "http", "database": "d", "username": "u", "query_timeout": 1}}`, "clickhouse.addr: required"},
		{"clickhouse.addr without port", FileConfig, `{"clickhouse": {"addr": "localhost"}}`, "must be host:port"},
		{"clickhouse.http_port out of range", FileConfig, `{"clickhouse": {"http_port": 70000}}`, "clickhouse.http_port: must be in 1-65535"},
		{"clickhouse.http_scheme ftp", FileConfig, `{"clickhouse": {"http_scheme": "ftp"}}`, `must be "http" or "https"`},
		{"clickhouse.database empty", FileConfig, `{"clickhouse": {"database": " "}}`, "clickhouse.database: must not be empty"},
		{"clickhouse.username empty", FileConfig, `{"clickhouse": {"username": ""}}`, "clickhouse.username: must not be empty"},
		{"clickhouse.query_timeout zero", FileConfig, `{"clickhouse": {"query_timeout": 0}}`, "clickhouse.query_timeout: must be in 1-9223372036 seconds, got 0"},
		{"clickhouse.query_timeout past a duration", FileConfig, `{"clickhouse": {"query_timeout": 9223372037}}`, "clickhouse.query_timeout: must be in 1-9223372036 seconds, got 9223372037"},
		{"missing clickhouse.insert_timeout", FileConfig, `{"clickhouse": {"query_timeout": 30}}`, "clickhouse.insert_timeout: required"},
		{"clickhouse.insert_timeout zero", FileConfig, `{"clickhouse": {"insert_timeout": 0}}`, "clickhouse.insert_timeout: must be in 1-9223372036 seconds, got 0"},
		{"clickhouse.insert_timeout past a duration", FileConfig, `{"clickhouse": {"insert_timeout": 36028797018963969}}`, "clickhouse.insert_timeout: must be in 1-9223372036 seconds, got 36028797018963969"},
		{"missing clickhouse.tls", FileConfig, `{"clickhouse": {"headers": {}, "max_open_conns": 10, "max_idle_conns": 5}}`, "clickhouse.tls: required"},
		{"missing clickhouse.tls.enabled", FileConfig, `{"clickhouse": {"tls": {"ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": false, "server_name": ""}}}`, "clickhouse.tls.enabled: required"},
		{"missing clickhouse.tls.ca_file", FileConfig, `{"clickhouse": {"tls": {"enabled": false}}}`, "clickhouse.tls.ca_file: required"},
		{"missing clickhouse.tls.cert_file", FileConfig, `{"clickhouse": {"tls": {"enabled": false}}}`, "clickhouse.tls.cert_file: required"},
		{"missing clickhouse.tls.key_file", FileConfig, `{"clickhouse": {"tls": {"enabled": false}}}`, "clickhouse.tls.key_file: required"},
		{"missing clickhouse.tls.insecure_skip_verify", FileConfig, `{"clickhouse": {"tls": {"enabled": false}}}`, "clickhouse.tls.insecure_skip_verify: required"},
		{"missing clickhouse.tls.server_name", FileConfig, `{"clickhouse": {"tls": {"enabled": false}}}`, "clickhouse.tls.server_name: required"},
		{"clickhouse.tls cert without key", FileConfig, `{"clickhouse": {"tls": {"enabled": true, "ca_file": "", "cert_file": "/etc/wavehouse/client.pem", "key_file": "", "insecure_skip_verify": false, "server_name": ""}}}`, "clickhouse.tls.cert_file: cert_file and key_file must be set together"},
		{"clickhouse.tls key without cert", FileConfig, `{"clickhouse": {"tls": {"enabled": true, "ca_file": "", "cert_file": "", "key_file": "/etc/wavehouse/client.key", "insecure_skip_verify": false, "server_name": ""}}}`, "clickhouse.tls.cert_file: cert_file and key_file must be set together"},
		{"missing clickhouse.headers", FileConfig, `{"clickhouse": {"max_open_conns": 10, "max_idle_conns": 5}}`, "clickhouse.headers: required"},
		{"null clickhouse.headers", FileConfig, `{"clickhouse": {"headers": null}}`, "clickhouse.headers: required"},
		{"clickhouse.headers bad name", FileConfig, `{"clickhouse": {"headers": {"X Custom": "v"}}}`, "clickhouse.headers.X Custom: not a valid HTTP header name"},
		{"clickhouse.headers bad value", FileConfig, `{"clickhouse": {"headers": {"X-Custom": "line\nbreak"}}}`, "clickhouse.headers.X-Custom: not a valid HTTP header value"},
		{"clickhouse.headers reserved credential", FileConfig, `{"clickhouse": {"headers": {"x-clickhouse-key": "v"}}}`, "clickhouse.headers.x-clickhouse-key: carries ClickHouse credentials"},
		{"clickhouse.headers reserved authorization", FileConfig, `{"clickhouse": {"headers": {"Authorization": "Basic xyz"}}}`, "clickhouse.headers.Authorization: carries ClickHouse credentials"},
		{"clickhouse.headers two spellings of one name", FileConfig, `{"clickhouse": {"headers": {"X-Trace": "a", "x-trace": "b"}}}`, `clickhouse.headers.x-trace: spells the same header as "X-Trace"`},
		{"missing clickhouse.max_open_conns", FileConfig, `{"clickhouse": {"max_idle_conns": 5}}`, "clickhouse.max_open_conns: required"},
		{"missing clickhouse.max_idle_conns", FileConfig, `{"clickhouse": {"max_open_conns": 10}}`, "clickhouse.max_idle_conns: required"},
		{"clickhouse.max_idle_conns zero", FileConfig, `{"clickhouse": {"max_idle_conns": 0}}`, "clickhouse.max_idle_conns: must be >= 1, got 0"},
		{"clickhouse.max_open_conns below idle", FileConfig, `{"clickhouse": {"max_open_conns": 2, "max_idle_conns": 5}}`, "clickhouse.max_open_conns: must be >= clickhouse.max_idle_conns (5), got 2"},
		{"missing auth.jwks_url", FileConfig, `{"auth": {"role_claim": "role"}}`, "auth.jwks_url: required"},
		{"missing auth.role_claim", FileConfig, `{"auth": {"jwks_url": ""}}`, "auth.role_claim: required"},
		{"missing auth.jwt_secret", FileConfig, `{"auth": {"jwks_url": "", "role_claim": "role"}}`, "auth.jwt_secret: required"},
		{"missing clickhouse.password", FileConfig, `{"clickhouse": {"username": "default"}}`, "clickhouse.password: required"},
		{"auth.jwks_url relative", FileConfig, `{"auth": {"jwks_url": "/.well-known/jwks.json"}}`, "must be an absolute http(s) URL"},
		{"auth.jwks_url bad scheme", FileConfig, `{"auth": {"jwks_url": "ftp://idp.example/jwks"}}`, "must be an absolute http(s) URL"},
		{"missing auth.audience", FileConfig, `{"auth": {"jwks_url": "", "jwt_secret": "", "issuer": "", "role_claim": "role"}}`, "auth.audience: required"},
		{"missing auth.issuer", FileConfig, `{"auth": {"jwks_url": "", "jwt_secret": "", "audience": "", "role_claim": "role"}}`, "auth.issuer: required"},
		{"auth.audience padded", FileConfig, configJSON(`{"auth": {"audience": "wavehouse "}}`), "auth.audience: must have no surrounding whitespace"},
		{"auth.issuer padded", FileConfig, configJSON(`{"auth": {"issuer": " https://idp.example"}}`), "auth.issuer: must have no surrounding whitespace"},
		{"auth.role_claim empty", FileConfig, `{"auth": {"role_claim": ""}}`, "auth.role_claim: must be a non-empty claim path"},
		{"auth.role_claim padded", FileConfig, `{"auth": {"role_claim": " role"}}`, "auth.role_claim: must be a non-empty claim path"},

		{"zero refresh interval", FileConfig, `{"schema": {"refresh_interval": 0}}`, "schema.refresh_interval: must be in 1-9223372036 seconds, got 0"},
		{"refresh interval past a duration", FileConfig, `{"schema": {"refresh_interval": 9223372037}}`, "schema.refresh_interval: must be in 1-9223372036 seconds, got 9223372037"},
		{"missing mq.max_bytes_gb", FileConfig, `{"mq": {}}`, "mq.max_bytes_gb: required"},
		{"zero mq.max_bytes_gb", FileConfig, `{"mq": {"max_bytes_gb": 0}}`, "mq.max_bytes_gb: must be >= 1 GB"},
		{"empty cors origin", FileConfig, `{"cors": {"allowed_origins": [" "]}}`, "origin must not be empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[tt.file] = tt.body
			doc, findings := validateBoth(t, files)
			assert.Nil(t, doc)
			require.True(t, HasErrors(findings), "findings: %s", findingStrings(findings))
			assert.Contains(t, findingStrings(findings), tt.want)
		})
	}
}

// A finite retention at or above the duplicate window is accepted, "0" (or
// any zero duration) is forever, and a table may keep ids longer or shorter
// than the tenant, or forever under a finite tenant retention.
func TestValidate_DedupeRetentionAccepted(t *testing.T) {
	t.Parallel()
	for _, patch := range []string{
		`{"dedupe": {"retention": "0"}}`,
		`{"dedupe": {"retention": "0s"}}`,
		`{"dedupe": {"retention": "2m"}}`,
		`{"dedupe": {"retention": "720h", "tables": {"clicks": {"retention": "24h"}, "views": {"retention": "0"}}}}`,
	} {
		t.Run(patch, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[FileConfig] = configJSON(patch)
			doc, findings := validateBoth(t, files)
			require.NotNil(t, doc, "findings: %s", findingStrings(findings))
			assert.False(t, HasErrors(findings))
		})
	}
}

// configJSONWithout is the seed config.json less dedupe.retention.
func configJSONWithout(t *testing.T) string {
	t.Helper()
	var doc map[string]map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(configJSON(`{}`)), &doc))
	delete(doc["dedupe"], "retention")
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	return string(out)
}

// dedupe.retention may be left out: the tenant keeps ids forever, and a
// table override may still set one.
func TestValidate_DedupeRetentionOptional(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FileConfig] = configJSONWithout(t)
	require.NotContains(t, files[FileConfig], "retention")
	doc, findings := validateBoth(t, files)
	require.NotNil(t, doc, "findings: %s", findingStrings(findings))
	assert.False(t, HasErrors(findings), "findings: %s", findingStrings(findings))
	assert.Nil(t, doc.Config.Dedupe.Retention)
}

// A table name with odd bytes — NUL included — is any other table name to
// the override maps: dedupe keys escape the table (internal/keyenc), so any
// bytes are just another table name.
func TestValidate_OverrideTableNamesAnyBytes(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FileConfig] = configJSON(`{"dedupe": {"tables": {"cli\u0000cks": {"require_id": true}, "a\u0001b\tc": {"id_field": "x"}}}, "dlq": {"tables": {"cli\u0000cks": {"enabled": false}}}}`)
	doc, findings := validateBoth(t, files)
	require.Empty(t, findings, "findings: %s", findingStrings(findings))
	require.NotNil(t, doc)
	assert.Contains(t, doc.Config.Dedupe.Tables, "cli\x00cks")
	assert.Contains(t, doc.Config.Dedupe.Tables, "a\x01b\tc")
	assert.Contains(t, doc.Config.DLQ.Tables, "cli\x00cks")
}

// TestValidate_ClickHouseTLSPathsAreNotOpened pins that the tls block is
// checked for shape only: Validate is pure and also runs on the control
// plane, so paths that exist nowhere still validate, and the values reach
// the document as written.
func TestValidate_ClickHouseTLSPathsAreNotOpened(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FileConfig] = configJSON(`{"clickhouse": {"http_scheme": "https", "tls": {"enabled": true, "ca_file": "/nowhere/ca.pem", "cert_file": "/nowhere/client.pem", "key_file": "/nowhere/client.key", "insecure_skip_verify": false, "server_name": "ch.internal"}, "headers": {"X-Proxy-Token": "abc"}, "max_open_conns": 20, "max_idle_conns": 20}}`)
	doc, findings := validateBoth(t, files)
	require.NotNil(t, doc, "findings: %s", findingStrings(findings))
	assert.Empty(t, findings)
	ch := doc.Config.ClickHouse
	assert.True(t, *ch.TLS.Enabled)
	assert.Equal(t, "/nowhere/ca.pem", *ch.TLS.CAFile)
	assert.Equal(t, "ch.internal", *ch.TLS.ServerName)
	assert.Equal(t, map[string]string{"X-Proxy-Token": "abc"}, ch.Headers)
	assert.Equal(t, 20, *ch.MaxOpenConns)
	assert.Equal(t, 20, *ch.MaxIdleConns)
}

func TestValidate_RoleReferences(t *testing.T) {
	t.Parallel()

	t.Run("undeclared roles are errors", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files[FilePolicies] = `{"default_role": "ghost", "tables": {"clicks": {"phantom": {"select": {}}}}}`
		files[FilePipes] = `{"pipes": [{"name": "a", "sql": "SELECT 1", "allowed_roles": ["specter"]}]}`
		doc, findings := validateBoth(t, files)
		assert.Nil(t, doc)
		out := findingStrings(findings)
		assert.Contains(t, out, `default_role: role "ghost" is not declared`)
		assert.Contains(t, out, `tables.clicks.phantom: role "phantom" is not declared`)
		assert.Contains(t, out, `pipes[0].allowed_roles[0]: role "specter" is not declared`)
	})

	t.Run("undeclared admin_role is an error", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files[FilePolicies] = `{"admin_role": "root", "tables": {}}`
		doc, findings := validateBoth(t, files)
		assert.Nil(t, doc)
		assert.Contains(t, findingStrings(findings), `admin_role: role "root" is not declared`)
	})

	t.Run("skipped when roles.json is broken", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files[FileRoles] = `{"roles": [`
		_, findings := validateBoth(t, files)
		out := findingStrings(findings)
		assert.NotContains(t, out, "is not declared", "reference checks against a broken registry are noise")
	})
}

// TestValidate_SecretsReadableByOthersWarn pins the permission check on
// config.json (#529, #786 review): a file that carries a secret and that
// every user can read warns, naming the keys and the mode; one the group
// can read (a Kubernetes Secret volume with defaultMode 0400 under fsGroup is 0440), one only the
// owner can read, or one whose secrets are empty (the seed), does not. A
// warning, since a bind mount or a Kubernetes volume is routinely owned by
// another user than the server's.
func TestValidate_SecretsReadableByOthersWarn(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("no permission bits on windows")
	}
	tests := []struct {
		name   string
		config string
		mode   os.FileMode
		want   string
	}{
		{"both secrets, world readable", configJSON(`{"clickhouse": {"password": "s3cret"}, "auth": {"jwt_secret": "hmac"}}`), 0o644, "config.json: carries clickhouse.password and auth.jwt_secret but is world-readable (mode 0644)"},
		{"one secret, others only", configJSON(`{"auth": {"jwt_secret": "hmac"}}`), 0o604, "carries auth.jwt_secret but is world-readable (mode 0604)"},
		{"secrets, group readable", configJSON(`{"clickhouse": {"password": "s3cret"}, "auth": {"jwt_secret": "hmac"}}`), 0o640, ""},
		{"secrets, fsGroup layout", configJSON(`{"auth": {"jwt_secret": "hmac"}}`), 0o440, ""},
		{"secrets, owner only", configJSON(`{"clickhouse": {"password": "s3cret"}, "auth": {"jwt_secret": "hmac"}}`), 0o600, ""},
		{"empty secrets, world readable", configJSON(`{}`), 0o644, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[FileConfig] = tt.config
			dir := writeDir(t, files)
			require.NoError(t, os.Chmod(filepath.Join(dir, FileConfig), tt.mode))
			doc, findings := ValidateDir(dir)
			require.NotNil(t, doc, "a permission warning never rejects the directory: %s", findingStrings(findings))
			assert.False(t, HasErrors(findings))
			got := findingStrings(findings)
			if tt.want == "" {
				assert.NotContains(t, got, "world-readable")
			} else {
				assert.Contains(t, got, tt.want)
			}
		})
	}
}

func TestValidate_Warnings(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		file string
		body string
		want string
	}{
		{"admin grant is dead config", FilePolicies, `{"default_role": "public", "tables": {"clicks": {"admin": {"select": {"max_rows": 5}}}}}`, "unconditional bypass"},
		{"default_role equals admin", FilePolicies, `{"default_role": "admin", "tables": {}}`, "every roleless request gets full admin"},
		{"admin in pipe allowlist is redundant", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "allowed_roles": ["admin"]}]}`, "listing it is redundant"},
		{"empty dedupe override sets nothing", FileConfig, configJSON(`{"dedupe": {"tables": {"clicks": {}}}}`), "override sets nothing"},
		{"empty dlq override sets nothing", FileConfig, configJSON(`{"dlq": {"tables": {"clicks": {}}}}`), "dlq.tables.clicks: override sets nothing"},
		{"tls verification off", FileConfig, configJSON(`{"clickhouse": {"tls": {"enabled": true, "ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": true, "server_name": ""}}}`), "clickhouse.tls.insecure_skip_verify: certificate verification is off"},
		{"native tls with a plaintext http hop", FileConfig, configJSON(`{"clickhouse": {"http_scheme": "http", "tls": {"enabled": true, "ca_file": "", "cert_file": "", "key_file": "", "insecure_skip_verify": false, "server_name": ""}}}`), "clickhouse.http_scheme: clickhouse.tls.enabled is on but this HTTP hop is plaintext"},
		{"https with a plaintext native hop", FileConfig, configJSON(`{"clickhouse": {"http_scheme": "https"}}`), "clickhouse.tls.enabled: clickhouse.http_scheme is https but the native hop is plaintext"},
		{"default on required parameter", FilePipes, `{"pipes": [{"name": "a", "sql": "SELECT 1", "parameters": [{"name": "x", "required": true, "default": 5}]}]}`, "never used"},
		{"grant with neither operation", FilePolicies, `{"default_role": "public", "tables": {"clicks": {"analyst": {}}}}`, "neither select nor insert"},
		{"jwt_secret beside a jwks_url is ignored", FileConfig, configJSON(`{"auth": {"jwks_url": "https://idp.example/jwks.json", "jwt_secret": "hmac"}}`), "auth.jwt_secret: ignored while auth.jwks_url is set"},
		{"jwks_url with no audience", FileConfig, configJSON(`{"auth": {"jwks_url": "https://idp.example/jwks.json"}}`), "auth.audience: empty while auth.jwks_url is set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[tt.file] = tt.body
			doc, findings := validateBoth(t, files)
			require.NotNil(t, doc, "warnings alone must leave the directory valid: %s", findingStrings(findings))
			assert.False(t, HasErrors(findings))
			assert.Contains(t, findingStrings(findings), tt.want)
		})
	}
}

// TestValidate_AudienceWarnsOnlyUnderJWKS: an empty auth.audience is worth a
// warning only under a JWKS URL, and an empty auth.issuer never is.
func TestValidate_AudienceWarnsOnlyUnderJWKS(t *testing.T) {
	t.Parallel()
	for name, auth := range map[string]string{
		"jwks with an audience and no issuer": `{"auth": {"jwks_url": "https://idp.example/jwks.json", "audience": "wavehouse"}}`,
		"hmac with neither":                   `{"auth": {"jwt_secret": "hmac"}}`,
		"hmac with an issuer and no audience": `{"auth": {"jwt_secret": "hmac", "issuer": "https://idp.example"}}`,
		"no verifier":                         `{}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[FileConfig] = configJSON(auth)
			doc, findings := validateBoth(t, files)
			require.NotNil(t, doc, findingStrings(findings))
			assert.NotContains(t, findingStrings(findings), "auth.audience")
			assert.NotContains(t, findingStrings(findings), "auth.issuer")
		})
	}
}

// TestValidate_LegacyPolicyLayout: a pre-v2 (operation-first) policies.json must
// be named as such. Without the detector it lands as an "unknown field" strict
// decode error — or, for an empty operation block, silently as a role named
// "select" with no grants.
func TestValidate_LegacyPolicyLayout(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			"select block holding role grants",
			`{"default_role": "public", "tables": {"clicks": {"select": {"analyst": {"max_rows": 5}}}}}`,
			"tables.clicks.select: pre-v2 operation-first layout",
		},
		{
			"insert block holding role grants",
			`{"default_role": "public", "tables": {"clicks": {"insert": {"analyst": {"check": {"region": {"_eq": "eu"}}}}}}}`,
			"tables.clicks.insert: pre-v2 operation-first layout",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			files := validFiles()
			files[FilePolicies] = tt.body
			doc, findings := validateBoth(t, files)
			assert.Nil(t, doc)
			require.True(t, HasErrors(findings), "findings: %s", findingStrings(findings))
			out := findingStrings(findings)
			assert.Contains(t, out, tt.want)
			assert.Contains(t, out, "role-first")
			assert.NotContains(t, out, "unknown field", "the migration note replaces the strict-decode error")
		})
	}
}

// TestValidate_V2LayoutNotFlaggedAsLegacy: the detector must not misread a real
// v2 document whose grant happens to nest a select/insert block.
func TestValidate_V2LayoutNotFlaggedAsLegacy(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FilePolicies] = `{"default_role": "public", "tables": {"clicks": {"analyst": {` +
		`"select": {"allow_columns": ["page"], "filter": {"region": {"_eq": "eu"}}},` +
		`"insert": {"check": {"region": {"_eq": "eu"}}}}}}}`
	files[FileRoles] = `{"roles": ["public", "analyst"]}`
	doc, findings := validateBoth(t, files)
	require.NotNil(t, doc, "findings: %s", findingStrings(findings))
	assert.NotContains(t, findingStrings(findings), "pre-v2")
	require.NotNil(t, doc.Policy.Tables["clicks"]["analyst"].Select)
	require.NotNil(t, doc.Policy.Tables["clicks"]["analyst"].Insert)
	assert.Equal(t, []string{"page"}, doc.Policy.Tables["clicks"]["analyst"].Select.AllowColumns)
}

// TestValidate_MultipleFaults pins the one-pass contract head-on: independent
// problems in different files are all reported together — a syntax error in
// one file must not suppress content or reference findings in another — and
// exactly once, so the operator gets the whole list without noise.
func TestValidate_MultipleFaults(t *testing.T) {
	t.Parallel()
	doc, findings := validateBoth(t, map[string]string{
		FileRoles:    `{"roles": ["analyst", "analyst"]}`,               // duplicate role
		FilePolicies: `{"default_role": "ghost", "tables": {}}`,         // undeclared role
		FilePipes:    `{"pipes": [`,                                     // truncated JSON
		FileConfig:   configJSON(`{"query": {"default_max_rows": -1}}`), // bounds violation
	})
	assert.Nil(t, doc)
	out := findingStrings(findings)
	assert.Contains(t, out, "duplicate role")
	assert.Contains(t, out, `role "ghost" is not declared`)
	assert.Contains(t, out, "unexpected EOF")
	assert.Contains(t, out, "must be >= 1")
	assert.Len(t, findings, 4, "every fault reported exactly once, no noise:\n%s", out)
}

// TestValidate_RoleNamedAfterAnOperation_DecodesAsWritten pins the detector's
// ACCEPT path end to end. Every other outcome is a rejection, so a mistake there
// fails loudly; accepting is the only branch where getting it wrong changes
// privileges silently — which is exactly what the withdrawn first attempt did
// (it adopted a pre-v2 document as v2 and handed a role named `select` an INSERT
// it never had). Declining to flag is therefore not enough to assert: check the
// document decodes to the grant the file actually describes.
func TestValidate_RoleNamedAfterAnOperation_DecodesAsWritten(t *testing.T) {
	t.Parallel()

	files := validFiles()
	files[FileRoles] = `{"roles": ["select"]}`
	files[FilePolicies] = `{"tables":{"clicks":{"select":{"select":{"allow_columns":["page"]}}}}}`
	files[FilePipes] = `{}`
	doc, findings := validateBoth(t, files)

	require.False(t, HasErrors(findings), "the readings agree, so this must adopt: %v", findingStrings(findings))
	require.NotNil(t, doc)

	grant, ok := doc.Policy.Tables["clicks"]["select"]
	require.True(t, ok, "the grant must be keyed by the ROLE named select, not by the operation")
	require.NotNil(t, grant.Select, "the inner `select` key is the operation — it must land on the select side")
	assert.Equal(t, []string{"page"}, grant.Select.AllowColumns)
	assert.Nil(t, grant.Insert, "nothing in the document grants insert; reading it as one would be the escalation")
}

// TestValidate_EmptyLegacyOperationBlock pins the exception both .mdx pages
// document: an empty operation block carries no role names, so the layout
// detector abstains and the strict decode reads it as a role literally named
// `select` with neither side set. Which of the two outcomes an operator sees
// depends on roles.json, and the docs claim both — so both are asserted here,
// or the prose can drift away from the code.
func TestValidate_EmptyLegacyOperationBlock(t *testing.T) {
	t.Parallel()

	const legacy = `{"tables":{"clicks":{"select":{}}}}`

	t.Run("role select undeclared — the usual case, an error", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files[FileRoles] = `{"roles": ["viewer"]}`
		files[FilePolicies] = legacy
		files[FilePipes] = `{}`
		doc, findings := validateBoth(t, files)
		require.True(t, HasErrors(findings))
		assert.Nil(t, doc)
		joined := findingStrings(findings)
		assert.Contains(t, joined, `role "select" is not declared in roles.json`)
		assert.NotContains(t, joined, "pre-v2 operation-first layout",
			"an empty block gives the detector nothing to go on — it must abstain, not claim the file is legacy")
		assert.NotContains(t, joined, "grant sets neither select nor insert",
			"the undeclared-role error short-circuits the reference walk, so the warning is never reached — the docs say so")
	})

	t.Run("role select declared — warns and adopts", func(t *testing.T) {
		t.Parallel()
		files := validFiles()
		files[FileRoles] = `{"roles": ["select"]}`
		files[FilePolicies] = legacy
		files[FilePipes] = `{}`
		doc, findings := validateBoth(t, files)
		require.False(t, HasErrors(findings), "%v", findingStrings(findings))
		require.NotNil(t, doc, "the document adopts")
		assert.Contains(t, findingStrings(findings), "grant sets neither select nor insert")
	})
}

// TestValidate_ErrorAndWarningMix pins that a warning is still reported
// alongside an error, and that the error alone decides rejection.
func TestValidate_ErrorAndWarningMix(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FilePolicies] = `{"default_role": "public", "tables": {"clicks": {"admin": {"select": {}}}}}` // warning: admin grant is dead config
	files[FileConfig] = configJSON(`{"schema": {"refresh_interval": 0}}`)                               // error: bounds violation
	doc, findings := validateBoth(t, files)
	assert.Nil(t, doc, "one error rejects the directory even when the rest only warns")
	require.True(t, HasErrors(findings))
	out := findingStrings(findings)
	assert.Contains(t, out, "unconditional bypass")
	assert.Contains(t, out, "schema.refresh_interval: must be in 1-")
	assert.Len(t, findings, 2, "findings:\n%s", out)
}

// FuzzSyntaxGate pins that the hand-rolled pieces of the syntax gate — strict
// decoding and the token-level duplicate-key scan — never panic on arbitrary
// bytes. Hand-edited files are exactly where arbitrary bytes come from.
func FuzzSyntaxGate(f *testing.F) {
	for _, seed := range []string{
		"", "null", "{}", "[]", `{"a":1,"a":2}`, `{"a":[{"b":1,"b":2}]}`,
		`{"pipes": [`, "\xef\xbb\xbf{}", `{"a":"\ud800"}`, `[[[[[[[[`, `{"a"`,
		strings.Repeat(`{"a":`, 100) + "1" + strings.Repeat("}", 100),
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, body string) {
		var roles RolesFile
		_ = decodeStrict([]byte(body), &roles)
		_ = dupKeyFindings(FileRoles, []byte(body))
	})
}

// TestValidate_DocumentGating pins the contract: a Document comes back only
// when no finding is an error.
func TestValidate_DocumentGating(t *testing.T) {
	t.Parallel()
	doc, findings := validateBoth(t, validFiles())
	assert.NotNil(t, doc)
	assert.Empty(t, findings)
	doc, findings = ValidateDir(filepath.Join(t.TempDir(), "nope"))
	assert.Nil(t, doc)
	assert.True(t, HasErrors(findings))
}

// TestReportLegacyPolicyLayout_RoleNamedAfterAnOperation: a role literally named
// after an operation nests a RolePermissions, which looks like an operation map.
// Where the two readings AGREE the v2 decode is accepted; where they DIVERGE the
// document is refused rather than guessed at, because the readings differ on
// which role, which operation, or both — so either guess grants access the file
// never contained. Raised by CodeRabbit on #551, and the divergent case by the
// pre-push reviewer after the first fix guessed v2 and widened a grant.
func TestReportLegacyPolicyLayout_RoleNamedAfterAnOperation(t *testing.T) {
	t.Parallel()

	// Readings agree — role "select" reads the table either way. Accepted.
	for name, doc := range map[string]string{
		"role named select": `{"tables":{"clicks":{"select":{"select":{"allow_columns":["page"]}}}}}`,
		"role named insert": `{"tables":{"clicks":{"insert":{"insert":{"allow_columns":["page"]}}}}}`,
	} {
		v := &validator{}
		assert.False(t, v.reportLegacyPolicyLayout([]byte(doc)), "%s: the readings agree, so the v2 decode is safe", name)
	}

	// Readings diverge — they differ on which role, which operation, or both, so
	// the two-key shapes below mean different grants under each reading and the
	// single-key ones name a different role entirely. Refused, and NOT with the
	// migration message, which would
	// send the operator to convert a file that may already be v2.
	for name, doc := range map[string]string{
		"select block granting a role named insert": `{"tables":{"clicks":{"select":{"select":{"allow_columns":["a"]},"insert":{"allow_columns":["b"]}}}}}`,
		"insert block granting a role named select": `{"tables":{"clicks":{"insert":{"insert":{"allow_columns":["a"]},"select":{"allow_columns":["b"]}}}}}`,
		// Single-key divergent shapes: a write-only role named `select`, and its
		// mirror. These are what a real v2 policy produces, and they carry no
		// same-named key to fall back on — the sub-case whose diagnostic was
		// wrong until the reviewer caught it.
		"select block keyed only by insert": `{"tables":{"clicks":{"select":{"insert":{"allow_columns":["a"]}}}}}`,
		"insert block keyed only by select": `{"tables":{"clicks":{"insert":{"select":{"allow_columns":["a"]}}}}}`,
	} {
		v := &validator{}
		require.True(t, v.reportLegacyPolicyLayout([]byte(doc)), "%s: an ambiguous grant must be refused", name)
		joined := findingStrings(v.findings)
		assert.Contains(t, joined, "ambiguous between the role-first and operation-first layouts", "%s", name)
		assert.NotContains(t, joined, "pre-v2 operation-first layout", "%s: must not claim the file is definitely pre-v2", name)
	}

	// The genuine pre-v2 shape is still caught, with the migration message.
	for name, doc := range map[string]string{
		"operation-first select": `{"tables":{"clicks":{"select":{"viewer":{"allow_columns":["page"]}}}}}`,
		"operation-first insert": `{"tables":{"clicks":{"insert":{"writer":{"allow_columns":["page"]}}}}}`,
		// A real pre-v2 block that happens to carry one operation-named role
		// beside a real one. `operationNamedRoles` bails on the first key that
		// is neither operation, so the real name settles the reading: pre-v2,
		// migration message, not the ambiguity refusal.
		"operation-first with an operation-named role": `{"tables":{"clicks":{"select":{"viewer":{"allow_columns":["page"]},"insert":{"allow_columns":["page"]}}}}}`,
	} {
		v := &validator{}
		require.True(t, v.reportLegacyPolicyLayout([]byte(doc)), "%s", name)
		assert.Contains(t, findingStrings(v.findings), "pre-v2 operation-first layout", "%s", name)
	}
}

// TestValidate_PipeClaimsNoFinding (#938): a pipe that binds token claims is
// legal config and reports nothing — the directory is valid with no finding
// at all. The claims it binds are read off the Document (NamedQuery.Claims),
// which `wavehouse validate` lists.
func TestValidate_PipeClaimsNoFinding(t *testing.T) {
	t.Parallel()
	files := validFiles()
	files[FilePipes] = `{"pipes": [
		{"name": "daily_totals", "sql": "SELECT day FROM orders WHERE tenant_id IN {{ jwt.app_metadata.tenant_ids }} AND owner = {{jwt.sub}} AND day >= {{start}}", "parameters": [{"name": "start", "type": "string", "required": true}], "allowed_roles": ["analyst"]},
		{"name": "plain", "sql": "SELECT 1 LIMIT {{limit:10}}"}
	]}`
	doc, findings := validateBoth(t, files)
	require.NotNil(t, doc, findingStrings(findings))
	assert.Empty(t, findings, findingStrings(findings))
	assert.Equal(t, []string{"app_metadata.tenant_ids", "sub"}, doc.Pipes[0].Claims())
	assert.Empty(t, doc.Pipes[1].Claims())
}
