package settings

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Wave-RF/WaveHouse/pkg/pipes"
	"github.com/Wave-RF/WaveHouse/pkg/policy"
)

// ValidateDir reads, decodes, and checks one directory of the four settings
// files — a flat root, or one tenant's folder of a nested one — in one pass
// and returns every finding it can discover — an operator fixing a
// hand-edited directory wants the whole list, not a fix-rerun-fix loop. No
// side effects: no network, no ClickHouse, nothing written. The Document is
// returned only when no finding is an error (warnings alone leave it usable),
// so what a node adopts is byte-for-byte what was validated — this is the
// single checking path, and every consumer (the `wavehouse validate` CLI,
// boot, a live reload) goes through it, by way of Validate. Callers translate
// the result per their own contract: the CLI exits non-zero, boot refuses to
// start, and a live reload keeps serving the previous good document.
//
// It is ValidateFiles over the directory's bytes, after the checks only a
// directory can fail: that it exists, that each file is a regular file, and
// config.json's permission bits.
func ValidateDir(dir string) (*Document, []Finding) {
	v := &validator{}
	files, ok := v.checkDir(dir)
	if !ok {
		return nil, v.findings
	}
	return v.validateFiles(files)
}

// ValidateFiles is ValidateDir for a directory that exists only in memory:
// the settings files by name (see Files), as a program that writes a
// settings directory holds them before it does. It checks them with the
// rules ValidateDir applies, at the version it applies them, so a writer
// built against this package at the server's release tag can refuse a
// directory the server would refuse before anything reaches disk. The
// findings are ValidateDir's but for the checks that need a directory
// (listed there). Names are read as directory entries are: a dot-prefixed
// name is skipped, any other name not among Files is an unexpected file,
// and a file that is absent or nil is missing.
func ValidateFiles(files map[string][]byte) (*Document, []Finding) {
	v := &validator{}
	present := make(map[string][]byte, len(files))
	// Sorted, as os.ReadDir lists a directory, so the findings come in one
	// order every run.
	for _, name := range slices.Sorted(maps.Keys(files)) {
		switch {
		case strings.HasPrefix(name, "."):
		case !slices.Contains(Files(), name):
			v.unexpected(name, "file")
		case files[name] != nil:
			present[name] = files[name]
		}
	}
	return v.validateFiles(present)
}

// validateFiles is the half of the pass that reads only bytes: every file
// decoded and checked, then the cross-file references. A name absent from
// files is a missing file; one present with nil bytes has been reported by
// checkDir already and is skipped without a second finding.
func (v *validator) validateFiles(files map[string][]byte) (*Document, []Finding) {
	for _, name := range Files() {
		if _, present := files[name]; !present {
			v.errorf(name, "", "missing — every settings file must exist (an empty document is {})")
		}
	}

	doc := &Document{}
	roles, rolesOK := v.parseRoles(files[FileRoles])
	doc.Roles = roles
	doc.Policy = v.parsePolicies(files[FilePolicies])
	doc.Pipes = v.parsePipes(files[FilePipes])
	doc.Config = v.parseConfig(files[FileConfig])

	// Cross-file referential integrity needs a trustworthy registry; when
	// roles.json itself failed, its own finding already says why every
	// reference check would be noise.
	if rolesOK {
		v.checkRoleRefs(roles, doc.Policy, doc.Pipes)
	}

	if HasErrors(v.findings) {
		return nil, v.findings
	}
	return doc, v.findings
}

type validator struct {
	findings []Finding
	// configMode is config.json's permission bits as checkDir found them,
	// zero when it did not get that far; checkSecretsMode reads it.
	configMode os.FileMode
}

func (v *validator) errorf(file, path, format string, args ...any) {
	v.findings = append(v.findings, Finding{Severity: SeverityError, File: file, Path: path, Message: fmt.Sprintf(format, args...)})
}

func (v *validator) warnf(file, path, format string, args ...any) {
	v.findings = append(v.findings, Finding{Severity: SeverityWarning, File: file, Path: path, Message: fmt.Sprintf(format, args...)})
}

// checkDir verifies the directory itself and reads each expected file's bytes;
// a file it does not return is missing, which validateFiles reports — an
// empty deployment writes {} in all four files, so absence always means
// deletion or a wrong path, never "defaults". Any other entry — file or
// subdirectory, JSON or not — is an error: a typoed polices.json silently
// ignored would revert the author's intent, the exact trap strict decoding
// closes for keys. The one exception is dot-prefixed entries (see the loop
// body).
func (v *validator) checkDir(dir string) (map[string][]byte, bool) {
	info, err := os.Stat(dir)
	switch {
	case os.IsNotExist(err):
		v.errorf("", "", "settings directory %q does not exist", dir)
		return nil, false
	case err != nil:
		v.errorf("", "", "settings directory %q: %v", dir, err)
		return nil, false
	case !info.IsDir():
		v.errorf("", "", "settings path %q is not a directory", dir)
		return nil, false
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		v.errorf("", "", "read settings directory %q: %v", dir, err)
		return nil, false
	}

	expected := Files()
	files := map[string][]byte{}
	for _, e := range entries {
		name := e.Name()
		// Dot-prefixed entries are the machinery of atomic writers and
		// editors — Kubernetes ConfigMap mounts publish through `..data`
		// symlink directories, vim keeps `.foo.swp` — so they are the one
		// thing tolerated besides the four files. Everything else unexpected
		// is an error: a stray entry in a control-plane directory is a typo
		// or a leak, never decoration.
		if strings.HasPrefix(name, ".") {
			continue
		}
		if !slices.Contains(expected, name) {
			kind := "file"
			if e.IsDir() {
				kind = "directory"
			}
			v.unexpected(name, kind)
			continue
		}
		if e.IsDir() {
			// A directory squatting on a settings filename would otherwise
			// surface as "missing" — name the real problem. The nil entry
			// marks it handled so exactly one finding is emitted.
			v.errorf(name, "", "is a directory — expected a JSON file")
			files[name] = nil
			continue
		}
		// Clean is redundant after Join but satisfies gosec G304: dir can
		// arrive from CLI args/env (taint sources), unlike config-struct paths.
		path := filepath.Clean(filepath.Join(dir, name))
		// Stat gate before the read: os.ReadFile on a FIFO blocks until a
		// writer connects, which would hang validate (and, later, a reload)
		// with no finding and no exit. Stat follows symlinks, so the
		// symlink-to-regular-file layout Kubernetes ConfigMap mounts use
		// still passes; anything else non-regular is rejected.
		info, err := os.Stat(path)
		switch {
		case err != nil:
			v.errorf(name, "", "stat: %v", err)
			files[name] = nil // handled — don't also report it as missing
			continue
		case !info.Mode().IsRegular():
			v.errorf(name, "", "not a regular file (mode %s) — expected a JSON file", info.Mode().Type())
			files[name] = nil
			continue
		}
		if name == FileConfig {
			v.configMode = info.Mode().Perm()
		}
		data, err := os.ReadFile(path)
		if err != nil {
			v.errorf(name, "", "read: %v", err)
			files[name] = nil
			continue
		}
		files[name] = data
	}
	return files, true
}

// unexpected reports a directory entry (or an in-memory file name) that is
// not one of the four settings files.
func (v *validator) unexpected(name, kind string) {
	v.errorf(name, "", "unexpected %s — the settings directory holds only %s", kind, strings.Join(Files(), ", "))
}

// parseFile runs the shared syntax gate — non-empty, duplicate-key scan,
// strict decode — and reports whether target was populated.
func (v *validator) parseFile(name string, data []byte, target any) bool {
	if data == nil {
		return false // missing/unreadable file, already reported
	}
	if bytes.HasPrefix(data, []byte("\xef\xbb\xbf")) {
		// Notepad and friends prepend this; without the check it surfaces as a
		// cryptic `invalid character 'ï'` decode error.
		v.errorf(name, "", "file begins with a UTF-8 byte order mark — save without BOM")
		return false
	}
	switch strings.TrimSpace(string(data)) {
	case "":
		// An all-whitespace file is what a truncated save looks like; it must
		// never be read as an empty document.
		v.errorf(name, "", "file is empty — not valid JSON; an empty document is {}")
		return false
	case "null":
		// The one well-formed document decodeStrict can't catch: a top-level
		// null decodes into the zero value without error, silently reading as
		// "no settings". (Other non-object roots already fail the decode.)
		v.errorf(name, "", "document is null — an empty document is {}")
		return false
	}
	v.findings = append(v.findings, dupKeyFindings(name, data)...)
	if err := decodeStrict(data, target); err != nil {
		v.errorf(name, "", "%v", err)
		return false
	}
	return true
}

func (v *validator) parseRoles(data []byte) ([]string, bool) {
	var f RolesFile
	if !v.parseFile(FileRoles, data, &f) {
		return nil, false
	}
	seen := map[string]bool{}
	for i, role := range f.Roles {
		path := fmt.Sprintf("roles[%d]", i)
		switch {
		case role == "":
			v.errorf(FileRoles, path, "role name must not be empty")
		case strings.TrimSpace(role) != role:
			v.errorf(FileRoles, path, "role name %q has surrounding whitespace", role)
		case seen[role]:
			v.errorf(FileRoles, path, "duplicate role %q", role)
		}
		seen[role] = true
	}
	return f.Roles, true
}

// parsePolicies returns nil for an empty document: no policy, fail closed —
// the same semantics as a deleted policy in the store. That state is legal
// but flagged with a warning: the total lockout should announce itself at
// validation time, not be discovered one 403 at a time.
func (v *validator) parsePolicies(data []byte) *policy.Policy {
	// Run the layout check first: a pre-v2 document decodes into either a
	// baffling "unknown field" error or, for an empty operation block, a silent
	// no-op grant. Neither says "your file is the old shape".
	if v.reportLegacyPolicyLayout(data) {
		return nil
	}
	var p policy.Policy
	if !v.parseFile(FilePolicies, data, &p) {
		return nil
	}
	if p.DefaultRole == "" && p.AdminRole == "" && len(p.Tables) == 0 {
		v.warnf(FilePolicies, "", "empty document — no policy; every request will be denied (fail closed)")
		return nil
	}
	if err := policy.Validate(&p); err != nil {
		v.errorf(FilePolicies, "", "%v", err)
	}
	return &p
}

// selectPermFields and insertPermFields are the JSON field names of
// policy.SelectPermissions and policy.InsertPermissions. They exist only to tell
// a v2 operation block apart from a pre-v2 map of role grants; keep them in sync
// with those structs (a stale entry costs a missed diagnostic, never a wrong
// decode — strict decoding still owns correctness).
var (
	selectPermFields = map[string]bool{
		"allow_columns": true, "deny_columns": true, "filter": true,
		"allowed_aggregations": true, "denied_aggregations": true,
		"max_rows": true, "max_execution_time": true,
		"max_rows_to_read": true, "max_memory_usage": true,
	}
	insertPermFields = map[string]bool{
		"allow_columns": true, "deny_columns": true, "check": true,
	}
)

// reportLegacyPolicyLayout detects the pre-v2 operation-first layout —
// tables.<table>.select.<role> — and reports it as one clear finding, returning
// true when it did. In v2 the nesting is tables.<table>.<role>.select, so an old
// document's "select" block is a map of role names to grant objects rather than
// the permission object v2 expects.
//
// The evidence required is deliberately strong: a non-empty object under
// "select"/"insert" whose every value is itself an object and none of whose keys
// is a v2 permission field.
//
// A role literally NAMED after an operation is the hard case, because its v2
// grant nests {"select": …}/{"insert": …} — which looks like an operation map.
// Two sub-cases, and they are not alike:
//
//   - inner keys are exactly the SAME operation (select.select): the v1 and v2
//     readings mean the same thing — role "select" reads this table either way —
//     so accepting the v2 reading is free.
//   - inner keys include the OTHER operation (select.insert): the readings
//     DIVERGE — they differ on which role, which operation, or both. Guessing
//     either way silently grants access the file never contained (for
//     select.insert: v1 means a read-only role `insert`, v2 a write-only role
//     `select`), so this refuses to guess and errors.
//
// A malformed document is left alone; the JSON parse error is the better message.
func (v *validator) reportLegacyPolicyLayout(data []byte) bool {
	var doc struct {
		Tables map[string]map[string]json.RawMessage `json:"tables"`
	}
	if json.Unmarshal(data, &doc) != nil {
		return false
	}
	// Sorted so a document with two legacy tables names the same one every run —
	// map order would make the finding nondeterministic. Matches parseConfig's
	// convention further down this file.
	for _, table := range slices.Sorted(maps.Keys(doc.Tables)) {
		tp := doc.Tables[table]
		for _, op := range []string{"select", "insert"} {
			raw, ok := tp[op]
			if !ok {
				continue
			}
			fields := selectPermFields
			if op == "insert" {
				fields = insertPermFields
			}
			if !looksLikeRoleMap(raw, fields) {
				continue
			}
			if same, divergent := operationNamedRoles(raw, op); same {
				// Both readings agree; the v2 decode is safe.
				continue
			} else if divergent {
				v.errorf(FilePolicies, fmt.Sprintf("tables.%s.%s", table, op),
					"ambiguous between the role-first and operation-first layouts: every key under tables.%s.%s is an operation name, so pre-v2 those keys are role names under the %[2]q operation, and v2 they are operations under a role named %[2]q — different access either way. Rename the role",
					table, op)
				return true
			}
			v.errorf(FilePolicies, fmt.Sprintf("tables.%s.%s", table, op),
				"pre-v2 operation-first layout (tables.%s.%s.<role>); v2 is role-first (tables.%s.<role>.%s) — see wavehouse.dev/access-control#migrating-from-the-operation-first-layout",
				table, op, table, op)
			return true
		}
	}
	return false
}

// operationNamedRoles classifies an operation block whose keys are all operation
// names — the shape a role literally named "select"/"insert" produces under v2.
//
//   - same: the only key is op itself (select.select). Both readings assign the
//     identical (role=op, operation=op, perms) triple. They cannot diverge on
//     the perms either: v2's field sets are strict subsets of v1's, so a grant
//     that would decode differently fails the strict decode anyway.
//   - divergent: a key names the OTHER operation (select.insert), with or
//     without op itself. The readings then differ on which role, which
//     operation, or both — so the caller must refuse rather than pick one.
//
// Both false means the block is an ordinary role map and the legacy heuristic
// stands.
func operationNamedRoles(raw json.RawMessage, op string) (same, divergent bool) {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) == 0 {
		return false, false
	}
	other := "insert"
	if op == "insert" {
		other = "select"
	}
	sawOther := false
	for k := range obj {
		switch k {
		case op:
		case other:
			sawOther = true
		default:
			return false, false // a real role name: an ordinary role map
		}
	}
	return !sawOther, sawOther
}

// looksLikeRoleMap reports whether raw is a non-empty JSON object that reads as
// a map of role name → grant object rather than as an operation's permission
// object (whose keys would be in fields).
func looksLikeRoleMap(raw json.RawMessage, fields map[string]bool) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(raw, &obj) != nil || len(obj) == 0 {
		return false
	}
	// A key that names a permission field (columns, filter, limit, …) means this
	// is the operation's own permission object, not a map of roles; and every
	// value must itself be an object, as a grant is. Blocks whose keys are all
	// operation names — what a role literally NAMED "select"/"insert" nests
	// under v2 — do read as role maps here, by design: the caller hands those to
	// operationNamedRoles, which accepts the ones whose two readings agree and
	// refuses the ones that diverge rather than picking a winner.
	for k, val := range obj {
		if fields[k] {
			return false
		}
		if len(bytes.TrimSpace(val)) == 0 || bytes.TrimSpace(val)[0] != '{' {
			return false
		}
	}
	return true
}

// validParamType reports whether t is a documented ParamDef.Type ("" =
// unspecified). A switch rather than a package-level slice so the set is
// genuinely constant.
func validParamType(t string) bool {
	switch t {
	case "", "string", "number", "boolean", "array":
		return true
	}
	return false
}

func (v *validator) parsePipes(data []byte) []pipes.NamedQuery {
	var f PipesFile
	if !v.parseFile(FilePipes, data, &f) {
		return nil
	}
	seen := map[string]bool{}
	for i, q := range f.Pipes {
		path := fmt.Sprintf("pipes[%d]", i)
		switch {
		case q.Name == "":
			v.errorf(FilePipes, path, "pipe name must not be empty")
		case seen[q.Name]:
			v.errorf(FilePipes, path, "duplicate pipe %q", q.Name)
		}
		seen[q.Name] = true
		if strings.TrimSpace(q.SQL) == "" {
			v.errorf(FilePipes, path+".sql", "pipe SQL must not be empty")
		}
		// A placeholder the binder would not recognize reaches ClickHouse as
		// literal text, and a parameter named jwt would read as a
		// request-supplied claim: rejected on every adoption, like a malformed
		// policy template. The claims a pipe binds are legal config, not a
		// finding: `wavehouse validate` lists them off the Document
		// (NamedQuery.Claims) for a reviewer of the file.
		if err := q.CheckTemplate(); err != nil {
			v.errorf(FilePipes, path+".sql", "%v", err)
		}
		seenParams := map[string]bool{}
		for j, param := range q.Parameters {
			ppath := fmt.Sprintf("%s.parameters[%d]", path, j)
			switch {
			case param.Name == "":
				v.errorf(FilePipes, ppath, "parameter name must not be empty")
			case seenParams[param.Name]:
				v.errorf(FilePipes, ppath, "duplicate parameter %q", param.Name)
			case param.Name == pipes.ReservedParam:
				v.errorf(FilePipes, ppath, "parameter name %q is reserved — {{ jwt.<path> }} reads a claim of the caller's token", param.Name)
			}
			seenParams[param.Name] = true
			if !validParamType(param.Type) {
				v.errorf(FilePipes, ppath+".type", "unknown type %q — expected one of string, number, boolean, array", param.Type)
			}
			if param.Required && param.Default != nil {
				v.warnf(FilePipes, ppath, "default on a required parameter is never used")
			}
		}
	}
	return f.Pipes
}

// checkIDField rejects an id_field value that could never match a JSON key:
// empty or whitespace-only (the author wrote a value that names nothing) and
// surrounding whitespace (an exact-match lookup would silently miss every
// row). nil is the caller's concern — required at the top level, inherit in
// a table override. Interior whitespace stays legal: "click id" is a valid
// JSON key.
func (v *validator) checkIDField(path string, val *string) {
	if val == nil {
		return
	}
	switch {
	case strings.TrimSpace(*val) == "":
		v.errorf(FileConfig, path, "must not be empty")
	case strings.TrimSpace(*val) != *val:
		v.errorf(FileConfig, path, "id_field %q has surrounding whitespace", *val)
	}
}

// checkRetention rejects a dedupe retention that is not a duration, is
// negative, or is finite but shorter than MinDedupeRetention. The short one
// is refused rather than raised to the minimum, so the file never means
// something other than what it says. nil is valid: forever at the tenant
// level, inherited at the table level.
func (v *validator) checkRetention(path string, val *string) {
	if val == nil {
		return
	}
	d, err := time.ParseDuration(*val)
	switch {
	case err != nil:
		v.errorf(FileConfig, path, "must be a duration such as \"720h\", or \"0\" to keep ids forever, got %q", *val)
	case d < 0:
		v.errorf(FileConfig, path, "must not be negative, got %q", *val)
	case d > 0 && d < MinDedupeRetention:
		v.errorf(FileConfig, path, "%q is shorter than the ingest queue's %s duplicate window: an id re-sent after it expires but inside the window would be dropped by the queue while the client is told it was accepted — use at least %q, or \"0\" to keep ids forever", *val, MinDedupeRetention, MinDedupeRetention.String())
	}
}

// checkTableName rejects a per-table override key that could never match a
// table: empty, or carrying surrounding whitespace. Shared by the dedupe and
// dlq override maps.
func (v *validator) checkTableName(mapPath, table string) {
	switch {
	case table == "":
		v.errorf(FileConfig, mapPath, "table name must not be empty")
	case strings.TrimSpace(table) != table:
		v.errorf(FileConfig, mapPath+"."+table, "table name %q has surrounding whitespace", table)
	}
}

// maxSeconds, maxMillis and maxMinutes bound the integer duration keys: a
// larger count overflows the time.Duration the server converts it to,
// wrapping to a duration nothing asked for (a clickhouse.insert_timeout of
// 36028797018963969 seconds would wrap to one second), so it is refused.
const (
	maxSeconds = math.MaxInt64 / int64(time.Second)
	maxMillis  = math.MaxInt64 / int64(time.Millisecond)
	maxMinutes = math.MaxInt64 / int64(time.Minute)
)

// checkClickHouse validates the connection wiring: every field required, the
// native address a host:port, the HTTP port in range, the scheme http or
// https, and the timeout positive. Reachability is deliberately not checked
// — Validate is pure, and adoption is unconditional; an unreachable address
// surfaces through schema discovery and /readyz like any other outage.
func (v *validator) checkClickHouse(ch *ClickHouseConfig) {
	if ch.Addr == nil {
		v.required("clickhouse.addr")
	} else if host, port, err := net.SplitHostPort(*ch.Addr); err != nil || host == "" || port == "" {
		v.errorf(FileConfig, "clickhouse.addr", "must be host:port, got %q", *ch.Addr)
	}
	if ch.HTTPPort == nil {
		v.required("clickhouse.http_port")
	} else if *ch.HTTPPort < 1 || *ch.HTTPPort > 65535 {
		v.errorf(FileConfig, "clickhouse.http_port", "must be in 1-65535, got %d", *ch.HTTPPort)
	}
	if ch.HTTPScheme == nil {
		v.required("clickhouse.http_scheme")
	} else if *ch.HTTPScheme != "http" && *ch.HTTPScheme != "https" {
		v.errorf(FileConfig, "clickhouse.http_scheme", "must be \"http\" or \"https\", got %q", *ch.HTTPScheme)
	}
	for _, f := range []struct {
		path string
		val  *string
	}{{"clickhouse.database", ch.Database}, {"clickhouse.username", ch.Username}} {
		path, val := f.path, f.val
		if val == nil {
			v.required(path)
		} else if strings.TrimSpace(*val) == "" {
			v.errorf(FileConfig, path, "must not be empty")
		}
	}
	// Required like every key, but empty is a value: a passwordless user.
	if ch.Password == nil {
		v.required("clickhouse.password")
	}
	if ch.QueryTimeout == nil {
		v.required("clickhouse.query_timeout")
	} else if *ch.QueryTimeout < 1 || int64(*ch.QueryTimeout) > maxSeconds {
		v.errorf(FileConfig, "clickhouse.query_timeout", "must be in 1-%d seconds, got %d", maxSeconds, *ch.QueryTimeout)
	}
	if ch.InsertTimeout == nil {
		v.required("clickhouse.insert_timeout")
	} else if *ch.InsertTimeout < 1 || int64(*ch.InsertTimeout) > maxSeconds {
		v.errorf(FileConfig, "clickhouse.insert_timeout", "must be in 1-%d seconds, got %d", maxSeconds, *ch.InsertTimeout)
	}
	if ch.TLS == nil {
		v.required("clickhouse.tls")
	} else {
		v.checkClickHouseTLS(ch.TLS)
	}
	if ch.Headers == nil {
		v.required("clickhouse.headers")
	} else {
		v.checkClickHouseHeaders(ch.Headers)
	}
	v.checkClickHousePool(ch)
	// Both hops reach the same host, and each carries the credentials in the
	// clear without TLS — the HTTP one on every query and insert, the native
	// one in its handshake — so encrypting one alone is almost certainly not
	// what the operator meant. One warning per direction.
	if ch.TLS != nil && ch.TLS.Enabled != nil && ch.HTTPScheme != nil {
		switch {
		case *ch.TLS.Enabled && *ch.HTTPScheme == "http":
			v.warnf(FileConfig, "clickhouse.http_scheme", "clickhouse.tls.enabled is on but this HTTP hop is plaintext, and it carries the ClickHouse credentials on every query and insert")
		case !*ch.TLS.Enabled && *ch.HTTPScheme == "https":
			v.warnf(FileConfig, "clickhouse.tls.enabled", "clickhouse.http_scheme is https but the native hop is plaintext, and its handshake carries the ClickHouse password")
		}
	}
}

// checkClickHouseTLS checks the block's shape. The paths are not opened:
// Validate is pure and also runs on the control plane, where the files need
// not exist; an unreadable file fails where the connection is built.
func (v *validator) checkClickHouseTLS(t *ClickHouseTLS) {
	// Slices, not maps: the findings come out in document order every run.
	for _, f := range []struct {
		path string
		val  *bool
	}{{"clickhouse.tls.enabled", t.Enabled}, {"clickhouse.tls.insecure_skip_verify", t.InsecureSkipVerify}} {
		if f.val == nil {
			v.required(f.path)
		}
	}
	for _, f := range []struct {
		path string
		val  *string
	}{{"clickhouse.tls.ca_file", t.CAFile}, {"clickhouse.tls.cert_file", t.CertFile}, {"clickhouse.tls.key_file", t.KeyFile}, {"clickhouse.tls.server_name", t.ServerName}} {
		if f.val == nil {
			v.required(f.path)
		}
	}
	if t.CertFile != nil && t.KeyFile != nil && (*t.CertFile == "") != (*t.KeyFile == "") {
		v.errorf(FileConfig, "clickhouse.tls.cert_file", "cert_file and key_file must be set together")
	}
	if t.InsecureSkipVerify != nil && *t.InsecureSkipVerify {
		v.warnf(FileConfig, "clickhouse.tls.insecure_skip_verify", "certificate verification is off: the ClickHouse hops accept any certificate")
	}
}

// reservedHeaders are the HTTP-interface request headers that carry
// ClickHouse credentials: the two WaveHouse sets itself, and Authorization,
// which ClickHouse's HTTP interface reads as Basic credentials.
var reservedHeaders = []string{"X-ClickHouse-User", "X-ClickHouse-Key", "Authorization"}

// checkClickHouseHeaders checks each header's shape and, case-insensitively
// as HTTP compares names, that it is not one that carries credentials and
// that no two entries spell the same name: the consumers apply the map
// with Header.Set, which canonicalizes, so two spellings would be one
// header with whichever value came last.
func (v *validator) checkClickHouseHeaders(headers map[string]string) {
	seen := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		value := headers[name]
		path := "clickhouse.headers." + name
		switch canonical := http.CanonicalHeaderKey(name); {
		case !validHeaderName(name):
			v.errorf(FileConfig, path, "not a valid HTTP header name")
		case slices.ContainsFunc(reservedHeaders, func(r string) bool { return strings.EqualFold(r, name) }):
			v.errorf(FileConfig, path, "carries ClickHouse credentials, which come from clickhouse.username and clickhouse.password")
		case seen[canonical] != "":
			v.errorf(FileConfig, path, "spells the same header as %q; names are case-insensitive", seen[canonical])
		default:
			seen[canonical] = name
		}
		if !validHeaderValue(value) {
			v.errorf(FileConfig, path, "not a valid HTTP header value")
		}
	}
}

// validHeaderName reports whether name is an HTTP field name: a non-empty
// RFC 9110 token, printable ASCII minus the delimiters. The same rule
// net/http applies when it writes a request, spelled out here so Validate
// refuses at validation time what the client would refuse at send time.
func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		c := name[i]
		if c <= ' ' || c >= 0x7f || strings.IndexByte("\"(),/:;<=>?@[\\]{}", c) >= 0 {
			return false
		}
	}
	return true
}

// validHeaderValue reports whether value can be sent as an HTTP field
// value: no line breaks or other control characters (a tab is allowed),
// and no DEL; bytes above ASCII pass, as net/http lets them through.
func validHeaderValue(value string) bool {
	for i := range len(value) {
		c := value[i]
		if (c < ' ' && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

// checkClickHousePool checks the native pool's sizes: each >= 1, so the
// driver never substitutes its own defaults for a zero, and open >= idle.
func (v *validator) checkClickHousePool(ch *ClickHouseConfig) {
	for _, f := range []struct {
		path string
		val  *int
	}{{"clickhouse.max_open_conns", ch.MaxOpenConns}, {"clickhouse.max_idle_conns", ch.MaxIdleConns}} {
		path, val := f.path, f.val
		if val == nil {
			v.required(path)
		} else if *val < 1 {
			v.errorf(FileConfig, path, "must be >= 1, got %d", *val)
		}
	}
	if ch.MaxOpenConns != nil && ch.MaxIdleConns != nil && *ch.MaxOpenConns < *ch.MaxIdleConns {
		v.errorf(FileConfig, "clickhouse.max_open_conns", "must be >= clickhouse.max_idle_conns (%d), got %d", *ch.MaxIdleConns, *ch.MaxOpenConns)
	}
}

// checkSecretsMode warns when config.json carries a secret that every user
// can read. Only the others bit counts: the server's group is a legitimate
// reader (a Kubernetes Secret volume with defaultMode 0400 under fsGroup is
// 0440; fsGroup only adds group-read, so the default 0644 stays
// world-readable), and the file
// is routinely owned by a user other than the server's. A warning, not an
// error: refusing the file would break those deployments rather than
// protect them, and the seed's secrets are empty, so a fresh directory is
// quiet. Windows modes carry no such bits.
func (v *validator) checkSecretsMode(c TenantConfig) {
	if runtime.GOOS == "windows" || v.configMode&0o004 == 0 {
		return
	}
	var keys []string
	if ch := c.ClickHouse; ch != nil && ch.Password != nil && *ch.Password != "" {
		keys = append(keys, "clickhouse.password")
	}
	if a := c.Auth; a != nil && a.JWTSecret != nil && *a.JWTSecret != "" {
		keys = append(keys, "auth.jwt_secret")
	}
	if len(keys) == 0 {
		return
	}
	v.warnf(FileConfig, "", "carries %s but is world-readable (mode %04o): restrict it to the server's user or group", strings.Join(keys, " and "), v.configMode)
}

// required reports a missing key. Every top-level tunable is required so the
// adopted snapshot never depends on a value the files don't state. The
// message says what is wrong and no more: findings reach a writer through
// ValidateFiles and an operator through the reload response as well as the
// CLI, and only the CLI can tell its reader what command to run.
func (v *validator) required(path string) {
	v.errorf(FileConfig, path, "required — config.json has no defaults, every key is set explicitly")
}

// checkTokenClaim refuses an expected claim value with whitespace around it:
// the claim is compared exactly, so it would refuse every token.
func (v *validator) checkTokenClaim(path, want string) {
	if strings.TrimSpace(want) != want {
		v.errorf(FileConfig, path, "must have no surrounding whitespace, got %q", want)
	}
}

func (v *validator) parseConfig(data []byte) TenantConfig {
	var c TenantConfig
	if !v.parseFile(FileConfig, data, &c) {
		// Not swallowed: parseFile already recorded the error finding. The
		// zero value just lets the one-pass sweep continue through the other
		// files; the document is discarded whenever any error exists.
		return TenantConfig{}
	}
	if ch := c.ClickHouse; ch == nil {
		v.required("clickhouse")
	} else {
		v.checkClickHouse(ch)
	}
	if a := c.Auth; a == nil {
		v.required("auth")
	} else {
		if a.JWKSURL == nil {
			v.required("auth.jwks_url")
		} else if *a.JWKSURL != "" {
			u, err := url.Parse(*a.JWKSURL)
			switch {
			case err != nil:
				v.errorf(FileConfig, "auth.jwks_url", "not a valid URL: %v", err)
			case (u.Scheme != "http" && u.Scheme != "https") || u.Host == "":
				v.errorf(FileConfig, "auth.jwks_url", "must be an absolute http(s) URL, got %q", *a.JWKSURL)
			}
		}
		if a.RoleClaim == nil {
			v.required("auth.role_claim")
		} else if strings.TrimSpace(*a.RoleClaim) == "" || strings.TrimSpace(*a.RoleClaim) != *a.RoleClaim {
			v.errorf(FileConfig, "auth.role_claim", "must be a non-empty claim path with no surrounding whitespace, got %q", *a.RoleClaim)
		}
		// Required like every key, but empty is a posture: with no JWKS URL
		// either, no token validates and the tenant is as public as its
		// policy's default_role — valid (the seed ships so), which boot
		// warns about per tenant.
		switch {
		case a.JWTSecret == nil:
			v.required("auth.jwt_secret")
		case a.JWKSURL != nil && *a.JWKSURL != "" && *a.JWTSecret != "":
			v.warnf(FileConfig, "auth.jwt_secret", "ignored while auth.jwks_url is set: JWKS is the sole verifier")
		}
		// Required like every key, and empty checks nothing: some providers
		// mint access tokens with no aud at all, so an empty audience under
		// a JWKS URL is a warning, not an error. Under the HMAC secret the
		// key is the tenant's own, so it is not even that.
		if a.Audience == nil {
			v.required("auth.audience")
		} else {
			v.checkTokenClaim("auth.audience", *a.Audience)
			if *a.Audience == "" && a.JWKSURL != nil && *a.JWKSURL != "" {
				v.warnf(FileConfig, "auth.audience", "empty while auth.jwks_url is set: a token the identity provider issued for any other application is accepted")
			}
		}
		if a.Issuer == nil {
			v.required("auth.issuer")
		} else {
			v.checkTokenClaim("auth.issuer", *a.Issuer)
		}
	}
	v.checkSecretsMode(c)
	if d := c.Dedupe; d == nil {
		v.required("dedupe")
	} else {
		if d.Enabled == nil {
			v.required("dedupe.enabled")
		}
		if d.IDField == nil {
			v.required("dedupe.id_field")
		}
		if d.RequireID == nil {
			v.required("dedupe.require_id")
		}
		v.checkIDField("dedupe.id_field", d.IDField)
		v.checkRetention("dedupe.retention", d.Retention)
		// Sorted iteration keeps finding order deterministic across runs.
		for _, table := range slices.Sorted(maps.Keys(d.Tables)) {
			td := d.Tables[table]
			path := "dedupe.tables." + table
			v.checkTableName("dedupe.tables", table)
			v.checkIDField(path+".id_field", td.IDField)
			v.checkRetention(path+".retention", td.Retention)
			if td.IDField == nil && td.RequireID == nil && td.Retention == nil {
				v.warnf(FileConfig, path, "override sets nothing — remove it, or set id_field, require_id or retention")
			}
		}
	}
	if d := c.DLQ; d == nil {
		v.required("dlq")
	} else {
		if d.Enabled == nil {
			v.required("dlq.enabled")
		}
		for _, table := range slices.Sorted(maps.Keys(d.Tables)) {
			path := "dlq.tables." + table
			v.checkTableName("dlq.tables", table)
			if d.Tables[table].Enabled == nil {
				v.warnf(FileConfig, path, "override sets nothing — remove it, or set enabled")
			}
		}
	}
	if i := c.Ingest; i == nil {
		v.required("ingest")
	} else {
		if i.MaxBatchBytes == nil {
			v.required("ingest.max_batch_bytes")
		} else if *i.MaxBatchBytes < 1 {
			v.errorf(FileConfig, "ingest.max_batch_bytes", "must be >= 1 byte, got %d", *i.MaxBatchBytes)
		}
		if i.MaxBatchWaitMS == nil {
			v.required("ingest.max_batch_wait_ms")
		} else if *i.MaxBatchWaitMS < 1 || int64(*i.MaxBatchWaitMS) > maxMillis {
			v.errorf(FileConfig, "ingest.max_batch_wait_ms", "must be in 1-%d ms, got %d", maxMillis, *i.MaxBatchWaitMS)
		}
		if i.RetryBackoffMax == nil {
			v.required("ingest.retry_backoff_max")
		} else if *i.RetryBackoffMax < 1 || int64(*i.RetryBackoffMax) > maxSeconds {
			v.errorf(FileConfig, "ingest.retry_backoff_max", "must be in 1-%d seconds, got %d", maxSeconds, *i.RetryBackoffMax)
		}
		if p := i.ParseTimeout; p != nil && (*p < 1 || int64(*p) > maxSeconds) {
			v.errorf(FileConfig, "ingest.parse_timeout", "must be in 1-%d seconds, got %d", maxSeconds, *p)
		}
	}
	if q := c.Query; q == nil {
		v.required("query")
	} else {
		if q.DefaultMaxRows == nil {
			v.required("query.default_max_rows")
		} else if *q.DefaultMaxRows < 1 {
			v.errorf(FileConfig, "query.default_max_rows", "must be >= 1, got %d", *q.DefaultMaxRows)
		}
		if q.TimestampBucketSeconds == nil {
			v.required("query.timestamp_bucket_seconds")
		} else if *q.TimestampBucketSeconds < 0 || int64(*q.TimestampBucketSeconds) > maxSeconds {
			v.errorf(FileConfig, "query.timestamp_bucket_seconds", "must be in 0-%d seconds (0 disables bucketing), got %d", maxSeconds, *q.TimestampBucketSeconds)
		}
	}
	if s := c.Schema; s == nil {
		v.required("schema")
	} else if s.RefreshInterval == nil {
		v.required("schema.refresh_interval")
	} else if *s.RefreshInterval < 1 || int64(*s.RefreshInterval) > maxSeconds {
		v.errorf(FileConfig, "schema.refresh_interval", "must be in 1-%d seconds, got %d", maxSeconds, *s.RefreshInterval)
	}
	if s := c.Stream; s == nil {
		v.required("stream")
	} else {
		if s.KeepaliveInterval == nil {
			v.required("stream.keepalive_interval")
		} else if *s.KeepaliveInterval < 1 || int64(*s.KeepaliveInterval) > maxSeconds {
			v.errorf(FileConfig, "stream.keepalive_interval", "must be in 1-%d seconds, got %d", maxSeconds, *s.KeepaliveInterval)
		}
		if s.KeepaliveBuckets == nil {
			v.required("stream.keepalive_buckets")
		} else if *s.KeepaliveBuckets < 1 || *s.KeepaliveBuckets > MaxKeepaliveBuckets {
			v.errorf(FileConfig, "stream.keepalive_buckets", "must be in 1-%d, got %d", MaxKeepaliveBuckets, *s.KeepaliveBuckets)
		}
		if s.GapWindowMinutes == nil {
			v.required("stream.gap_window_minutes")
		} else if *s.GapWindowMinutes < 0 || int64(*s.GapWindowMinutes) > maxMinutes {
			v.errorf(FileConfig, "stream.gap_window_minutes", "must be in 0-%d minutes, got %d", maxMinutes, *s.GapWindowMinutes)
		}
		if s.SubscriberQueue == nil {
			v.required("stream.subscriber_queue")
		} else if *s.SubscriberQueue < 1 || *s.SubscriberQueue > MaxSubscriberQueue {
			v.errorf(FileConfig, "stream.subscriber_queue", "must be in 1-%d, got %d", MaxSubscriberQueue, *s.SubscriberQueue)
		}
	}

	if m := c.MQ; m == nil {
		v.required("mq")
	} else if m.MaxBytesGB == nil {
		v.required("mq.max_bytes_gb")
	} else if *m.MaxBytesGB < 1 {
		v.errorf(FileConfig, "mq.max_bytes_gb", "must be >= 1 GB, got %d", *m.MaxBytesGB)
	}

	switch co := c.CORS; {
	case co == nil:
		v.required("cors")
	case co.AllowedOrigins == nil:
		v.required("cors.allowed_origins")
	default:
		for i, origin := range co.AllowedOrigins {
			if strings.TrimSpace(origin) == "" {
				v.errorf(FileConfig, fmt.Sprintf("cors.allowed_origins[%d]", i), "origin must not be empty")
			}
		}
	}
	return c
}

// checkRoleRefs enforces referential integrity against the roles.json
// registry: every role a policy or pipe references must be declared. The
// effective admin role is the exception — it is compiled-in (policy.AdminRole
// defaults it to "admin") and an unconditional bypass, so a grant scoping it
// is dead config worth a warning, not a registry lookup.
func (v *validator) checkRoleRefs(roles []string, p *policy.Policy, queries []pipes.NamedQuery) {
	declared := map[string]bool{}
	for _, r := range roles {
		declared[r] = true
	}
	// AdminRole(nil) is "" — with no policy nothing matches the admin branch.
	admin := policy.AdminRole(p)

	if p != nil {
		if p.DefaultRole != "" && !declared[p.DefaultRole] {
			v.errorf(FilePolicies, "default_role", "role %q is not declared in %s", p.DefaultRole, FileRoles)
		}
		if p.AdminRole != "" && !declared[p.AdminRole] {
			v.errorf(FilePolicies, "admin_role", "role %q is not declared in %s", p.AdminRole, FileRoles)
		}
		if policy.DefaultRoleGrantsAdmin(p) {
			v.warnf(FilePolicies, "default_role", "default_role equals the admin role — every roleless request gets full admin; avoid outside local dev")
		}
		for table, tp := range p.Tables {
			for role, grant := range tp {
				path := fmt.Sprintf("tables.%s.%s", table, role)
				if role == "" {
					v.errorf(FilePolicies, path, "grant role must not be empty — an empty role matches no request")
					continue
				}
				if role == admin {
					v.warnf(FilePolicies, path, "admin is an unconditional bypass — this grant has no effect")
					continue
				}
				if !declared[role] {
					v.errorf(FilePolicies, path, "role %q is not declared in %s", role, FileRoles)
					continue
				}
				// A grant with neither operation authorizes nothing. Legal, but
				// almost always a half-finished edit — and the shape a pre-v2
				// `"select": {}` block silently decodes into, which the layout
				// detector cannot flag. Say so rather than let it read as a grant.
				if grant.Select == nil && grant.Insert == nil {
					v.warnf(FilePolicies, path, "grant sets neither select nor insert — this role gets no access to the table")
				}
			}
		}
	}

	for i, q := range queries {
		for j, role := range q.AllowedRoles {
			path := fmt.Sprintf("pipes[%d].allowed_roles[%d]", i, j)
			if role == "" {
				v.errorf(FilePipes, path, "role must not be empty — an empty allowlist entry authorizes nobody")
				continue
			}
			// role is non-empty here, so this can't false-match the ""
			// AdminRole(nil) returns when there is no policy.
			if role == admin {
				v.warnf(FilePipes, path, "the admin role can always execute pipes — listing it is redundant")
				continue
			}
			if !declared[role] {
				v.errorf(FilePipes, path, "role %q is not declared in %s", role, FileRoles)
			}
		}
	}
}
