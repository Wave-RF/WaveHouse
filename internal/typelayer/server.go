package typelayer

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"

	"github.com/wave-rf/chtypes/go/v2/chtypes"
)

// This file is where a tenant's schemas get their library and their server.
//
// Every schema of a tenant compiles on a chtypes server handle built from the
// tenant's discovered server zone (newServer), or from that of its columns where
// discovery found another (TableSchema.ColumnsTimezone). A schema on a server binds that
// zone, as a table on the server does: its zone-less DateTime and DateTime64
// columns, and what an expression computes with them (toHour(ts)). What a session
// reads, a time without a zone, a literal, timezone(), is in the server's zone, or in
// the one that the profile of the tenant's user sets: then every parse and filter
// names it (compiled.userTZ). Tenants in different zones are served side by side
// from one process.
//
// No chtypes.Setup is made: the image zone is the library's default, UTC, and
// nothing compiled here reads it, since every schema is on a server.

// openLine resolves the library for serverVersion's line. A non-empty cause is
// why the tenant cannot be served: no loadable artifact for the line (the
// SDK's own message, with its CHTYPES_ARTIFACT_* code), or a fetch that failed
// or a cache chtypes cannot use, unwritable or unreadable after boot
// (fetchCause). The tenant's next Bind tries again. standing is
// Unavailable.Standing: with autofetch off nothing installs a line but an
// operator, and with it on the registry may answer that chtypes publishes no
// such line, which is not a fetch that failed.
func (e *Engine) openLine(serverVersion string) (lib *chtypes.Library, cause string, standing bool) {
	line := versionLine(serverVersion)
	if lib, ok := e.libs.Load(line); ok {
		return lib.(*chtypes.Library), "", false
	}
	missing := installedCause(e.reg, line)
	if missing != "" && !e.autoFetch {
		return nil, missing, true
	}
	lib, err := e.open(e.ctx, line)
	if err != nil {
		cause = err.Error()
		if missing != "" && installedCause(e.reg, line) != "" {
			cause = fetchCause(line, err)
		}
		return nil, cause, !e.autoFetch || errors.Is(err, chtypes.ErrArtifactUnpublished)
	}
	e.libs.Store(line, lib)
	return lib, "", false
}

// newServer describes the tenant's server to lib: its zone, and nothing else.
// The library validates the zone, so a name it cannot load (ClickHouse code
// 36) is the tenant's cause, and so is the user's zone, userTZ, if that is
// another. Settings stay unset, and Macros nil (unknown):
// every table compiles on neutralEngine, so no Replicated engine reads one.
func newServer(lib *chtypes.Library, tz, userTZ string) (*chtypes.Server, string) {
	if userTZ != tz {
		user, cause := newServer(lib, userTZ, userTZ)
		if cause != "" {
			return nil, cause
		}
		_ = user.Close()
	}
	srv, err := lib.NewServer(chtypes.ServerProfile{Timezone: tz})
	if err != nil {
		return nil, fmt.Sprintf("ClickHouse reports time zone %q, which chtypes cannot serve: %s", tz, err)
	}
	return srv, ""
}

// fetchCause is the cause when the open of a line that was not installed
// failed and left it uninstalled: the fetch failed, or chtypes cannot use its
// cache (CHTYPES_CACHE_UNUSABLE), whether it cannot be written or became
// unreadable after boot, which fails before any fetch starts.
func fetchCause(line string, err error) string {
	if errors.Is(err, chtypes.ErrCacheUnusable) {
		return fmt.Sprintf("chtypes cannot use its cache for ClickHouse %s (%s-%s): %s", line, runtime.GOOS, runtime.GOARCH, err)
	}
	cause := fmt.Sprintf("chtypes could not fetch the artifact for ClickHouse %s (%s-%s): %s",
		line, runtime.GOOS, runtime.GOARCH, err)
	if errors.Is(err, chtypes.ErrArtifactUnpublished) {
		cause += "; chtypes has no build for this version on this platform, and lists the supported ones at " + supportPage
	}
	return cause
}

// supportPage is linked and not copied: chtypes can add a ClickHouse line
// without a new SDK, so a list in this binary would go stale.
const supportPage = "https://github.com/Wave-RF/chtypes/blob/HEAD/docs/support-v2.md"

// installedCause is the artifact-missing cause when no install record on this
// platform answers line, matched as For matches one (a component prefix of its
// version), and "" when one does. It reads install records and opens nothing.
func installedCause(reg *chtypes.Registry, line string) string {
	installed, err := reg.Installed()
	if err != nil {
		return err.Error()
	}
	platform := runtime.GOOS + "-" + runtime.GOARCH
	if slices.ContainsFunc(installed, func(r chtypes.Resolved) bool {
		return r.Platform == platform && (r.Version == line || strings.HasPrefix(r.Version, line+"."))
	}) {
		return ""
	}
	return fmt.Sprintf("chtypes: no installed artifact for ClickHouse %s (%s), and autofetch is off [%s]",
		line, platform, chtypes.CodeArtifactMissing)
}

// versionLine is the ClickHouse line of a server version ("26.8.15.10" is
// "26.8"). The registry is asked for the line, never the patch: every tenant
// on a line shares one library whichever patch its server runs, and the line
// resolves to the same library for the life of the process. A spelling with no
// line is passed through for the SDK to refuse in its own words.
func versionLine(serverVersion string) string {
	v := strings.TrimPrefix(strings.TrimSpace(serverVersion), "v")
	major, rest, ok := strings.Cut(v, ".")
	if !ok {
		return serverVersion
	}
	minor, _, _ := strings.Cut(rest, ".")
	return major + "." + minor
}
