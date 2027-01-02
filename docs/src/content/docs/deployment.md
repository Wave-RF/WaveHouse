---
title: "Deployment"
description: "Running WaveHouse in production: Docker images, releases, environment variables, health checks, and schema setup."
cloudCta:
  body: "Everything on this page — pinned images, health probes, rollout, secret handling, and the ClickHouse cluster underneath all of it — is what WaveHouse Cloud operates for you. Same binary, same config surface, none of the pager duty."
sidebar:
  order: 10
---

How to run WaveHouse in production — one binary, Docker images, releases, health checks, and the required ClickHouse schema.

## One binary, plus a per-version artifact

WaveHouse runs as one process with embedded NATS and optional Pebble dedup. An API-role process also needs a second artifact — a per-ClickHouse-version shared library that runs ClickHouse's own parser in-process for ingest validation and row-level security (via [chtypes](#chtypes-artifacts)), fetched into a cache and opened when the first tenant on its ClickHouse line is bound; a process that runs only the ingest worker needs none. The only external network dependencies are ClickHouse and the chtypes artifact registry (to fetch each line the first time, plus one revocation-status request per cached build in each process, see [chtypes artifacts](#chtypes-artifacts)), unless you select a shared backend: [`mq.backend: nats`](#external-nats) (and `coord.backend: nats`), [`cache.backend: redis`](#multiple-instances-and-the-shared-cache) or [`dedupe.backend: dynamodb`](#a-shared-dedupe-table-on-dynamodb).

### Quick Start with Docker Compose

```bash
# Start ClickHouse + WaveHouse (the stack bind-mounts deployments/compose/settings/ as the settings directory)
docker compose -f deployments/compose/standalone.yaml up -d

# Create your tables in ClickHouse (WaveHouse discovers schemas automatically)
docker compose -f deployments/compose/standalone.yaml exec clickhouse \
  clickhouse-client --query "
    CREATE TABLE IF NOT EXISTS clicks (
      page String,
      button String,
      score Float64,
      received_timestamp DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
    ) ENGINE = MergeTree()
    ORDER BY (page)
  "

# Ingest data (the standalone stack ships a permissive trial policy;
# WaveHouse is fail-closed otherwise — see Getting Started)
# A 404 "unknown table" right after creating the table means schema
# discovery hasn't picked it up yet — retry (worst case 60s)
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Content-Type: application/json" \
  -d '{"page": "/home", "button": "signup", "score": 42.5}'
```

This starts:

- **ClickHouse** on ports 8123 (HTTP) and 9000 (native)
- **WaveHouse** on port 8080, which fetches the chtypes artifact for ClickHouse 26.8 (roughly 45–60 MB) when it first binds the tenant, into the `chtypes-cache` volume, so the first start takes a few seconds longer and later starts none

### Binary

```bash
# Seed the settings directory config.yaml points at (gitignored ./settings;
# no-op if it already exists): the bootstrap seed plus the compose stack's
# permissive "public" trial policy — replace policies.json before production
make settings/config.json

# Optional: prefetch the chtypes artifact for ClickHouse 26.8 into
# ${XDG_CACHE_HOME:-~/.cache}/chtypes/v2-dev; otherwise the first tenant bind fetches it
scripts/fetch-chtypes.sh

# Build
make build

# Run standalone (uses config.yaml in current directory by default)
./bin/wavehouse
```

Or override any boot-config key with environment variables (the ClickHouse address and the rest of the wiring are settings-directory keys, edited in `config.json`):

```bash
WH_AUTH_OPERATOR_KEY=<operator-key> \
WH_SERVER_PORT=9090 \
./bin/wavehouse
```

## Docker Images

### Building

```bash
docker build -f deployments/Dockerfile -t wavehouse:latest .
```

This builds the runtime image `wavehouse:latest`. (The published `ghcr.io` images are built by the release workflows with `docker buildx` from `deployments/Dockerfile.goreleaser`, not this command — see Registry below.)

All images use multi-stage builds (`golang:1.27-bookworm` glibc builder → `gcr.io/distroless/cc-debian12` runtime — cgo needs glibc, so the previous Alpine/musl builder and `distroless/static` runtime no longer work) for minimal attack surface. The image carries no chtypes artifact: it carries the `chtypes` CLI at `/app/chtypes` and an empty cache at `/var/cache/chtypes`, and fetches each ClickHouse line's artifact on first use (see [chtypes artifacts](#chtypes-artifacts)).

### Registry

Production images are published to GitHub Container Registry by the release workflows:

```text
ghcr.io/wave-rf/wavehouse:<tag>
```

`:vX.Y.Z` is the immutable per-release tag. A **stable** release also moves `:latest`; a **prerelease** moves `:alpha` / `:beta` / `:rc` / `:next` instead — chosen from the *first* prerelease identifier matched exactly, so `v0.2.0-rc.1` gives `:rc` while `-alpha1` or `-preview.1` give `:next` (the rule lives in `scripts/ci/release-channel.sh`), so a release candidate never displaces the `:latest` a shipped stable release owns. `:dev` is the rolling `main`-branch build, and `:dev-<full-commit-sha>` (immutable, pruned after 30 days) captures a single commit. To pin (see the [alpha-stage caution](https://github.com/Wave-RF/WaveHouse#project-status) in the README), use a `:dev-<full-commit-sha>` tag — the full 40-character commit SHA, not the short form — or an image digest.

Published images carry a signed [Sigstore](https://www.sigstore.dev/) build-provenance attestation (stored in the registry). Verify one before deploying, pinning the signer to the workflow that publishes the tag — `--repo` alone accepts an attestation from any workflow in the repo:

```bash
# :dev and :dev-<sha> images are published by publish-dev.yml
gh attestation verify oci://ghcr.io/wave-rf/wavehouse:dev \
  --repo Wave-RF/WaveHouse \
  --signer-workflow Wave-RF/WaveHouse/.github/workflows/publish-dev.yml

# :vX.Y.Z and :latest release images are published by release.yml
gh attestation verify oci://ghcr.io/wave-rf/wavehouse:vX.Y.Z \
  --repo Wave-RF/WaveHouse \
  --signer-workflow Wave-RF/WaveHouse/.github/workflows/release.yml
```

## chtypes artifacts

**Development SDK.** This build links chtypes 2.0.0-dev, whose own usage text calls it unstable and not for production. That SDK fetches only from chtypes' staging dev registry, trusts only its embedded staging key, and cannot pin builds. It ignores the mirror (`clickhouse.chtypes_artifacts_url`, `CHTYPES_ARTIFACTS_URL`), `CHTYPES_TRUSTED_KEYS` and `CHTYPES_ALLOW_UNSIGNED` overrides, with one warning each on stderr, and refuses `--lock`, `--frozen` and `--update`. chtypes 2.0.0 restores mirrors, the release key and pinning. The SDK first requests the build for its own ABI fingerprint, and once chtypes publishes only a newer fingerprint and this one's superseded dev builds expire (about 14 days, per the SDK's `PinningRefused` text), a fetch into a cache without a build may fail with `CHTYPES_ARTIFACT_UNPUBLISHED`; an already-cached build keeps opening, so keeping the cache volume is what keeps a deployment of this build serving.

**What it is.** WaveHouse validates ingest data, coerces types, substitutes `DEFAULT`s, and evaluates row-level security by running ClickHouse's own parser in-process, through [chtypes](https://github.com/wave-rf/chtypes) (`github.com/wave-rf/chtypes/go/v2` 2.0.0-dev.15). The parser itself ships as a shared library (`libchtypes.so` / `.dylib`) built per **ClickHouse minor line** and per platform, and published as signed OCI artifacts that every fetch verifies. chtypes supports ClickHouse **26.8 and 26.10**, each exactly as long as ClickHouse does. It doesn't support 26.3 yet: a deployment with a tenant on it stays on WaveHouse 0.3.0 until it does, and what these pages say about 26.3 applies from then on. The dev channel can still serve a build of another line, such as one that has dropped out of support: WaveHouse serves a tenant on it as on any other, but don't rely on it, since no new build may follow. A tenant on any other line (24.x, 25.x, 26.5, 26.6, …) has no artifact and is unavailable. There is no nearest-version fallback: each tenant's table set is compiled from its own schema refresh against the artifact for that tenant's ClickHouse line, and a library is opened lazily, the first time a tenant on that line is bound.

**The line this build is tested on.** The repository pins one ClickHouse, `clickhouse/clickhouse-server:26.8.34.13` (`internal/chversion`), which the compose files and every test suite run. The pin is always the newest patch of the newest ClickHouse LTS line (each year's `.3` and `.8`) that the line's artifact is built from: a ClickHouse patch newer than the artifact's waits for an artifact built from it. CI and `scripts/fetch-chtypes.sh` fetch the artifact for its line, **26.8**, so bumping that pin moves the artifact line with it. The other published lines are not exercised by this repository's suites. The type layer inherits ClickHouse's own parsing rules, those of the line's artifact build, which is of one ClickHouse patch (the newest 26.8 build is of 26.8.34.13). For instance, 26.8 reads a bare JSON number in a `DateTime64` column as epoch **seconds**, so an epoch-millisecond number clamps to `9999-12-31` — WaveHouse stores what the server would.

**Run the patch the artifact is built from.** WaveHouse answers ingest and row filters exactly as the tenant's server would only when that server runs the very ClickHouse release its line's artifact is built from. The `chtypes library bound` log line names both: `server_version` is the tenant's server and `chtypes_version` the release the artifact is built from, and it is `INFO` only when the two are equal. A server on another patch of the same line is still served, and the log line is then the `WARN` `chtypes library bound from another patch of the server's line; verdicts follow the artifact's patch`. ClickHouse backports changes within a line, so two patches can disagree in edge cases. One measured case: 26.8.15.10 refuses a filter comparing an `Enum` column with a string that is none of its members (`status != 'zzz'`, code 691), while 26.8.34.13 answers it. With the artifact on one of those patches and the server on the other, a role with such a row filter reads the stream and `/v1/query` differently. Keep each tenant's ClickHouse on its artifact's patch. The bind line is logged again at the first schema refresh after the tenant's server reports another version, an upgrade in place included, so the `WARN` says when they have drifted apart.

**Which processes load it.** Only processes with the `api` role — the ones that serve ingest and the stream. A process that runs only the ingest worker loads no artifact and boots without one. An API process boots with none installed and fetches each line when its first tenant binds; with [autofetch](#autofetch-the-cache-and-mirrors) off, it refuses to start unless an installed build for its platform opens offline. A build for another chtypes SDK's ABI fingerprint, such as one a different WaveHouse or `chtypes` CLI version fetched into a shared cache, does not count, and the error says so (`no artifact installed for <platform> that this chtypes SDK opens`). A build of this SDK that chtypes refuses offline, such as one whose stored record says it was revoked, does not count either; the error then reads `no installed artifact for <platform> opens (installed: …)` followed by chtypes' own error (for example `CHTYPES_ARTIFACT_REVOKED`). A build of the right fingerprint whose library will not load (a truncated one) still passes boot, since the check reads its record only, and makes its tenants unavailable at their first bind.

**When a tenant or table is unavailable.** The type layer refuses a whole tenant for three causes: the tenant is not bound yet (its schema discovery has not completed a refresh); its ClickHouse line has no loadable artifact (a line the dev channel does not publish, one whose fetch failed or, with autofetch off, that was not installed, or one the SDK refuses to load, such as a truncated library, or one built for another line than the tenant's, which chtypes refuses with `CHTYPES_ARTIFACT_CORRUPT`, or one in a cache chtypes cannot use, `CHTYPES_CACHE_UNUSABLE`, or a build chtypes found revoked, `CHTYPES_ARTIFACT_REVOKED`); its server or its ClickHouse user has a time zone chtypes cannot load (the tenant's server handle is refused with ClickHouse code 36, `Cannot load time zone`), so no row of that tenant can be read in it (see [time zones](#time-zones)). A fourth cause refuses one table and leaves the tenant's other tables working: a table whose schema the parser could not compile, one with a column expression holding a value the server masks as `'[HIDDEN]'` ([known limitations](#chtypes-artifacts)), or, where WaveHouse's ClickHouse user has another time zone than the server, one whose time columns are in no one zone that ClickHouse tells ([which tables](/configuration#settings-of-the-ingest-workers-insert)). In every case a stream whose role has a row `filter` withholds that tenant's (or that table's) rows with reason `unavailable`, while roles with no row filter are unaffected, and every other tenant keeps working. Ingest into that tenant (or that table) answers `503` with the generic body `ingest validation is unavailable`, decided before the body is read. While only an operator can end the outage (a line chtypes does not publish, a line not installed with autofetch off, a zone chtypes cannot load, a table that does not compile, holds a masked value or is in no known zone), the body carries `"retryable": false`, so clients and SDKs do not resend; otherwise the answer carries `Retry-After: 5`. The one exception to that `503` is a tenant not bound yet, whose schema is not loaded yet either: the type layer is bound in the same refresh that marks the schema loaded, so its ingest answers `503` `schema not loaded yet`, and only a request racing a reload that stops serving the tenant meets the type layer's `503`.

**How it recovers, and what to watch.** Every cause is checked again at each of the tenant's schema refreshes (`schema.refresh_interval`), and clears at the first refresh after the cause is gone. A tenant not bound yet clears at its first completed refresh. A failed fetch is retried at every refresh, so it clears once the registry answers; with autofetch off, a missing artifact clears once a loadable one is installed on the search path, with no restart. A zone chtypes cannot load holds up no other tenant, and clears once the server reports a zone chtypes can load; meanwhile a tenant that was already bound keeps its tables and server handle, so a server back in its earlier zone answers on the same handles. A server that moves to another zone chtypes can load needs no restart: its tables are compiled again in the new zone at the next refresh ([time zones](#time-zones)). A table that does not compile is compiled again at every refresh, and clears once its schema, or the artifact answering for it, changes so that it compiles. A table in no known zone clears once its columns' types name their zones, or ClickHouse tells it. `/livez` and `/readyz` do not read the type layer, so they stay green through every cause but the first; a tenant not bound yet has not completed a schema discovery, which they report as `503` only while no tenant has completed one ([Boot-time degraded mode](#boot-time-degraded-mode)). So watch for `wavehouse_ingest_refusals_total` with `reason="unavailable"`, and with `reason="declined"` for a table that is served but has a column expression chtypes cannot compute ([known limitations](#chtypes-artifacts)) and for a CSV or TSV body with a [header that WaveHouse does not take](/api#header-formats-headerpresent) (the `WARN` `validation engine declined the body` has the cause), for `wavehouse_sse_rows_withheld_total{reason="unavailable"}`, for the `INFO` line `chtypes type layer opened` (the cache, whether autofetch is on, and the versions installed for this platform at boot), for `chtypes library bound` (`INFO`, once each time a tenant's library or its server's version changes, with its `server_version` and the `chtypes_version` answering for it), which is the `WARN` `chtypes library bound from another patch of the server's line; verdicts follow the artifact's patch` when the two differ, for the `WARN` `chtypes could not compile the table's own definition; …` (that table is served from its columns, without its keys, `CHECK`s or TTL, until its definition or the artifact changes), and for four `ERROR` log lines, each carrying the cause: `chtypes cannot serve this tenant` (a missing, unfetchable or unloadable artifact, or a zone chtypes cannot load, with the tenant's `server_version`, `server_tz` and `user_tz` and, for a line chtypes does not publish, a link to its list of supported versions, logged at every refresh), `chtypes could not compile table schema` (one table, logged at every refresh), `no one time zone is known for a table's columns` (one table, logged when its cause changes) and `ingest type layer unavailable` (any of these causes, logged for the ingest requests it refuses, at most once a minute per tenant and table). A table altered while a request's body is parsed is not an outage: the role's columns, its checks and the dedupe id were decided for the table as it was, so that request gets the same `503` with `Retry-After: 5`, nothing of it is published, and a retry succeeds. The line is the `WARN` `ingest refused: the table was recompiled while the body was being read`. See [API → Ingest error responses](/api#post-v1ingesttabletable--ingest-data) and [Access Control → Where each rule is enforced](/access-control#where-each-rule-is-enforced).

**Where it lives.** The dev SDK reads a `v2-dev` cache layout (`oci-layout`, `index.json`, `blobs/`, and `unpacked/sha256/<manifest>/` holding `libchtypes.so` or `.dylib`, `manifest.json` and `verified.json`, the signed verification record the loader requires), several lines and platforms side by side. WaveHouse reads, in order: the cache — `clickhouse.chtypes_cache` (`WH_CHTYPES_CACHE`) when set, else `$CHTYPES_CACHE`, else `${XDG_CACHE_HOME:-~/.cache}/chtypes/v2-dev`; an explicit directory is the cache root, which this SDK uses as `<dir>/v2-dev`, as `chtypes fetch --cache <dir>` does, and the Docker images set `CHTYPES_CACHE=/var/cache/chtypes`, so their layout is `/var/cache/chtypes/v2-dev` — then the read-only system layouts `/usr/local/share/chtypes/v2-dev` and `/opt/chtypes/v2-dev`, which are read as the layout itself. A fetch writes into the cache only. WaveHouse opens chtypes in its **strict cache mode** (the SDK's `StrictCache` option, which WaveHouse sets in code: the equivalent of `CHTYPES_CACHE_STRICT=1`). Chtypes' default mode treats a cache it cannot read as empty, with a warning, and falls through to the system layouts; strict mode makes every fault of the cache or of an existing system layout the error `CHTYPES_CACHE_UNUSABLE` (`errors.Is(err, chtypes.ErrCacheUnusable)`), naming the path, a reason and the OS error: `unreadable_root` or `unreadable_entry` (a directory or install record this user cannot read), `not_a_directory`, `unacceptable_record` (a record nothing can re-verify) and `layout_0x` (a chtypes 0.x registry directory, which never loads). Boot is refused with that error, for example `chtypes: /var/cache/chtypes/v2-dev is unusable as a cache: unreadable_root (EACCES) [CHTYPES_CACHE_UNUSABLE]`; a missing default cache is the empty cache, but a `clickhouse.chtypes_cache` that is set and does not exist is refused as a typo, and so, with autofetch off, is a host where no installed build for this platform opens offline. A cache written by one user is readable by another (the SDK creates files and directories with the process umask, never writable by others), and a lookup writes nothing. With autofetch on, a cache the process cannot write is a boot warning, `chtypes cache is not writable`, since an installed line still binds; a line that needs fetching then fails at its first bind, as that tenant's unavailable cause, carrying chtypes' `CHTYPES_CACHE_UNUSABLE` with reason `unwritable` and the path (chtypes reports a failed write under the cache this way in every mode). A cache that becomes unusable after boot is the same error as the cause of each tenant it affects, cleared at the first refresh after it is fixed.

<a id="time-zones"></a>

**Time zones.** Schema discovery asks ClickHouse for two zones, and each tenant's tables, records and filters are read in them as that server reads them. **The tables' zone** is the one the server loaded its tables in: its own `timezone`, or the `session_timezone` of its default settings profile. A zone-less `DateTime`/`DateTime64` column is in it for every `DEFAULT`, `MATERIALIZED`, `ALIAS` and `EPHEMERAL` expression over one (`toDate(ts)`, `toHour(ts)`), and a time without a zone at a path that a `JSON` column declares as a `DateTime` or `DateTime64` is read in it. Each tenant's schemas compile on a chtypes **server handle** that carries it. A table that a user with a zone of its own created is in that user's zone until ClickHouse restarts, and compiles on a server handle for that zone where WaveHouse's user is in another zone than the server's tables ([which tables are refused then, and what this leaves open](/configuration#settings-of-the-ingest-workers-insert)). **The user's zone** is the tables' zone too, unless the settings profile of WaveHouse's ClickHouse user sets another [`session_timezone`](/configuration#settings-of-the-ingest-workers-insert). A time without a zone is read in it everywhere else: in a record, in the literals a row `filter` or an insert `check` compares with a column (an equality or a range alike), in a role's `_eq` value auto-injected into one, and a `DEFAULT timezone()` is filled with it. Tenants whose servers run in different zones are therefore served side by side from one process, every table included, and which tenant binds first decides nothing. chtypes validates both zones when the server handle is made: one it cannot load makes that tenant alone unavailable, with the cause `ClickHouse reports time zone "<zone>", which chtypes cannot serve`, and chtypes' own `Cannot load time zone <zone>` (code 36). Zone names are compared as spelled, so a server reporting `Etc/UTC` and one reporting `UTC` are each served in their own spelling. A change of either zone is followed at the tenant's next schema refresh, with no restart of WaveHouse: its tables are compiled again on a new server handle, as a new generation, so no row filter compiled in the old zone survives. The server handle carries the zone alone. The server's settings profile is not passed (ingest parses with the settings the worker's `INSERT` pins, and with the server's own [setting for objects without a declared type](/configuration#settings-of-the-ingest-workers-insert)), and its macros stay unknown: a `Replicated*` table compiles from its own definition like any other, with the macros in its path and replica name left unexpanded (measured with `{shard}` and `{replica}`). chtypes' process-wide *image zone* is left at its default, UTC, and nothing WaveHouse compiles reads it.

<a id="a-cache-that-holds-several-lines"></a>

**A cache that holds several lines.** chtypes answers a request only with a build within the requested line, and an exact request only with that exact build; it also refuses to load a library whose own version is not within the request (`CHTYPES_ARTIFACT_CORRUPT`, refusal reason `build_info_mismatch:clickhouse_version`). A cache holding 26.10 only never serves a tenant on 26.8: with autofetch on, the 26.8 build is fetched at that tenant's first bind; with autofetch off, that tenant is unavailable with the missing-artifact cause naming the line. Fetch order does not matter.

**Known limitations.** A `DEFAULT` that draws a value per row works: `generateUUIDv4()`, `generateUUIDv7()`, `rand()` and `now()` are evaluated before the row is published. An expression only the server can answer does not. A `DEFAULT` over the user, the host, the database, the query, the server's time zone, or a row or block number (`currentUser()`, `hostName()`, `currentDatabase()`, `queryID()`, `serverTimezone()`, `rowNumberInAllBlocks()`), or over `generateULID()` or `generateSnowflakeID()`, declines the whole body when any record omits the column (a `422` for the request, nothing published); a body whose every record supplies it is accepted, but a role's insert `check` or row `filter` on that column is declined even then. A `MATERIALIZED` column over any of those, or over `rand()` or `generateUUIDv4()`, declines every body, since no record can supply it. A column of any kind that calls `dictGet()`, `joinGet()`, `serverUUID()`, `getServerSetting()` or `generateSerialID()` makes its table unavailable. [The upgrade guide](/upgrading#from-030-to-040) has a query that finds all three (step 9). An `AggregateFunction` column over a time whose type names no zone, such as `AggregateFunction(max, DateTime)`, makes its table unavailable unless the table is in the zone `UTC`, under exactly that name: the zone of the server's tables, or, while WaveHouse's ClickHouse user is in another, the one of the table's other time columns whose type names no zone, if it has any; `AggregateFunction(max, DateTime('UTC'))` works on every server. A running parse cannot be stopped, since the chtypes library builds published so far decline a cancellable call as unsupported (`option-not-implemented`): the [time limit on validating one request](/configuration#ingest-validation) is checked between the body's windows of up to 4,096 records and 20,480 values (records times the table's columns), so a window of `DEFAULT` expressions heavy to compute runs to its end, the first window of every body included. A `DEFAULT timezone()` is filled with the zone of WaveHouse's ClickHouse user ([time zones](#time-zones)). A column whose expression holds a secret the server masks in the definitions it reports (an `HMAC`, `encrypt`, `decrypt`, `tryDecrypt`, `aes_encrypt_mysql` or `aes_decrypt_mysql` key: `system.columns` renders `hex(HMAC('SHA256', s, '[HIDDEN]'))`) makes its table unavailable to the type layer, logged as `chtypes could not compile table schema` with the column named: computed with the literal `'[HIDDEN]'` as its key, an `HMAC` keeps its arguments and yields a wrong value, which a `DEFAULT` exports for the worker to store; every kind of column counts, since a `DEFAULT` can read a `MATERIALIZED`, `ALIAS` or `EPHEMERAL` one. Ingest into that table answers `503`, and its row-filtered stream rows are withheld (`unavailable`). A definition holding such a value (a `CHECK` over a masked key, an `S3` password) is not compiled, and neither is one that calls a function taking a key where the key is not masked (`encrypt`, `decrypt` or `HMAC` for a user allowed to see secrets, or a keyed hash such as `sipHash64Keyed`, which the server never masks); the table is served from its columns. Each table compiles from its own definition (`system.tables.create_table_query`) the way a server loads a table it holds, so its engine, keys, partition, indices, `CHECK` constraints and TTL are chtypes' as they are the server's: a record that violates a `CHECK` refuses the whole body with ClickHouse's code 469, as the server's `INSERT` would ([#727](https://github.com/Wave-RF/WaveHouse/issues/727)), an engine's insert check refuses it too (a `CollapsingMergeTree` row whose sign is not 1 or -1, code 117), and a row filter over a sorting-key column answers as the server's `WHERE` does on that key. The partition cap is not applied at ingest (`max_partitions_per_insert_block` is lifted), since the worker splits an `INSERT` block that hits it. chtypes answers as a ClickHouse server on the same operating system and CPU architecture as the WaveHouse process. On ClickHouse 26.3 only, servers on linux-amd64 and linux-arm64 parse a small share of `Float32`/`Float64` text differently (usually in the last digit), so for a tenant whose 26.3 server runs on the other architecture, a float value judged at ingest, or a row filter or insert check on a float column, can differ from what that server stores or selects. Run WaveHouse on the same architecture as its 26.3 servers; 26.8 and later agree on every architecture.

**Tables checked by their columns alone.** Three kinds of table compile from their columns on a neutral engine instead of from their own definition:

- **a table of another kind than chtypes models:** an engine such as `Distributed`, `S3`, `Buffer`, `Kafka`, `GraphiteMergeTree` or `SharedMergeTree`, or a view, into which ingest is refused anyway;
- **a MergeTree table whose definition has something chtypes does not take yet:** the `storage_policy`, `disk`, `share_nested_offsets` or `non_replicated_deduplication_window` setting, a TTL with `WHERE`, `GROUP BY`, `TO DISK`, `TO VOLUME` or `RECOMPRESS`, a projection `WITH SETTINGS`, a vector index, an encryption codec, or a `CHECK` that reads the clock, the user, a dictionary or a subquery;
- **a table for which ClickHouse hides part of the definition,** or whose definition calls a function that takes a key (above).

For all three, WaveHouse checks the types and fills in the `DEFAULT`s as for any table, but **the table's `CHECK`s are not checked ahead**, and neither are its partitioning, engine behavior, TTL and settings. A record that a `CHECK` or the partition expression refuses is answered `200` and parked on the [dead-letter queue](/api#dead-letter-queue-dlq) when the server refuses its `INSERT`. In one case the neutral engine is stricter than the table: under `share_nested_offsets = 0` the server stores a row whose arrays of one `Nested` column differ in length, and WaveHouse refuses the body with `400` (code 190). Each such table is logged at `WARN` when it is compiled (`chtypes could not compile the table's own definition; …`), with the reason's id or ClickHouse's code and, for an engine, index type, codec or setting chtypes does not model, its name. The cause never quotes the definition's values or expressions, since an external engine's carries its endpoint and credentials.

**Numbers on their way to ClickHouse.** The ingest worker inserts each row as the JSON text ClickHouse's own writer gave it, and ClickHouse reads some values back as another type or value than it wrote. It writes the float `20.0` as `20`, which a `JSON` or `Dynamic` column reads as an `Int64`, and `1e20` as `100000000000000000000`, which either column reads as a `String`, except that 26.3 refuses it in a `JSON` column. In a `Variant` column the text of any value decides which member it is stored as. So wherever ClickHouse writes such a column's cell in another way than the client did, the event also carries the client's own text of it ([`source`](/api#internal-wire-format-nats)), and the worker inserts that.

Before it answers, WaveHouse has ClickHouse's parser read every row of a table with a `JSON`, `Dynamic` or `Variant` column, and on 26.3 of a table with a float column, in the text the worker will insert. A row is accepted only if it comes back as the row that was validated, so an accepted value is stored as a direct `INSERT` of that record alone stores it. The exceptions:

- **The records beside it can change a value in a `JSON` column.** ClickHouse reads many records at once and gives a value of an undeclared path the type that the record before had there, if it fits. After `{"a": [1.5]}`, `{"a": [1]}` is stored as an array of floats and `{"a": [9007199254740993]}` as `[9007199254740992]`: a float holds 15 to 17 digits, so **the value itself can change**. After `{"a": [1, "a"]}`, `{"a": [true, "x"]}` keeps its boolean, which alone is stored as the string `true`, and after a date and time the date `"2026-01-01"` is stored as a `DateTime`, the text `"5"` as the time `2026-01-05 00:00:00` (in 2026) and `"1700000000"` as `2023-11-14 22:13:20`. Any `INSERT` of several records does that, and 0.3.0 does the same. WaveHouse validates and streams each record as if it came alone, and the worker inserts the records of many requests together, other clients' and other roles' among them, so **the table can hold another value than the stream showed**, not only another type. **Only a concrete type for the path avoids it,** such as `JSON(a Array(UInt64))`: `JSON(a Dynamic)` and `max_dynamic_types` do not.
- **On 26.3, an integer past 64 bits in a `Dynamic` column** also depends on the records before it: after a float it is stored as a rounded float, and after other values it can become `true`, `0` or `1970-01-01`. Alone it is stored as a `String`. Under a role's insert check on that column, a computed one or another `JSON`, `Dynamic`, `Variant`, float or time column, such a record is refused with `422`, since the check cannot be answered for what will be stored. An `_eq` check on the column itself is the exception: there it is stored as the `String` it was validated as. On a table with a `CHECK`, a `DEFAULT` or a `MATERIALIZED` column, a body in which such an integer comes after a float or `true` is refused whole with `422`: send the two records in separate requests, or declare a concrete type for the column.
- **A `DEFAULT` and a value an `_eq` check fills in** have no client text to carry. In a `JSON` or `Dynamic` column a filled-in value stays the same but gets the type that ClickHouse reads from its JSON text: 5 becomes an `Int64` whatever its type in the `DEFAULT`, `2.0` too, 5.25 a `Float64`, a `UUID` a `String`, and the text `2024-02-29` a `Date`. Only an infinity or NaN becomes a string, and `-0` becomes `0`. Where the stored value would be another one, or could not be read at all, the record is refused with `422` and the column's name: a float from 2^64 up to 1e21, or from -2^63 down to -1e21 (1e21 itself is kept), such as `1e20`, and an integer past 64 bits, because they would be stored as a string; a `Decimal` with more digits than a `Float64` keeps; or a `Variant(Float64, String)` whose `DEFAULT` is the string `true`. A column under an `_eq` check never carries client text, whether the record sends it or not. On every version, a `DEFAULT` over `exp`, `log` or a similar function is computed by WaveHouse and can differ in the last digit from what the server would compute.
- **In a CSV or TSV body, a field that is not a JSON value** has no client text either. If ClickHouse would then store it as another type than it was validated as, in a `Dynamic` or `Variant` column or in one inside a `Tuple`, `Map` or `Array`, the record is refused with `422` and the column's name. Which fields that concerns depends on the format, the quotes and the version: among them are tuples (`(1,2)`), maps (`{'a':1}`), `inf`, `nan` and `5.`, an integer past 64 bits in a CSV field without quotes, a time with a `\x` escape in it inside an `Array`, `Map`, `Tuple` or `JSON` (`['\x32020-01-01 00:00:00']`), the bare fields `true` and `false` in a `Variant(Float64, String)`, and `12` in a `Variant` of `String` and an `Enum` that has the name `'12'`. Send such a value in a JSON body, or declare a concrete type for the column.
- **A CSV or TSV header that does not name its columns plainly,** with an escape in TSV or a quote or carriage return inside a name in CSV, refuses the whole body with `422` and the name. So does one behind a byte order mark, as Excel writes it, unless the request says `header=present` ([header formats](/api#header-formats-headerpresent)).
- **On 26.3, some floats without client text are stored as their neighbor in the last digit,** since that release reads a few of its own floats back so. A whole number of more than 20 digits in a `Dynamic` column of a CSV or TSV body can be stored so too. 26.8 and 26.10 store every float that they accept as it was validated.
- **A date or time** in a column, or a path of one, that declares a date or time type is not carried in the client's text. ClickHouse fills in what a text leaves out, such as the year of `Dec 25 08:00:00`, the day of `08:00:00` or the time zone, from its clock and its settings, so the worker inserts the instant that the record was given when it was validated, which is also what the stream shows.
- **A `Map` key sent twice over a declared time.** Where a `Map` is sent with one key twice, or with two keys that are one time, and a date or time type is declared for that key or in its value, the client's text cannot be matched to the times that were validated: `{"a": {"at": "2026-01-01 00:00:00", "d": 20.0}, "a": {"d": 1}}` in a `Map(String, Tuple(at DateTime, d Dynamic))`. If a value there needs that text, as `20.0` does, or a time at an undeclared path of a `JSON` that isn't written as WaveHouse writes it, the record is refused with `422` and the column's name. With `2.5` in its place it is stored. A key sent twice anywhere else is stored as ClickHouse reads it.
- **A key that decides the member of a `Variant`** and that this member does not store. ClickHouse stores `{"a": 1, "c": "x"}` in a `Variant(Map(String, UInt8), Tuple(a UInt8))` as the `Tuple`, because `"x"` is no `UInt8`. WaveHouse does not keep a key that is not stored, and without `c` the value would be a `Map`, so the record is refused with `422` and the column's name. So is one with an array of objects in a `Dynamic` inside a `Tuple` or `Nested` column, where ClickHouse does not store a key of theirs and would read the array as another type without it. Leave the key out, or declare it.
- **A time in a `JSON` inside an `Array`, `Map` or `Tuple`, in a CSV or TSV body.** At a path without a declared type it is refused with `422` unless it is written as WaveHouse writes it, `2026-01-01T00:00:00Z`. On a type with `max_dynamic_paths`, a record can also be refused for an object with more paths than that whose keys are not in alphabetical order. Declare the path's type, or send a JSON body.
- **A large event** carries each cell once: one over 767 KiB, or larger than the message queue takes, has the client's text in the row itself. The same values are stored, but a stream subscriber sees those cells as the client wrote them, `20.0` where a smaller event shows `20`. A record that is too large for the queue even so is refused with `413`. A record of more than 1,000 KiB is stored without the client's text where that gives the same values, and is refused with `422` where it does not; a time at an undeclared path of a `JSON` has to be written as WaveHouse writes it, `2026-01-01T00:00:00Z`.
- **A value that is not strict JSON** but that ClickHouse reads all the same, such as a bare `-inf` or `20.`, has no client text in a `JSON`, `Dynamic` or `Variant` column. The record is refused with `422` and the column's name where that value would be stored as another type than it was validated as: `20.` on every version, `-inf` on 26.8 and 26.10 (26.3 reads it as a string to begin with). A bare `inf` or `nan` there is refused with `400`, as by ClickHouse. In a `Float64` column each is read as ClickHouse reads it, and the other columns of the record keep their text.
- **An ingest worker of 0.3.0 or before** ignores the client's text. Upgrade the `ingest` processes before the `api` ones ([the upgrade guide](/upgrading#from-030-to-040), step 23).

**A good record among many refused ones.** In rare cases WaveHouse finds the records to refuse only by reading parts of the body again, up to a limit. Past it, a good record beside them can be refused too, with a `422` that says the row was not checked by itself. Send it again without the others.

**Records that are refused only together.** ClickHouse computes a `DEFAULT` for every row of an `INSERT` in which one row leaves the column out, and a `CHECK` or `MATERIALIZED` column can meet another type of a JSON path than it does alone (above), so an `INSERT` of two records can fail that each pass alone. One body with both is refused whole, as ClickHouse refuses the `INSERT` of it. Records of different requests are each answered `200`, and when the worker's `INSERT` of them together is refused, it inserts them one by one: each is stored, and only a record that ClickHouse refuses alone too goes to the [dead-letter queue](/api#dead-letter-queue-dlq).

**An object's keys keep their text.** A key can be written with JSON escapes (`"\u00e9"` for `é`): in a `Tuple`, `Dynamic` or `Variant` column, or a `Map` or `Array` of them, it names the same field either way. This holds for a `Map` with keys of another type there too: `"2020-01-0\u0031"` is the `Date` 2020-01-01, where ClickHouse's own `INSERT` refuses the record. A key there with a control character that JSON has no short escape for, or with half a surrogate pair, cannot be written so, and its record is refused with `422`. So is a record with some of the `\u` escapes in a key of such a column, where the column has a `Variant` with a `Map` whose keys are of another type than `String` or `FixedString`, such as `Tuple(Variant(Map(DateTime, UInt8), Map(String, UInt8)), UInt8)`: those for a printable ASCII character other than `"`, `\`, `&`, `'`, `<`, `>` and the backtick, such as `\u002B`, as some JSON encoders write the `+` of `"2020-01-01T00:00:00+01:00"`, and where that `Map` has `Enum` keys, every one. How the key is written decides there which type ClickHouse stores. Write the character itself. A `Variant` column counts for both rules only if one of its types is or holds a `Tuple`, a `Nested` or a `Dynamic`; in any other one, as in a plain `Map(Date, UInt8)` column, a key keeps its escapes.

The stream's row filters see the row as the worker inserts it, a large event's included, with every record judged alone (above); only a worker of 0.3.0 or before inserts another. The ClickHouse user's settings profile does not change it either, except for the settings that [the list](/configuration#settings-of-the-ingest-workers-insert) says to leave alone: the worker's `INSERT` sets every other one that could, and the profile must allow that.

**A role's insert check on such a column must hold both ways:** for the row with the client's text and for the row without it, since an ingest worker of 0.3.0 or before inserts the row without it. A record that passes in only one of them is refused with `403`. For example, on a column `v Variant(Float64, UInt64)` the check `_in: ["20"]` admits the float `20.0` but not the integer `20`, so a record that sends `20.0` is refused. This concerns checks on a `Dynamic` or `Variant` column that tell an integer from a float, and on 26.3 also checks on a float column. To avoid it, check a column of a plain type, such as `UInt64` or `Decimal`, or use a check that both forms pass.

**What the second reading costs.** Every record of a table with a `JSON`, `Dynamic` or `Variant` column, and on 26.3 of one with a float column, is read twice, and a third time where it carries client text and the role has an insert check on such a column. A CSV or TSV record with a time at an undeclared path of a `JSON` inside an `Array`, a `Map` or a `Tuple` is read once more than that. Any other table pays nothing for it, except for a record with a time at the end of its type's range. Apart from this second reading, a table in which an expression, or a `String` path that a `JSON` column declares, can take a value as text has its accepted rows written in a call of their own, unless it has an `AggregateFunction` column ([why](/architecture#typelayer--in-process-clickhouse-parser)). Measured on 26.8, one core:

| Table and record | One reading | With the second one |
| --- | --- | --- |
| `JSON` column, a document of 100 bytes, in a body of 4,096 | 90 µs | 170 µs, or 190 µs with a number such as `20.0` in it |
| the same document, alone in its request | 0.24 ms | 0.58 ms |
| one `Dynamic` column, `{"d":20}` or `{"d":20.0}`, in a body of 4,096 | 23 µs | 45 µs |
| the same record, alone in its request | 0.15 ms | 0.45 ms |

A record of a `JSON` column with an array whose elements decide each other's types, such as `[1, 2.5, "a"]` or `[{"v": 9.5}, {"v": "x"}]`, is read once more, which adds about 0.11 ms to a document of 140 bytes in a large body. So is every record of a `Map` with `JSON` values, or of a `JSON` column that declares a path as `Dynamic`. CSV and TSV records with a `Dynamic` value are read more than once, so large bodies of them take longer to check than JSON.

**Large bodies.** A 16 MiB body of 95,000 documents of 175 bytes takes 18 to 22 seconds on 26.3, 26.8 and 26.10, and 28 to 34 under a check on such a column. That is what the default [time limit](/configuration#ingest-validation) of 60 seconds is set for. Bodies of very many small records can take longer: 1.9 million times `{"d":20}`, also 16 MiB, takes 52 to 58 seconds, 1.5 million times `{"d":20.0}` 45 to 49, or 84 to 94 under a check, and 117,000 documents that are each read once more (above) 33 to 37. A 16 MiB CSV body of about a million records for a table with a `Dynamic` column and a `DEFAULT` that writes it as text takes about 55 seconds on 26.8 and 62 on 26.10, where the default limit refuses it. Past the limit the whole body is refused with `422` and nothing of it is stored, so split bodies of more than about 80,000 records, or raise `ingest.parse_timeout`.

Such a body also needs memory, because the whole body is judged before anything of it is published: while it was read, the process peaked at 0.8 to 0.9 GB for the documents, 0.9 to 1.0 GB for the 1.9 million integers and 1.9 to 2.1 GB for the 1.5 million numbers such as `20.0` on 26.3 and 26.8, and at 1.9, 1.7 and 2.6 GB on 26.10. A request of 767,000 tiny records peaked at 2.1 GB until its answer was sent. One very large value can need more than that. Publishing takes longer than validating there: the embedded queue writes each record to disk by itself, as in 0.3.0, which on a slow disk takes about a millisecond or more for each.

**Times at the ends of a type's range.** The row carries a `DateTime64` as RFC 3339 in UTC, which does not cover every time a client can send:

- **On 26.8 and 26.10, a record with a time before the year 1 in UTC is refused** with `422` (`column "ts" holds a time before the year 1 in UTC, which cannot be stored`), since WaveHouse cannot pass such a time on without changing it. Some clients send `0001-01-01 00:00:00` for "no time"; in a column whose zone is east of UTC, that falls before the limit. For a record that has no time, make the column `Nullable` and send `null` (`\N` in CSV and TSV) or leave the field out: a column that is not `Nullable` stores its `DEFAULT` for both, or `1970-01-01 00:00:00`.
- **Any other time outside the range ClickHouse writes is stored as the nearest end of it,** from every body format: after `9999-12-31T23:59:59Z` on 26.8 and 26.10, and on 26.3 before `1900-01-01T00:00:00Z`, the year 1 included, or after `2299-12-31T23:59:59Z`. A direct `INSERT` limits a time in the column's zone instead, so the two can differ by the zone's offset: `9999-12-31 23:59:59` in an `America/New_York` column is stored five hours earlier.
- **A bare number past the range of a `Date32`, `DateTime64`, `Time` or `Time64`** is stored as an end of the range too, which can be another value than a direct `INSERT` stores.

**Size.** Each line's artifact is roughly a 45–60 MB download (the compressed layer) that unpacks to roughly 300–370 MB on disk, per platform, varying by build. A recent darwin-arm64 build measured 367 MiB: a 311 MiB unpacked library plus the 56 MiB layer. A newer build of a line installs beside the old one, which stays until removed. A running process holding several loaded versions (e.g. across a rolling ClickHouse upgrade) costs roughly 120 MB of resident memory per loaded version (the chtypes multi-version guide's figure; a library is opened on first use of its line, not at registry construction). On top of the library, every table of every tenant an API process serves holds **one** compiled parser handle, shared by every request on it with no pool, whichever role inserts: a role's writable columns and claim-stamped defaults are options on each call, not handles of their own. Since chtypes library build `20261006.170903`, one shared handle (what WaveHouse uses per table) scales about as well as a handle per goroutine: upstream measured, on Go SDK 1.0.4 at 8 goroutines against 1, 7.6× shared and 7.6× per goroutine on arm64, and 6.8× and 6.7× on amd64 ([Wave-RF/chtypes#480](https://github.com/Wave-RF/chtypes/issues/480)). Each handle also caches up to 4,096 compiled filters, one per distinct expression and claim values, row filters and insert checks alike: about 10 KiB for a one-clause filter and 27 KiB for two clauses with a three-value `in` (measured on the 26.8 artifact, darwin-arm64, with chtypes 0.5), so a full cache of one-clause filters is about 43 MiB per handle. The cache is also capped at 32 MiB of filter text, claim values included: a long `_in` list takes about ten times its text once compiled (200,000 values: 25 to 35 MiB), so long lists can take a few hundred MiB per table. A cache fills only once that many distinct claim sets have been evaluated on one handle — a row-filtered table streamed to thousands of subscribers whose claims differ — and then stays full, evicting the least recently used. Past that it costs CPU too: chtypes compiles a filter's claim values into it, and the stream evaluates every subscriber's filter on each event, so with more live claim sets than the cache holds most evaluations miss and compile again, about 100 µs each by the code's own estimate (not measured on this path; [#880](https://github.com/Wave-RF/WaveHouse/issues/880)). All of it multiplies by tables and by tenants.

### Autofetch, the cache and mirrors

**What a fetch does.** With `clickhouse.chtypes_autofetch` on (the default), the first bind of a tenant whose line no layout holds asks the registry for that line's floating tag (`26.8`), which names its newest build, downloads the build for this platform (roughly 45–60 MB), verifies it, and installs it into the cache. The bind waits for the download, so on an empty cache the first tenant on each line binds a few seconds late (a flat settings directory binds its tenant during boot, before the port opens); every tenant already bound keeps answering meanwhile. A line already in the cache is never fetched again and never updated: binding a cached line downloads nothing, and the newest build the cache holds for the line answers it, though the first open of each cached build in a process makes one revocation-status request (below). To move a deployment to a newer build of its line, fetch it into the cache with the [bundled CLI](#the-bundled-chtypes-cli) (`chtypes fetch 26.8`, which makes two small requests when the build is current and downloads only when it is not) — by hand, from a scheduled job, or from an init container or entrypoint step into a cache of the pod's own — and restart. A fetch that fails is that tenant's cause (`chtypes could not fetch the artifact for ClickHouse <line> …`, with the SDK's `CHTYPES_ARTIFACT_*` or `CHTYPES_SOURCE_*` code, or `chtypes cannot use its cache for ClickHouse <line> (<os>-<arch>): …` with `CHTYPES_CACHE_UNUSABLE` when the cache cannot be written or read) and is retried at its next schema refresh. The SDK tries each base up to five times, waiting 4, 8, 16 and 32 seconds between attempts, and each attempt may wait up to 30 seconds to connect. An unreachable registry therefore holds a bind about a minute per base when connections fail fast, up to about 3.5 minutes when packets are dropped, and not at all when the connection is refused. Concurrent opens of the same line share one fetch, and a fetch of one line does not hold up the first bind of another. With a flat settings directory this happens before the HTTP port opens, so a slow first fetch delays the listener: prefetch with the bundled CLI (an init container), size a Kubernetes `startupProbe` for the worst case, or turn autofetch off where the registry cannot be reached. Turn autofetch off (`WH_CHTYPES_AUTOFETCH=false`) for an air-gapped deployment; the chtypes SDK's own `CHTYPES_AUTOFETCH` is not read.

**Revocation status.** On the first open of each cached build in each process, the SDK makes one request listing that build's signatures, with a 5-second deadline and no retry. If the status cannot be read, the build still loads, with one stderr warning (`revocation status not checked for manifest …`). A build found revoked is refused with `CHTYPES_ARTIFACT_REVOKED`, which makes that tenant unavailable like any other artifact refusal. `CHTYPES_OFFLINE=1` skips the request and also forbids every fetch, so a line not yet cached is unavailable even with autofetch on; WaveHouse does not set it itself.

**Integrity without a lock.** Nothing pins an exact build: integrity comes from chtypes' own verification, on every fetch. The registry's index only names a candidate; the fetch requires a signed statement (an in-toto statement in a DSSE envelope, found as an OCI referrer of the build's manifest) that verifies under the key the dev SDK embeds (chtypes' staging key), and whose subject is the digest of the layer it downloads; it checks the layer against that digest, and the unpacked library's sha256 and size against the signed predicate, before it renames the install into place. The loader then cross-checks the library's own build info against that signed record at every open. A mirror or proxy can therefore withhold or delay a build, or serve an older signed build to a cache that holds no newer one, but cannot substitute bytes chtypes did not sign; a stale mirror does keep its clients on an older build of a line. The dev SDK ignores `CHTYPES_TRUSTED_KEYS` and `CHTYPES_ALLOW_UNSIGNED`; chtypes 2.0.0 restores the release key.

**Mirrors and proxies (chtypes 2.0.0; no effect with the 2.0.0-dev SDK today).** With chtypes 2.0.0, `clickhouse.chtypes_artifacts_url` (`WH_CHTYPES_ARTIFACTS_URL`) lists the bases a fetch tries in order, comma-separated; empty is `$CHTYPES_ARTIFACTS_URL`, else `https://registry.wavehouse.dev/chtypes/v2`. A base is an OCI registry repository, read through the distribution API (`/v2/<repository>/manifests/<tag or digest>`, `/v2/<repository>/blobs/<digest>`, and the build's signature as a referrer, `/v2/<repository>/referrers/<digest>`, or the `sha256-<hex>` fallback tag), so a registry mirror or pull-through cache in front of `registry.wavehouse.dev` works when it passes referrers or that tag through. A base that cannot supply a build (unreachable, a 5xx after retries, a 401, 403 or 404) moves the fetch to the next; a verification failure never does. `CHTYPES_DOWNLOAD_TOKEN` sends a bearer token to the configured bases only.

**Sharing a cache.** Any number of processes can read, and install into, one cache directory at once, on one host or on a shared volume. Installs are rename-first, keep an existing good install, and never delete another process's finished install. There is still no lock, so replicas that miss the same line at once each download it; prefetching the lines with a single process, such as the [bundled CLI](#the-bundled-chtypes-cli) run as a Kubernetes Job, only saves that bandwidth on a fresh cache and is not needed for correctness. Run every process sharing a cache as the same user: installing needs write access, which the usual umask grants only to the owner.

### Cache mounts

The images keep their cache at `/var/cache/chtypes` (the dev SDK appends `v2-dev`, so the layout ends up in `/var/cache/chtypes/v2-dev`), created empty and owned by the image's `nonroot` user. Mount a volume or host directory there that outlives the container, so a restart or an image pull does not fetch again; without one the process still fetches, into the container's own layer, and every new container fetches again (under `--read-only` it cannot, and warns at boot). Never bake a filled cache into an image layer of your own: installing over an overlay filesystem's lower layer fails its rename (`EXDEV`). The images declare no `VOLUME` for it: an anonymous volume per container would fetch again on every run and be left behind when the container is removed.

A **named volume** is the simplest: on its first mount Docker copies the empty, `nonroot`-owned directory into it, so it is writable with no `chown`.

```bash
docker run -d --name wavehouse -p 8080:8080 \
  -v wavehouse-data:/app/data \
  -v "$PWD/settings:/app/settings:ro" \
  -v chtypes-cache:/var/cache/chtypes \
  ghcr.io/wave-rf/wavehouse:latest
```

The [compose file](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/compose/standalone.yaml) mounts a `chtypes-cache` volume the same way. A **host directory** works too, for example the cache a host-side WaveHouse or `scripts/fetch-chtypes.sh` already fills: `-v "$HOME/.cache/chtypes:/var/cache/chtypes"`. Linux and macOS builds sit side by side in one layout. On a Linux host the container must run as the directory's owner, because autofetch needs write access to install there: add `--user "$(id -u):$(id -g)"` and give that user a writable data directory too, or `chown -R 65532:65532` a directory dedicated to the container.

**Read-only root filesystem.** The images run with `--read-only` (Kubernetes `readOnlyRootFilesystem: true`) as long as the cache and `/app/data` are mounted writable; nothing else is written.

On **Kubernetes**, mount a volume at the cache path; `fsGroup: 65532` makes it writable by the image's user. Give each pod its own cache (an `emptyDir`, refilled when the pod is replaced, or a StatefulSet's per-pod claim, which survives it); an init container can prefetch into it with the bundled CLI, so the first bind does not wait. A `ReadWriteMany` claim shared by every replica also works ([Sharing a cache](#autofetch-the-cache-and-mirrors)); a Job that prefetches into it before the Deployment scales up saves each replica downloading the same build on a cold cache:

```yaml
spec:
  securityContext:
    fsGroup: 65532
  initContainers:
    - name: chtypes-prefetch       # optional, into this pod's own cache
      image: ghcr.io/wave-rf/wavehouse:latest
      command: ["/app/chtypes", "fetch", "26.8"]
      volumeMounts:
        - { name: chtypes-cache, mountPath: /var/cache/chtypes }
  containers:
    - name: wavehouse
      image: ghcr.io/wave-rf/wavehouse:latest
      securityContext: { readOnlyRootFilesystem: true }
      volumeMounts:
        - { name: chtypes-cache, mountPath: /var/cache/chtypes }
        - { name: data, mountPath: /app/data }
  volumes:
    - name: chtypes-cache
      emptyDir: {}                 # this pod's own; see above for a shared claim
    - name: data
      persistentVolumeClaim: { claimName: wavehouse-data }
    # also mount your settings directory at /app/settings (a ConfigMap, say)
```

### The bundled chtypes CLI

Both images carry the `chtypes` command at `/app/chtypes`, the same SDK version the binary links, and it reads the same `CHTYPES_CACHE`. Run it with `--entrypoint` against the cache volume to prefetch a line, list what is installed and published, or re-hash the installed libraries (add `--strict`, as in `chtypes where --strict`, to turn a cache that cannot be read, or a chtypes 0.x one, into `CHTYPES_CACHE_UNUSABLE` and a non-zero exit, the check boot itself makes):

```bash
docker run --rm --entrypoint /app/chtypes -v chtypes-cache:/var/cache/chtypes \
  ghcr.io/wave-rf/wavehouse:latest fetch 26.10 --cache /var/cache/chtypes
docker run --rm --entrypoint /app/chtypes -v chtypes-cache:/var/cache/chtypes \
  ghcr.io/wave-rf/wavehouse:latest list
docker run --rm --entrypoint /app/chtypes -v chtypes-cache:/var/cache/chtypes \
  ghcr.io/wave-rf/wavehouse:latest verify
```

`fetch` takes several lines, `--platform` (another platform's build, e.g. `linux-amd64` from an arm64 host), and `--offline`; it prints the installed directory of each line. The dev SDK ignores `CHTYPES_ARTIFACTS_URL`, and `WH_CHTYPES_ARTIFACTS_URL` is WaveHouse's own, so neither selects a mirror today.

### Air-gapped deployments

Fetch the lines you need on a machine that can reach the registry, for the deployment's platform, into a directory of their own — `go run github.com/wave-rf/chtypes/go/v2/cmd/chtypes@v2.0.0-dev.15 fetch --platform linux-amd64 --cache ./chtypes-cache 26.8 26.10` (which writes `./chtypes-cache/v2-dev`), or the bundled CLI as above — copy that directory over, mount `./chtypes-cache` at the image's cache path `/var/cache/chtypes` (writable or read-only), or mount `./chtypes-cache/v2-dev` read-only at `/opt/chtypes/v2-dev`, and set `WH_CHTYPES_AUTOFETCH=false`. A tenant on a line it lacks is then unavailable with a cause naming the line, and an API process refuses to boot unless an installed build for its platform opens offline. A cache fetched by another user is readable to the image's user without a `chmod` (the SDK writes with the fetching process's umask, so at 022 others can read, never write); a cache this user still cannot read, for example one fetched under a restrictive umask, refuses boot with `CHTYPES_CACHE_UNUSABLE` naming the path rather than being skipped. Re-fetching it as the user that reads, or with the bundled CLI, which runs as the image's own user, clears that.

### Without Docker

**Release archives and `go install` / building from source** carry no artifact either; with autofetch on, the first bind of each line fetches it into `${XDG_CACHE_HOME:-~/.cache}/chtypes/v2-dev` (or `$CHTYPES_CACHE/v2-dev`, or `clickhouse.chtypes_cache` with `/v2-dev` appended). To fetch ahead, from a checkout:

```bash
scripts/fetch-chtypes.sh        # the test ClickHouse's line (26.8); or name lines: scripts/fetch-chtypes.sh 26.8 26.10
```

which runs `go run github.com/wave-rf/chtypes/go/v2/cmd/chtypes fetch <line>` at the SDK version `go.mod` requires, or, anywhere with Go 1.27, `go run github.com/wave-rf/chtypes/go/v2/cmd/chtypes@v2.0.0-dev.15 fetch <line>`. See the [README's `go install` caveat](https://github.com/Wave-RF/WaveHouse#c-go-install-binary-no-docker).

### Which build CI and the tests use

There is no lock file. CI, the test helpers and `scripts/fetch-chtypes.sh` use the newest build of the line of the pinned test ClickHouse (`internal/chversion`), so a new upstream build of that line is picked up by the next run, still verified as above. CI keeps `~/.cache/chtypes/v2-dev` in a cache keyed on the platform, the line and that build's digest, so a run on a warm cache costs three small requests (resolving the key, and the fetch confirming the build is current) and a new build costs one download; see `.github/workflows/README.md`. The test helpers (`typelayertest`) and the integration and E2E suites fetch into the same per-user cache when it lacks the line, so a fresh checkout needs no manual step.

## Releases

Each release binary is compiled by [GoReleaser](https://goreleaser.com/) (`goreleaser build --single-target`, configured in `.goreleaser.yaml`) on a native runner per platform; `.github/workflows/release.yml` then assembles the archives, `checksums.txt`, the GitHub Release and the image — see [Development → How the server release is built](/development#how-the-server-release-is-built). The release archives attached to each GitHub Release carry a signed [Sigstore](https://www.sigstore.dev/) build-provenance attestation — verify a downloaded archive with `gh attestation verify <file> --repo Wave-RF/WaveHouse --signer-workflow Wave-RF/WaveHouse/.github/workflows/release.yml`. (This covers the prebuilt archives, not `go install`, which compiles from source.)

### Supported Platforms

The binary requires cgo (dlopen only — no static link to the chtypes artifact) and, on Linux, glibc 2.34 or later, which sets the supported platform matrix:

| OS | Architecture |
| -- | ----------- |
| Linux | amd64, arm64 |

macOS arm64 is supported built from source (`go install`, `make build`), since chtypes publishes darwin-arm64 artifacts. Other systems have no published artifact, so even where the binary compiles (macOS amd64 does) it cannot load one: run the [container image](#docker-images) there.

### Creating a Release

```bash
make release-server VERSION=0.1.0
```

That runs the preflight checks (on `main`, clean tree, in sync with `origin`, tag free, CI green on this commit), shows what will be published, and prompts before creating and pushing the annotated `v0.1.0` tag — which is what triggers the release workflow. Tag creation is restricted to repo admins by the `release tag protection` ruleset.

The SDKs release from their own repositories ([`wavehouse-sdk-js`](https://github.com/Wave-RF/wavehouse-sdk-js) and [`wavehouse-sdk-go`](https://github.com/Wave-RF/wavehouse-sdk-go)); a `v*` tag here publishes only the binaries and the container image. Full walkthrough, including what a release publishes and how to verify provenance: [Development → Cutting a release](/development#cutting-a-release).

## Environment Variables

All configuration can be set via environment variables. This is the recommended approach for container deployments. See [Configuration Reference](/configuration) for the full list.

Key variables for production:

```bash
# ClickHouse: only the connection ceiling and the chtypes artifact keys are
# env. The address, HTTP port/scheme, database, user, password, TLS, headers
# and pool sizes are clickhouse.* in the settings directory's config.json.
# Ceiling on open native ClickHouse connections; 0 = none
# WH_CH_MAX_TOTAL_CONNS=0
# chtypes artifacts (see chtypes artifacts): the cache (the images set
# CHTYPES_CACHE=/var/cache/chtypes; mount a volume there), autofetch, and
# the registries a fetch tries (ignored by the 2.0.0-dev SDK)
# WH_CHTYPES_CACHE=
# WH_CHTYPES_AUTOFETCH=true
# WH_CHTYPES_ARTIFACTS_URL=

# How long validating one ingest body may take (a 422 past it), and the most
# a tenant's own ingest.parse_timeout in config.json may raise it to
# WH_INGEST_PARSE_TIMEOUT=1m
# WH_INGEST_MAX_PARSE_TIMEOUT=5m

# Auth: the JWT middleware always runs; its verifier — auth.jwt_secret or
# auth.jwks_url, with audience, issuer and role_claim — is in the settings
# directory's config.json (without either, every request resolves to the
# policy default_role).
# Optional non-JWT operator credential (Authorization: Operator <key>, or the
# X-Operator-Key alias) for break-glass: /v1/ops/* always, and the whole data
# plane while a policy is adopted (with none, data-plane requests are denied
# like anyone else's). Treat it as an admin secret — inject from your secret store, serve only over TLS.
WH_AUTH_OPERATOR_KEY=<strong-random-operator-key>

# Optional shared query cache for several instances (see Multiple instances
# and the shared cache below); the password is a secret like the operator key above.
# WH_CACHE_BACKEND=redis
# WH_CACHE_REDIS_ADDRS=redis:6379
# WH_CACHE_REDIS_PASSWORD=<redis-password>

# Settings directory (required): roles.json, policies.json, pipes.json,
# config.json — the hot-reloadable configuration: the access-control policy
# and its roles, the named pipes, and the tunables including the ClickHouse
# wiring (see the Settings Directory page). Seed it with
# `wavehouse bootstrap [dir]`, set clickhouse.addr in its config.json, write
# your policy to policies.json (the seed ships none — every request is
# denied until you do), and point this variable at it. The directory must
# exist and validate or the process refuses to boot. Container images already preset
# WH_SETTINGS_DIR=/app/settings and ship no directory: omit this line and
# mount (or seed) your directory at /app/settings.
WH_SETTINGS_DIR=/etc/wavehouse/settings
```

## Persistent Storage (REQUIRED for containers)

WaveHouse keeps all embedded state under a single configurable root, `WH_DATA_DIR` (yaml: `data_dir`). Subdirectories are convention, not config:

- `<data_dir>/nats` — embedded NATS JetStream. Holds in-flight events between an ingest POST and the ingest worker → ClickHouse flush, plus a copy of each written event for its tenant's `stream.gap_window_minutes` (settings directory), the history that powers SSE gap-fill across restarts.
- `<data_dir>/pebble` — the Pebble dedup KV (with `dedupe.backend: pebble`, the default): one instance shared by every tenant, each key led by its tenant and table. Only used while some tenant's `dedupe.enabled` is `true` in its `config.json` (opened and closed on reload). It grows with every id kept: with `dedupe.retention` at `"0"` (forever) nothing is ever removed, so size the volume for it or set a [retention](/settings-directory#deduplication), whose expired ids an hourly sweep deletes.

In a Docker / Podman / Kubernetes deployment, **`data_dir` must resolve to a host-backed volume**. The reference compose file `deployments/compose/standalone.yaml` sets `WH_DATA_DIR=/app/data` and binds a `wavehouse-data:/app/data` volume — copy that pattern. The bundled Dockerfiles pre-create `/app/data` and `/app/settings` owned by the nonroot user (UID 65532); the binary creates the `nats/` and `pebble/` subdirectories under `/app/data` itself on first run. Fetched chtypes artifacts live outside `data_dir`, in the images' cache at `/var/cache/chtypes` (`CHTYPES_CACHE`): mount a volume there too in every container that runs the `api` role, as the compose file's `chtypes-cache` volume does ([Cache mounts](#cache-mounts)).

If `data_dir` resolves into the container's writable overlay layer instead, **JetStream state is wiped on every restart**: in-flight events are lost, gap-fill stops bridging restarts, and disk usage accumulates inside `/var/lib/docker` instead of the volume the operator chose.

Beyond persistence, the *speed* of that volume matters: the embedded broker (`mq.backend: embedded`, the default) `fsync`s every event to `<data_dir>/nats` before the ingest endpoint returns `200`, so the volume's `fsync` latency is your ingest latency floor. Managed cloud block storage handles this without thinking; commodity or virtualized substrates (ZFS without a SLOG, qcow2-on-`ext4`, spinning disks) can stall ingest with multi-second `fsync` tails. See [Durability & Storage](/durability) to measure yours before going live. Under [`mq.backend: nats`](#external-nats) the events are not under `data_dir`, and WaveHouse does not require an `fsync` per event: see [Durability](#durability) there.

WaveHouse runs a simple existence check on startup and logs a `WARN` if `<data_dir>/nats` (or `<data_dir>/pebble`, when dedupe is on with the `pebble` backend) is missing or empty:

```text wrap=false
WARN  data directory does not exist — starting with no prior state.
      If this is a redeploy, your persistent volume is not actually
      persisting; verify your mount.
```

On a first-ever run this is expected. On every subsequent run it should be silent — so when this warning *does* fire after a redeploy, that's the most direct signal that the persistent volume isn't actually persisting.

### Distroless Permission Traps (named volume vs bind mount)

WaveHouse images run as the distroless `nonroot` user (UID 65532). Bind mounts and named volumes interact with this differently, and the distroless image has no shell to `chown` things at runtime — so getting the host side of `/app/data` wrong refuses boot in the first lines of the log with a named `data_dir` error and the `chown` remediation attached. `/app/settings` fails differently: the server only reads it, so a mount it cannot read, or that does not validate, is a settings-validation error rather than a `data_dir` one.

**Named volumes** (the recommended pattern):

```yaml
volumes:
  - wavehouse-data:/app/data
```

On first attach to an empty named volume, Docker performs a "copy-up": the contents and ownership of `/app/data` *from the image* are copied into the volume. The bundled `Dockerfile` and `Dockerfile.goreleaser` both pre-create `/app/data` and `/app/settings` with `chown -R 65532:65532`, so the volume inherits the right ownership automatically. **No host-side `chown` needed.** Subsequent restarts reuse whatever's in the volume.

**Settings directory.** The [settings directory](/settings-directory) is *required* — the image ships none, so an unmounted `/app/settings` refuses to boot. It's config, not state, so unlike `/app/data` it is deliberately *not* a `VOLUME` (an anonymous volume would hide the missing mount), and the mount is always a **bind mount** of a directory you edit on the host: the reference compose file mounts the checked-in `deployments/compose/settings/` (the `bootstrap` seed with `clickhouse.addr` pointed at the `clickhouse` service). The server only reads it, and re-reads it on change with no restart. The files must be readable by the server's user (UID 65532 in the bundled images), and `config.json` carries the tenant's secrets — `clickhouse.password`, `auth.jwt_secret` — so do not leave them world-readable once real values are in: restrict the directory to that user (or a group it is in), mount it from a Kubernetes `Secret` rather than a `ConfigMap`, and keep the real values out of version control. `bootstrap` writes the seed `0644` with both secrets empty, so tighten the mode when you fill them in; the checked-in compose directory is fine as it is only because its values are the empty quickstart ones. Validation warns, at boot and on every reload, when `config.json` carries a secret but is world-readable (`config.json: carries auth.jwt_secret but is world-readable (mode 0644)`) — a warning rather than a refusal, since a bind mount or a Kubernetes volume is routinely owned by another user than the server's, and only the others bit counts, so the server's group may read it: a `Secret` volume with `defaultMode: 0400` under the pod's `fsGroup` (the kubelet adds group-read, so the files are `0440`; the default `0644` stays world-readable and warns) or a bind-mounted file at `0640` owned by, or in the group of, UID 65532 is quiet. Don't reach for a named volume here: the image is distroless, so there is no shell to edit the files inside the volume — and editing them is the point.

**Bind mounts** (host directory):

```yaml
volumes:
  - /srv/wavehouse:/app/data
```

Bind mounts do **not** copy-up — Docker exposes the host directory as-is, and the image's pre-created dir is masked entirely. The condition boot enforces is that UID 65532 can **write** to the directory — a freshly `mkdir`'d `root:root` directory at the default mode cannot be, which is the common case, though a root-owned directory with permissive mode bits or an ACL passes. If `/srv/wavehouse` is not writable, the binary refuses to start before it touches the settings directory or ClickHouse — `data_dir` is probed for writability right after the config loads:

```text wrap=false
ERROR  check data_dir  error="data_dir /app/data is not writable; if running in a
       container with a host bind mount, the host directory must be writable by
       UID 65532 (the `nonroot` user in the distroless image); the usual fix is
       `sudo chown -R 65532:65532 /your/host/path`. ...: permission denied"
```

The fix is one host-side command before first start:

```bash
sudo mkdir -p /srv/wavehouse
sudo chown -R 65532:65532 /srv/wavehouse
```

UID 65532 is the canonical distroless `nonroot` user; the same number works regardless of whether your host has a matching name in `/etc/passwd`. The error log includes this remediation hint, so if you see "permission denied" at startup, copy the suggested `chown` command and re-run.

**Settings-directory bind mount** follows the same rule when you seed it with `wavehouse bootstrap` from inside the container (the seed is written as UID 65532); a directory you bootstrap on the host only needs to be readable by that user, since WaveHouse only ever reads it. Named pipes and the access-control policy live in that directory (`pipes.json`, `policies.json`, `roles.json`) and hot-reload on edit — see [Settings Directory](/settings-directory).

## Health Checks

API servers in standalone mode expose liveness and readiness endpoints under the Kubernetes-convention names `/livez` and `/readyz`:

- `GET /livez` — Liveness probe. Returns 200 once the gateway has discovered ClickHouse table schemas at least once. Returns 503 with a diagnostic body while the boot-time schema discovery retry loop is still running (e.g. ClickHouse unreachable, target database missing). After successful boot, `/livez` stays 200 — transient ClickHouse blips at runtime are reflected in `/readyz`, not `/livez`. Over a [nested settings directory](#the-nested-settings-directory) it is 503 while no tenant has completed a first discovery, and 200 from the first tenant's success on.
- `GET /readyz` — Readiness probe. Returns 200 if the gateway is fully booted and every backend it cannot do its job without is answering, 503 otherwise, naming each check that failed: `clickhouse` (every open pool is pinged at once and one that answers is enough; the failure names every pool that did not), `mq` under [`mq.backend: nats`](#external-nats) (the connection is down, or the topology failed its last check — the lease bucket of `coord.backend: nats` included). The shared cache and the dedupe stores are not checks: a tripped breaker falls back to ClickHouse, and a dedupe store that is not answering holds back the records waiting on its dedupe shard while ingest requests are still accepted for as long as the dedupe stage has room. Full behavior in the [API reference](/api#get-readyz--readiness-probe).

**Readiness metrics and logs.** So a replica that left rotation can say afterward which dependency failed, every `/readyz` call records the outcome of each check it runs, exported when [OTLP metrics or Prometheus](#observability) is on:

| Metric | Meaning |
|---|---|
| `wavehouse_readiness_check_ok{check}` | `1` if the check passed the last time it ran, else `0` (it failed, or has not run yet). `check` is `clickhouse` in a process with the `api` or `ingest` role, `mq` under `mq.backend: nats`, and `boot` for the boot diagnostic in a process with the `api` role. Each series is present from boot. |
| `wavehouse_readiness_last_check_timestamp_seconds` | Unix time of the last `/readyz` call, `0` before the first. |

The checks run only when something calls `/readyz`, so these are as old as the last probe: if the timestamp stops advancing, nothing is probing and the gauges are stale. While `boot` fails, `/readyz` answers without running the other checks, which keep their last value (`0` if they have never run), so the alert below reports only `boot` then. Of two concurrent probes, the one that started later wins: an outcome older than the one already recorded is dropped. Each check has 5 seconds to answer: one that hangs fails with a timeout error (`i/o timeout` when the connection could not be opened, `context deadline exceeded` otherwise) and reads `0`. A check runs to the end even if the probe client disconnects first, so a client that went away records no failure. Set the `readinessProbe`'s `timeoutSeconds` above 5 (kubelet's default is 1): with a shorter one, a dependency that answers in between takes the pod out of rotation while its check reads `1`. Every check reads `0` until the first probe, which under a [`startupProbe`](#kubernetes--orchestrator-note) can be minutes after start, so alert only once the process has been probed, and separately on probing that stopped:

```promql
# A check failing (only boot while boot fails), once the process has been probed
(
  wavehouse_readiness_check_ok{check="boot"} == 0
  or (
    wavehouse_readiness_check_ok == 0
    unless ignoring(check) wavehouse_readiness_check_ok{check="boot"} == 0
  )
) and ignoring(check) wavehouse_readiness_last_check_timestamp_seconds > 0

# Probing stopped
time() - wavehouse_readiness_last_check_timestamp_seconds > 60 and wavehouse_readiness_last_check_timestamp_seconds > 0
```

A check that starts failing logs one `WARN`, `readiness check failing`, with `check` and `error`. When it passes again, one `INFO`, `readiness check passing again`, gives `check` and `failed_for`, how long it failed (from the first failing probe to the first passing one). A probe that finds no change logs nothing, so a probe every few seconds adds no lines while the state holds.

`/healthz` remains registered as a **permanent alias** of `/livez` (it's the most widely-recognized name); `/health` and `/ready` are **deprecated aliases**: still served in 0.2.1, and to be removed in a later release ([#818](https://github.com/Wave-RF/WaveHouse/issues/818)). Point new deployments at the `/livez` / `/readyz` names.

Configure your load balancer or orchestrator to use these endpoints.

**Exposure.** Probes share the API server's port (`:8080`) — kubelet probes the container internally, so there's no separate-port convention for them (metrics are the signal that optionally gets its own `prometheus.port`). If you forward `:8080` to the public internet the probe paths become reachable. The **recommended** posture is to keep `/livez`/`/readyz`/`/healthz` to internal callers and expose only **`/v1/health`** publicly (the SDKs' content-free liveness ping, which never touches ClickHouse). `/readyz` pings every open ClickHouse pool on every call, so a public `/readyz` lets an unauthenticated flood become per-request backend pings, and the bare probes disclose boot and readiness state — each unanswering pool's ClickHouse address, database and user, and over a nested directory the failing tenant's id — keeping them internal is a [reverse-proxy/ingress concern](/reverse-proxy#health-probes), and your orchestrator reaches them the internal way (kubelet on the container, LB on the backend) regardless.

### Boot-time degraded mode

If ClickHouse is unreachable when WaveHouse starts (connection refused, missing database, DNS failure, etc.), the gateway no longer exits — it binds `:8080` and serves `/livez` 503 with the latest schema-discovery error as the diagnostic. Schema discovery retries in the background with jittered exponential backoff (each wait a random time below a bound that doubles from 2s to a 60s cap). Once a Refresh succeeds, `/livez` flips to 200 and normal serving begins automatically.

This means:

- The binary itself no longer exits and crash-loops every ~10s under a supervisor. Process state is preserved across CH outages.
- An operator can `curl /livez` and read the exact failure mode instead of grepping a restart-loop log.
- `/v1/ingest?table={table}` and the other schema-aware endpoints answer `503` with `Retry-After: 5` (`schema not loaded yet`) until discovery succeeds — not a `404`, since the table may well exist.

**Important — orchestrator restart semantics.** `/livez` returning 503 during the retry window is what most LB / `depends_on` setups want (route around the unready instance, hold dependents), but a Kubernetes `livenessProbe` pointed at `/livez` will still mark the pod unhealthy and restart it after `failureThreshold × periodSeconds` elapses (default ~30s) — effectively re-creating the restart loop at a slower cadence. Use a `startupProbe` to gate liveness/readiness until the first successful schema discovery (see the K8s example below). Docker `HEALTHCHECK` marks the container `(unhealthy)` but does not restart it by default, so docker-compose deployments don't need a separate startupProbe-equivalent — the `HEALTHCHECK`'s `--start-period=15s` plus `service_healthy` dependency wait covers the same idea at a smaller scale.

### Docker `HEALTHCHECK`

Both bundled Dockerfiles (`deployments/Dockerfile` and `deployments/Dockerfile.goreleaser`) ship a built-in `HEALTHCHECK` that probes `/livez` every 10 seconds. Because the runtime image is distroless (no shell, no `curl`/`wget`), the check uses the binary's own `health` subcommand:

```dockerfile
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
  CMD ["/app/wavehouse", "health"]
```

The `health` subcommand is a thin client that does an HTTP `GET http://127.0.0.1:$WH_SERVER_PORT/livez` and exits 0 (200 OK) or 1 (anything else). It honors `WH_SERVER_PORT` so it tracks whatever port the server is actually listening on.

You can run it manually for debugging:

```bash
docker exec my-wavehouse /app/wavehouse health
echo $?   # 0 = healthy, 1 = unhealthy
```

`docker ps` will show `(healthy)` / `(unhealthy)` in the STATUS column once the start-period elapses.

### Compose `depends_on: service_healthy`

The Dockerfile `HEALTHCHECK` lets dependent services wait for WaveHouse to be ready before starting:

```yaml
services:
  wavehouse:
    image: ghcr.io/wave-rf/wavehouse:latest
    # HEALTHCHECK is inherited from the image — no override needed.

  my-frontend:
    image: my-frontend:latest
    depends_on:
      wavehouse:
        condition: service_healthy
```

If you need different intervals (e.g. faster probes for E2E tests), override per-service via the compose `healthcheck:` block — that replaces the image's HEALTHCHECK for that container.

### Kubernetes / orchestrator note

K8s `livenessProbe` and `readinessProbe` use kubelet HTTP probes from outside the container — they don't go through the Dockerfile `HEALTHCHECK` at all. Configure them directly against `/livez` and `/readyz` in the PodSpec, and add a `startupProbe` so the boot-time schema-discovery retry window doesn't trip liveness and restart the pod:

```yaml
startupProbe:
  httpGet: { path: /livez, port: 8080 }
  # allow up to 5 min for first schema discovery (30 × periodSeconds)
  failureThreshold: 30
  periodSeconds: 10
livenessProbe:
  httpGet: { path: /livez, port: 8080 }
readinessProbe:
  httpGet: { path: /readyz, port: 8080 }
  # above the 5s each readiness check has, so the metrics agree with kubelet
  timeoutSeconds: 6
```

Don't name WaveHouse's own Service `wh` or `wh-*`. kubelet injects `WH_SERVICE_HOST` and friends into every pod in the namespace started after such a Service exists, WaveHouse's own pods included, and the strict environment check refuses them — not at deploy time, but on the next restart. Any Service in the namespace named that way has the same effect; `enableServiceLinks: false` on the pod spec turns the injection off. See [Configuration → Loading Order](/configuration#loading-order).

Until `startupProbe` succeeds, kubelet doesn't run `livenessProbe` or `readinessProbe` against the pod — so a slow or temporarily-unreachable ClickHouse can't restart-loop the pod via the liveness path. Size `failureThreshold` to your expected worst-case CH boot time; the default 30 × 10s = 5min is generous and works for compose-on-NAS-style deployments where CH and WaveHouse can race during a host reboot.

## Stopping

`SIGTERM` or `SIGINT` begins a graceful stop in three bounded phases whose budgets add up:

1. **Drain**, within [`server.shutdown_timeout`](/configuration#server) (default 10s). The listener stops accepting, every open [SSE stream](/api#get-v1stream--server-sent-events-stream) is ended at once, gap-fill in progress included (clients reconnect and resume from `Last-Event-ID`), and in-flight requests and the ingest worker's in-hand batches finish. A settings reload caught mid-hook gives up too. Whatever is still open at the deadline is force-closed.
2. **Release**, within a fixed 5s. The stores (embedded NATS, the Pebble dedupe store, the cache, ClickHouse) and the type layer's compiled handles close; one still closing at the deadline is abandoned, the ones after it are left to the exit, and both are named in the log.
3. **Flush**, within a fixed 3s. Telemetry is flushed last, on its own budget, so the lines the release logged reach the collector even when a close was slow.

Only the drain scales with the deployment's workload, so it is the one operators tune; the other two are constants.

A second `SIGTERM`/`SIGINT` while the stop is running abandons it and exits non-zero immediately. `SIGHUP` reloads the [settings directory](/settings-directory) during normal operation and is ignored once a stop has begun.

Size the orchestrator's kill grace at `server.shutdown_timeout` plus 8s: at the default a stop needs up to 18s before it should be `SIGKILL`ed, and raising the timeout raises that total by the same amount. Docker's default `stop_grace_period` is 10s, so the [compose file](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/compose/standalone.yaml) sets `stop_grace_period: 25s`, that bound plus headroom; on Kubernetes the equivalent is `terminationGracePeriodSeconds`, whose 30s default already covers it — raise it if you raise `server.shutdown_timeout`. A stop with nothing in flight takes well under a second either way, unless OTLP export is on and the collector is unreachable: the flush then waits out its 3s.

## External NATS

With `mq.backend: nats`, WaveHouse's message queue is a NATS JetStream cluster you run, shared by every WaveHouse process that points at it. This is what makes more than one replica, or a [split by role](#one-deployment-per-role), possible. **WaveHouse never creates, changes, purges or deletes a stream, a durable consumer or a KV bucket there.** You create them, WaveHouse checks them at boot, and it refuses to start until they are right. The only objects WaveHouse creates are short-lived consumers on the history stream, for SSE replays, which the server removes on its own when they are idle.

### What WaveHouse needs

- **N ingest partition streams.** Partition `p` holds `<prefix>.ingest.<p>.>`, and each row's subject is `<prefix>.ingest.<p>.<s>.<tenant>.<table>`, where `s` is one of its V shards. It has work-queue retention: a row stays until the ingest worker has written it and acked it, even while no consumer covers it, and is deleted then, so one tenant whose ClickHouse is down keeps only its own rows on disk. Each partition also republishes every row it stores to `<prefix>.live.<tenant>.<table>`, the same subject without the partition and shard. No stream holds that subject: every API process subscribes to it for its live SSE events. Each partition allows direct gets (`allow_direct`), which is how an SSE replay reads the rows still waiting on it. A work queue takes no consumer beside the ingest durables whose subjects overlap theirs, so a debugging consumer on a partition is refused; get a row directly instead. A table's events always go to the same partition and shard, chosen by a consistent (jump) hash of the tenant and table: the tenant's other tables spread over the partitions, and raising N to N′ moves (N′−N)/N′ of the tables, each into one of the new partitions (about 1/N′ for one more), and lowering it moves only the removed partitions' tables; V the same. Each partition has no age limit (an age limit would drop rows not yet written), and `discard: new` with a byte limit: a full partition refuses new events with `503` and `Retry-After: 30`, for every tenant in it.
- **A durable per shard on every partition,** `wh-ingest-<s>` for shard `s` (unpadded, so a name never changes when V grows), filtering `<prefix>.ingest.<p>.<s>.>`, with `priority_policy: pinned_client` in the priority group `wavehouse` and a pinned TTL (`priority_timeout`) of at least 10 seconds, twice the 5 seconds between the pulls that keep the pin of a shard at its share of held rows, or stopping. The ingest processes share the shards out (see [Scaling ingest processes](#scaling-ingest-processes)), and the server delivers a shard to one puller at a time, the one it pinned; the pin lapses once its holder stops pulling for the TTL, and a holder that stops cleanly releases it once it has written what it holds, rather than letting it lapse. A shard durable has no cap on the rows it has delivered and not had acked (`max_ack_pending: -1`): the rows one tenant's ClickHouse refuses wait there to be retried, and a cap would let them stop the shard's other tables ([Limits that differ from the embedded queue](#limits-that-differ-from-the-embedded-queue)).
- **The dedupe stream,** which holds `<prefix>.dedupe.>` (named `<PREFIX>_DEDUPE` by the generated manifests, `WH_DEDUPE` for `wh`; WaveHouse finds it by subject). With dedupe on for a table, a record that carries a dedupe id waits here, on `<prefix>.dedupe.<s>.<tenant>.<table>`, until a dedupe worker has checked its id against the dedupe store and published it to its partition; `s` is the table's dedupe shard, one of [`dedupe.shards`](/configuration#dedupe), chosen by a consistent hash of the tenant and table. It has work-queue retention, no age limit, and `discard: new` with a byte limit, as a partition has, and it does not republish: a record reaches the live subject only from its partition, after it has passed dedupe. Every process needs it, whether or not a tenant has dedupe on.
- **A durable per dedupe shard on the dedupe stream,** `wh-dedupe-<s>` ([`mq.nats.dedupe_consumer`](/configuration#external-nats-mqnats) names another prefix), filtering `<prefix>.dedupe.<s>.>`, with the same pinned-client settings and no `max_ack_pending`, as a partition's shard durables have. The processes running the `dedupe` role share the dedupe shards out as the ingest processes share the ingest shards.
- **The history stream,** which holds `<prefix>.hist.>` and has no sources: the ingest workers write each row to it once the row is in ClickHouse, before they ack it off its partition. An SSE replay (`Last-Event-ID`) reads the written rows from it and the waiting ones from the partition. It is best effort: a row written while the history is unavailable (deleted, or electing a leader) reaches ClickHouse but no later replay, and a full or missing history never holds up ingest. Its `max_age` is the longest a written row stays replayable, counted from the write (a history that reaches its `max_bytes` drops its oldest rows sooner), so set it to at least the longest [`stream.gap_window_minutes`](/settings-directory#streaming) among the tenants you serve. The generated manifests use `15m`, the seed's default window; the API processes check at boot and after each reload, and warn once per tenant and window (again only if that tenant's window changes) for each tenant whose window is longer.
- **One dead-letter stream** holding `<prefix>.dlq.>`, shared by every tenant.
- **The lease bucket,** a KV bucket named `<prefix>_coord` (`wh_coord`; [`coord.nats.bucket`](/configuration#nats-leases-coordnats) names another), where [`coord.backend: nats`](/configuration#backends) holds the ingest and the dedupe processes' leases. Every process running the `ingest` or the `dedupe` role needs it, because `mq.backend: nats` refuses `coord.backend: local` there. Keep one value per key (`history: 1`), allow direct gets (`allow_direct`, which nack and `nats kv add` always set, because the `wavehouse` user reads leases only that way), and set no `ttl`: a lease expires on its candidates' clocks, and a key the server expires would end a live holder's lease. Boot checks it only in a process with `coord.backend: nats`, and refuses while it is missing.

### Create the topology

1. **Run NATS 2.14 or later** with JetStream on file storage. The shards need pinned-client priority groups and unpinning, which arrived in 2.11, and a consumer reset to its ack floor, which arrived in 2.14; boot refuses an older server. 2.15.x, the line the external-NATS tests run against and the embedded broker runs, is recommended, and boot warns on any other line. [`deployments/nats/values.yaml`](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/nats/values.yaml) is a values file for the [NATS Helm chart](https://github.com/nats-io/k8s): a three-node cluster with one account and two users, `nack` for the JetStream controller and `wavehouse` for WaveHouse, whose passwords come from a `nats-users` Secret.
2. **Generate the streams, consumers and lease bucket** as [nack](https://github.com/nats-io/nack) resources (nack's `KeyValue` needs its control-loop mode):

   ```bash
   wavehouse mq manifests --partitions 4 --shards 32 --prefix wh --replicas 3 > jetstream.yaml
   ```

   [`deployments/nats/jetstream.yaml`](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/nats/jetstream.yaml) is its output for four partitions of eight shards (`--partitions 4 --shards 8`) and one dedupe shard. Pass the names, counts and timeout you configure: `--ingest-consumer` for `mq.nats.ingest_consumer`, `--dedupe-shards` for [`dedupe.shards`](/configuration#dedupe), `--dedupe-consumer` for `mq.nats.dedupe_consumer`, `--history-stream` for `mq.nats.history_stream`, `--publish-timeout` for `mq.nats.publish_timeout` (the partitions' duplicate window follows it), `--ack-wait` for [`mq.ack_wait`](/configuration#message-queue-nats) (every shard durable's `ack_wait` must be at least the worker's), and `--coord-bucket` for `coord.nats.bucket`. The streams' byte limits are sized for the servers' file store, `--file-store` (see [Sizing the file store](#sizing-the-file-store)); the other sizes (the history's `maxAge`, `maxMsgsPerSubject`) are starting points: tune them before you apply.
3. **Generate the `wavehouse` user's permissions for the same V** (and the same `--dedupe-shards` and `--dedupe-consumer`, when you set them), and replace the user's `permissions` block in `values.yaml` with the output (see [Permissions](#permissions)). The shipped values cover eight shards and one dedupe shard. Boot probes every shard durable, the dedupe shards' included, as the `wavehouse` user and refuses to start while the user may not pull from one, so permissions generated for a smaller V stop boot rather than leave shards unpulled:

   ```bash
   wavehouse mq permissions --shards 32 --prefix wh
   ```

4. **Apply the values and the manifests,** in any order: WaveHouse publishes nothing until all of them pass its boot check. A partition keeps every row until the ingest worker acks it, so a missing durable only delays rows.
5. **Start WaveHouse** with `mq.backend: nats`, `coord.backend: nats` and the [`mq.nats`](/configuration#external-nats-mqnats) block: the server URLs, the `wavehouse` user and a mounted password file, and `partitions` and `shards` equal to the N and V you generated, with `dedupe.shards` equal to the `--dedupe-shards` you generated. Boot waits up to `mq.nats.topology_wait` (60s) for the cluster and your resources, because on Kubernetes they may roll out together, then refuses to start and logs every finding at once. A finding marked `recommended` is logged and does not stop boot.

The generated manifests satisfy every required finding (pass `--dedupe-lease` when your `dedupe.lease` is not the default). Some you may meet when you write your own:

- A partition must use `retention: workqueue`, allow direct gets (`allow_direct: true`) and republish to the live subject: `republish: {source: <prefix>.ingest.<p>.*.>, destination: <prefix>.live.>}`, which drops the partition and shard tokens. No stream may hold `<prefix>.live.>`. The history must hold exactly `<prefix>.hist.>`, have no sources and acknowledge its publishes (`no_ack` unset). `discard: old` is recommended for it, so a full history keeps the newest rows for SSE; either way it never holds up ingest.
- A partition's `duplicate_window` must cover every attempt of one publish: three times `mq.nats.publish_timeout`, plus half a second. A publish that got no answer is retried with the same message id, so the partition stores it once. The generated `2m` covers the default `5s`; `wavehouse mq manifests --publish-timeout <timeout>` widens it for a longer timeout.
- It must also cover [`dedupe.lease`](/configuration#dedupe) twice over, plus a second: the lease, the lease rounded up to whole seconds, and one more second (61s for the default 30s). With dedupe on, a record whose publish to its partition had an outcome its dedupe worker never learned, because the worker died, keeps its id claimed until the lease lapses, and the next worker publishes it again no earlier than that, under the same idempotency key; the partition drops the copy only while it still remembers the first, so a record the dedupe stage delivers again only after the duplicate window has passed is stored twice. The shipped `2m` covers any lease up to `59s`; for a longer one, `wavehouse mq manifests --dedupe-lease <lease>` widens it.
- A tenant with dedupe on whose finite [`dedupe.retention`](/settings-directory#deduplication), for the tenant or one of its tables, is shorter than the partitions' `duplicate_window` is logged at `WARN`, at boot and after every reload. An id re-sent after its retention but inside the window would be claimed again and then dropped by the partition, while the client is told it was accepted. The settings directory refuses a retention under `2m`, the embedded queue's window, but cannot see yours: keep retention at least as long as the window, or `"0"`.
- The dedupe stream must hold `<prefix>.dedupe.>` with `retention: workqueue`, `discard: new`, a byte limit and no age limit, on file storage, and must not republish: SSE subscribers would be sent records not yet deduped. Its `duplicate_window` must cover every attempt of one publish, as a partition's must. The generated stream records the dedupe shard count in its metadata (`wavehouse.dev/dedupe-shards`), and a process configured for another `dedupe.shards` refuses it. Each dedupe shard's durable must meet what the next four findings ask of a shard durable.
- Each shard durable needs `max_expires` unset or at least 5 seconds. WaveHouse's pulls wait at most a second today; the floor leaves room for longer ones, since the server refuses a pull that asks for more than `max_expires`.
- Each shard durable needs `max_ack_pending: -1`, no limit. Under a limit, the rows one tenant's ClickHouse refuses, which stay unacked while they wait to be retried, stop every other table in the shard once they reach it.
- Each shard durable needs `max_deliver: -1`. With a limit, a row that failed that many times would stay on its partition and never be delivered again.
- Each shard durable must filter exactly its shard's subjects and use `pinned_client` in the group `wavehouse`, with a pinned TTL of at least 10 seconds. The server renews a pin only when its holder sends a new pull, so a shorter TTL lets a live holder that is at its share of held rows, or stopping, lose its pin between its 5-second renewals. A TTL of 15 seconds or more is recommended against: a dead holder's shard is received by another process only once its pin lapses.

WaveHouse checks the topology again every five minutes, and as soon as it reconnects to the cluster, and never repairs it. If you delete a partition, its publishes answer `503` with `Retry-After: 5`. If you delete one of the N×V configured shard durables (`wh-ingest-0` to `wh-ingest-<V−1>` on each of the N partitions), or the connection is closed for good (for example, its credentials are revoked), the ingest worker ends and the process exits, so that the orchestrator restarts it and the next boot names what is missing. A deleted dedupe shard durable ends the dedupe worker and its process the same way. An ingest worker that stayed up without its queue would leave the API accepting events that nothing writes.

### Sizing the file store

Each server reserves the `maxBytes` of every stream replica it holds against its JetStream file store, `max_file_store`, and refuses a stream that does not fit (JetStream error `10047`, insufficient storage resources). With three replicas on three servers every server holds a replica of every stream, so the streams' `maxBytes` together must fit in each server's store. The NATS Helm chart sets `max_file_store` to `config.jetstream.fileStore.maxSize`, else to the JetStream PVC's size: `100Gi` in the shipped [`values.yaml`](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/nats/values.yaml).

`wavehouse mq manifests --file-store <size>` (default `100Gi`) sizes the streams for that store: each partition gets 15% of it, the dedupe stream 5% (`--dedupe-max-bytes` sets another size), the history 10% and the dead-letter stream 5%. The shipped manifests, with four partitions, reserve `80Gi` of the `100Gi`, leaving a fifth for what else the store holds (the Raft logs of a replicated stream, the lease bucket, the store's own overhead). A partition's size does not follow N, so lowering N never needs more store while the removed partitions drain. The generator refuses streams that together reserve more than `--file-store`: from six partitions at the defaults, set `--partition-max-bytes`, `--dedupe-max-bytes` or a larger store. If you change the PVC, pass its size as `--file-store` and apply the regenerated manifests.

### Durability

The two backends make a `200` from `POST /v1/ingest` durable in different ways:

- **Embedded** (`mq.backend: embedded`): the one JetStream server `fsync`s every event to `<data_dir>/nats` before the `200`. There is one copy, so only the disk stands behind it.
- **External NATS** (`mq.backend: nats`): the `200` comes after the partition stream acks the publish (the dedupe stream, for a record that carries a dedupe id), and a stream with 3 or more replicas acks only once a Raft quorum of its servers has stored the event. WaveHouse does not require `sync_always` on your servers, and [`values.yaml`](https://github.com/Wave-RF/WaveHouse/blob/main/deployments/nats/values.yaml) does not set it: an acked event survives the loss of any server short of a quorum, so its durability comes from placing the replicas in separate failure domains (zones, racks or hosts), not from each server's disk. Losing a quorum's servers at once, before they sync, can lose events they acked.
- **External NATS at one replica:** no second copy exists, so the server's `sync_interval` (2 minutes unless you set it) governs. Events stored since the last sync can be lost if that server crashes. Boot logs a `recommended` finding for every partition, dedupe, history or dead-letter stream with fewer than 3 replicas, and still starts, so a one-server development cluster works. For production, generate the manifests with `--replicas 3` (the default) on a cluster whose servers do not share a failure domain, or set `sync_always` on a one-server cluster and accept the per-event `fsync` cost that [Durability & Storage](/durability) describes. `sync_always` does not reach a stream with `persist_mode: async`, which flushes in the background, so boot refuses that mode on an ingest partition and on the dedupe stream, and recommends against it on the dead-letter stream.

### Permissions

The `wavehouse` user in `values.yaml` has exactly what WaveHouse needs: it can publish to its subjects, read stream and consumer info and list consumer names, pull from, unpin and reset each shard durable and each dedupe shard durable and ack the rows it delivers, publish written rows to the history, create, pull from and delete consumers on the history stream, subscribe to the live subject, read a stored message from a stream by direct get or message get, and read and write the `lease.` keys in the lease bucket (a KV write is a publish to the key's subject, and a read is a direct get). It cannot create, change, purge or delete a stream or a bucket, nor create a durable on a partition, nor ack for another consumer, nor write another key. The two read entries, `$JS.API.DIRECT.GET.*` and `$JS.API.STREAM.MSG.GET.*`, name the stream with a wildcard, as the shard entries do, so the block does not depend on N: the user can therefore read a message from any stream of the account, the dead-letter stream and the lease bucket included. Keep the account to WaveHouse's streams, or replace the two wildcards with one entry per partition. The permissions are written for the default prefix `wh`, history stream `WH_HISTORY`, durables `wh-ingest-<s>` with eight shards, the dedupe durable `wh-dedupe-0` of one dedupe shard, and bucket `wh_coord`. They name every shard's durable one by one, because a NATS wildcard is a whole token (`wh-ingest-*` names no durable), so print them for your settings with `wavehouse mq permissions --shards <V>` (and `--prefix`, `--ingest-consumer`, `--dedupe-shards`, `--dedupe-consumer`, `--history-stream`, `--coord-bucket` and `--js-domain` as you set them), and paste the block into the user's entry. For two shards and one dedupe shard:

```yaml
publish:
  allow: [wh.ingest.>, wh.dedupe.>, wh.hist.>, wh.dlq.>, $JS.API.INFO, $JS.API.STREAM.NAMES, $JS.API.STREAM.INFO.*,
          $JS.API.CONSUMER.INFO.*.*, $JS.API.CONSUMER.NAMES.*,
          $JS.API.DIRECT.GET.*, $JS.API.STREAM.MSG.GET.*,
          $JS.API.CONSUMER.MSG.NEXT.*.wh-ingest-0, $JS.API.CONSUMER.MSG.NEXT.*.wh-ingest-1,
          $JS.API.CONSUMER.MSG.NEXT.*.wh-dedupe-0,
          $JS.API.CONSUMER.UNPIN.*.wh-ingest-0, $JS.API.CONSUMER.UNPIN.*.wh-ingest-1,
          $JS.API.CONSUMER.UNPIN.*.wh-dedupe-0,
          $JS.API.CONSUMER.RESET.*.wh-ingest-0, $JS.API.CONSUMER.RESET.*.wh-ingest-1,
          $JS.API.CONSUMER.RESET.*.wh-dedupe-0,
          $JS.ACK.*.wh-ingest-0.>, $JS.ACK.*.wh-ingest-1.>,
          $JS.ACK.*.*.*.wh-ingest-0.>, $JS.ACK.*.*.*.wh-ingest-1.>,
          $JS.ACK.*.wh-dedupe-0.>, $JS.ACK.*.*.*.wh-dedupe-0.>,
          $JS.API.CONSUMER.CREATE.WH_HISTORY.>, $JS.API.CONSUMER.MSG.NEXT.WH_HISTORY.>,
          $JS.API.CONSUMER.DELETE.WH_HISTORY.>, $KV.wh_coord.lease.>,
          $JS.API.DIRECT.GET.KV_wh_coord.$KV.wh_coord.lease.>]
  deny:  [$JS.API.STREAM.CREATE.>, $JS.API.STREAM.UPDATE.>, $JS.API.STREAM.DELETE.>,
          $JS.API.STREAM.PURGE.>, $JS.API.CONSUMER.DURABLE.CREATE.>]
subscribe:
  allow: [_INBOX_wh.>, wh.live.>]
```

An ack goes to the subject the server delivered the row with, which names the stream and the consumer: `$JS.ACK.<stream>.<consumer>.…` by default, and `$JS.ACK.<domain>.<account hash>.<stream>.<consumer>.…` on a server with the `js_ack_fc_v2` feature flag. The two `$JS.ACK` entries per shard, and per dedupe shard, cover both layouts. WaveHouse's history consumers ack nothing.

Boot checks the permissions against the topology with requests the server rejects on their merits, so none changes anything: it sends each shard durable a pull request and an unpin request (a pull whose heartbeat is more than half its expiry, an unpin naming no priority group), so neither delivers a row nor moves a pin; each partition a direct get and a message get for a sequence no stream reaches; and the history a publish that expects a stream no server has, so nothing is stored. It also subscribes to the live subject. A `required` finding names every durable, partition or subject whose request the server refused, with the `wavehouse mq permissions` command to regenerate them, so a `wavehouse` user still on an earlier release's permissions stops boot rather than serving SSE without live events or replays. The check runs again every five minutes. A consumer request the server refuses at any other time is logged as an error and sets `wavehouse_mq_topology_ok` to `0` at once, until a check passes again. The reset permission is not probed, since a valid reset request moves the durable back to its ack floor; `wavehouse mq permissions` always grants it with the other two.

**Under a JetStream domain** (`mq.nats.js_domain`), WaveHouse sends every JetStream API request and every lease write under `$JS.<domain>.API.`, including the pulls that keep a busy or stopping shard's pin. A server in that domain maps those subjects to the plain `$JS.API.…` before it checks permissions, while a server outside it, such as a leafnode WaveHouse connects through, checks them as sent. `wavehouse mq permissions --js-domain <domain>` allows and denies every such subject in both forms, so the same block works either way.

WaveHouse's replies arrive under `_INBOX_<prefix>.>`, and its live events under `<prefix>.live.>`, which is why the subscribe permission can be that narrow.

**Publishing to `<prefix>.ingest.>`, `<prefix>.dedupe.>` or `<prefix>.dlq.>` is trusted as WaveHouse itself.** The ingest worker takes the tenant from the subject and writes the event as published (the dedupe worker passes a record on to its partition the same way), so a principal with that right writes to any tenant without passing authentication, policy or schema validation. Grant it to the `wavehouse` user alone. Publishing to `<prefix>.hist.>` feeds every tenant's SSE replays directly; grant it to the `wavehouse` user alone, whose ingest workers write there. Publishing to `<prefix>.live.>` feeds every tenant's live SSE events directly; grant it to no one, the `wavehouse` user included, since only the partitions' republish writes there. (`nack` has full access to the account; keep its credentials to the controller.)

### Limits that differ from the embedded queue

- **Per-tenant budgets are not enforced.** A tenant's [`mq.max_bytes_gb`](/settings-directory#message-queue) is not applied; a partition's byte limit is shared by the tenants in it. `maxMsgsPerSubject` with `discardPerSubject: true`, which the generated manifests set, refuses one tenant's table once it holds that many unwritten rows, before it fills the partition.
- **The dedupe stream is shared by every tenant.** Its byte limit bounds the records of every tenant that wait to be deduped: a full dedupe stream refuses new records that carry a dedupe id with `503` and `Retry-After: 30`, for every tenant, while records without one, and tenants with dedupe off, are not affected. `maxMsgsPerSubject` refuses one tenant's table at that count of records, which is no guarantee the stream is not full first: the byte limit counts bytes, and one table's large records can fill the stream below its count, for every tenant. A dedupe store that cannot answer for a dedupe shard holds that shard's records on the stream, in order, until it can; the other dedupe shards keep flowing, so more dedupe shards shrink what one slow store holds back. A full partition, or a table at its `maxMsgsPerSubject` in one, holds a dedupe shard the same way: the dedupe worker keeps the refused record and tries it again under a backoff, and publishes nothing behind it in the shard ahead of it, other tables' records included. So one tenant's records filling a partition hold every table of their dedupe shard, which at `dedupe.shards: 1` is every tenant with dedupe on, until the partition has room; the records wait on the dedupe stream, and when it fills, records that carry a dedupe id are answered `503` with `Retry-After: 30`.
- **A shard's delivery can stall on one tenant.** If one tenant's ClickHouse hangs, its unwritten rows can fill its shard's share of the rows the ingest process may hold (see [Scaling ingest processes](#scaling-ingest-processes)), and then delivery pauses for every table in that shard, about 1/(N×V) of the tables. The other shards of the same process keep their own shares and keep flowing. More shards shrink that share.
- **Rows handed back for a retry wait under their shard's durable, and are retried at growing intervals.** A ClickHouse that refuses inserts outright does not take up the process's share: its rows are handed back to the partition for a delayed retry, as are the rows of a tenant with no ingest limits adopted. They stay unacked while they wait, and a shard durable has no `max_ack_pending`, so however many there are, the shard's other tables keep being delivered. `wavehouse_ingest_shard_ack_pending` in [Monitoring](#monitoring) shows how many wait. What to know:
  - A row delivered again comes ahead of rows not yet delivered, so a large backlog coming due at once would hold the other tables' rows up while it is handed back again. A row handed back with a delay therefore waits that delay doubled for each delivery it has had after its first, up to five minutes (a longer delay asked for is kept), and then up to as long again, a random share that keeps rows handed back together from coming due together. A row left to its delay can so wait up to ten minutes, or twice a longer delay asked for, whatever the tenant's [`ingest.retry_backoff_max`](/settings-directory#ingest).
  - The wait ends once the ClickHouse takes rows again. When the backoff it was retried under closes, on the first answer from it that is not an outage (to a new row's insert, or a waiting row's whose delay ran out), the worker asks the NATS server for the rows it handed back to wait for that ClickHouse (for the one table, when the table alone was refused). It asks for them at about 20,000 rows a second, which limits the requests and promises nothing of the deliveries: rows asked for come ahead of new ones, so a shard that hands them on more slowly keeps its other tables waiting behind them. The log line that reports the recovery counts the rows asked for (`rows_retried_now`), not the rows delivered: a request the server does not get leaves its row to its delay. A table still refused on its own is left out when its ClickHouse recovers. The rows of a tenant that had no ingest limits are asked for the same way once a reload has given it some: by the first of its rows the worker then sees, a new one or a waiting one whose delay ran out, less the tables a backoff still keeps waiting, which that backoff asks for when it closes. What still waits its delay out: rows past the first million an ingest process remembers (about 130 MB of its memory at the most), and rows whose shard changed owner after they were handed back.
  - While the outage lasts each waiting row is still delivered to the worker and handed back again once per wait: for a backlog of a million rows, a few thousand deliveries a second across its shards.
  - The NATS servers track every waiting row. The rows are bounded by what the partition holds: its `maxBytes`, and `maxMsgsPerSubject` for a table.
  - A shard durable that a lower N or V left behind, still draining, keeps the `max_ack_pending` it was created with: the regenerated manifests leave it out and boot only warns about it. Until its cap is taken off (`maxAckPending: -1` on its `Consumer` resource, or `nats consumer edit`), rows waiting to be retried can still fill it and stop that shard.
  - A new owner that takes a shard over from a process that died resets the durable, which delivers every waiting row again at once, not only the ones the dead process held: the shard's other tables wait while that backlog is handed back.
- **A shard's share caps its batches.** A batch holds at most what its shard's share of `mq.max_ack_pending` allows: an even share over the shards the process holds (about 3,000 rows each at the default 100,000 for a process holding 32 shards), never under twice `mq.prefetch` (1,000 rows, the floor past a hundred shards), against the whole 100,000 a tenant's tables share under the embedded queue. Rows narrower than the share allows — under about 85 bytes of JSON at 32 shards, under about 260 at the floor — never reach the seed's `ingest.max_batch_bytes` and flush on the timer: the shard's tables are written at most about one share per `ingest.max_batch_wait_ms`, some 600 rows a second at 32 shards and 200 at the floor, however fast they arrive. Lower `ingest.max_batch_bytes`, or raise the shard's share: raise `mq.max_ack_pending`, and past a hundred shards, where the floor, twice `mq.prefetch`, is what binds, raise `mq.prefetch` as well (at most `mq.max_ack_pending`) ([Ingest](/settings-directory#ingest)).
- **Dead-lettered rows share one stream.** Its `discard: old` evicts the oldest rows when it is full; with `maxMsgsPerSubject` set, it evicts per table, so one tenant's flood evicts only its own rows. `GET /v1/ops/dlq/stats?tenant=` answers `200` with zeros for a tenant that has never parked a row, where the embedded queue answers `404`.
- **SSE replay of written rows is best effort.** A row written while the history stream is unavailable, for example full with `discard: new`, deleted, or electing a leader, is in ClickHouse but in no later replay. The ingest worker logs each batch it could not record at `WARN`, `wavehouse_mq_publish_duration_seconds{kind="history"}` records each such batch under a `result` other than `ok`, and a deleted history fails the topology check (`wavehouse_mq_topology_ok`). Live events do not pass through the history. An API process that loses its connection to the cluster ends its open SSE streams once it is back, so each client replays what it missed from its `Last-Event-ID`.

### Choosing and changing N

A table lives in one partition, so one table's ingest rate is bounded by what one stream can take, and a tenant's tables spread over the partitions. N must match `mq.nats.partitions` in every process. Raising it to N′ moves (N′−N)/N′ of the tables, each into one of the new partitions; lowering it moves only the tables of the partitions removed. A moved table's events are not in order across the move. An SSE replay still finds the rows such a table queued before the move: it reads every partition the table has lived in, and any removed partition that still exists. WaveHouse publishes only to partitions `0` to `N−1`, and its ingest worker also drains the shard durables left on any stream holding ingest subjects outside them (the generated `preventDelete` keeps them), so lowering N loses no rows; a stream with no shard durable is only reported, since nothing can drain it.

Every generated partition records its index and N in its metadata (`wavehouse.dev/partition`, `wavehouse.dev/partitions`), and a process configured for another N refuses them. So change N by regenerating: `wavehouse mq manifests --partitions <new N>`, and apply the whole output, which updates every partition's metadata. From then until every process runs the new N, the processes still on the old N report `wavehouse_mq_topology_ok` `0` at their next check and cannot restart, so roll out promptly.

- **To raise N,** apply the regenerated manifests, then roll WaveHouse out with the new N, promptly. Until every ingest process runs the new N, processes on the old and new N share the shards out differently, so some shards (the new ones among them) may have no owner: their rows wait on the partitions, and `wavehouse_ingest_shards_unowned` reads above `0` until the rollout ends.
- **To lower N,** apply the regenerated manifests, then roll WaveHouse out with the smaller N. Ingest does not need to stop. The regenerated manifests leave the removed partitions out, and the generated resources set `preventDelete`, so each removed partition's stream and its shard durables stay, with their rows. The ingest processes on the new N share each such stream's shard durables out with the rest, and drain them, and processes still on the old N keep publishing to it until they are replaced. Boot warns about each one with the rows it still holds. Once a removed partition holds no rows and no process runs the old N, delete its nack `Stream` and `Consumer` resources if they are still applied, then the stream itself with the operator's credentials (`nats stream rm <name>`): `preventDelete` keeps the stream when only its resources go, and the `wavehouse` user cannot delete it. That ends delivery from that stream only, not the worker. Deleting it while it still holds rows loses them, as deleting any partition does. A removed partition keeps its republish, so rows the old processes publish to it still reach live SSE and replay; the history needs no change when N does.

### Scaling ingest processes

Scale the ingest processes as you like; no manifest changes. Each one holds a membership lease in the lease bucket (`lease.ingest.m<j>`, for the lowest free `j`; there are at most 64 such slots, so at most 64 ingest processes get work), and every process computes the same owner for every shard from the live members: rendezvous hashing, capped so that no process owns more than an even share, rounded up. A process that joins or leaves moves roughly one to two times its share of the shards while the even share, rounded up, stays the same (a few times it at worst); past about seven processes, where that share steps down (over 32 shards in all, partitions × shards: at 8, 11, 16 and 32 processes), it moves several times its share. It never moves more than half of them. The cap bounds the most a process owns, not the least: above about half as many processes as shards, some hold none, and a process beyond partitions × shards, or beyond 64, always holds none. Shard durables left over after N or V is lowered are shared out apart from the configured ones, so deleting a drained one moves no configured shard.

The processes running the `dedupe` role share the dedupe shards out the same way, under membership leases of their own (`lease.dedupe.m<j>`), so at most `dedupe.shards` of them, and at most 64, get work, and each dedupe shard's records are checked by one process at a time. What follows about a shard changing owner, a clean stop and a process that dies holds for a dedupe shard as well, with two differences. A dedupe shard changing owner, because a dedupe process joined or left, is not released until its worker has settled the records it holds: the wait is bounded at 24 hours rather than `mq.ack_wait`, and the old owner keeps the shard's pin for all of it, so a second process does not work a dedupe shard whose window of records is still held, with one exception: when the 24 hours run out, the shard is released with its records unsettled, counted by `wavehouse_dedupe_shard_events_total{event="handover_timeout"}`, and the next owner works it while the old owner still holds its window. A record held past the shard durable's `ack_wait` is delivered again by the server, to the same process while it keeps the pin, and the worker drops that copy as a duplicate once the window has gone through. A clean stop finishes no window: the dedupe worker hands back to the stage, with no delay, the window each of its shards holds and the records waiting behind it, releases the claims of the records it had not yet published, and only then releases its shards, so the records come back to the next owner ahead of anything newer. A hand-back or a release that fails does not hold the stop up: the record is delivered again after `mq.ack_wait`, and the id stays in flight until its lease ends. A record it had published and not yet committed keeps its claim until the lease ends; the next owner then publishes it again, and the ingest queue drops that copy by its idempotency key inside its duplicate window. A dedupe shard whose store cannot answer, or whose records the ingest queue refuses as full, keeps its owner: the worker holds the shard's records and tries them again until they go through.

- **A shard changing owner** stops fetching at the old owner, which keeps the shard's pin while it waits for the rows it delivered to be acked, or handed back to the partition, then releases the pin; the new owner receives at once, and only rows newer than the ones the old owner wrote. Fetching stops within a second, the length of one pull; the rows already fetched must then still reach the worker, which takes as long as the worker is behind. The wait for them to be acked is bounded by [`mq.ack_wait`](/configuration#message-queue-nats) (a minute by default) from when they have reached the worker, which is also the shortest `ack_wait` a shard durable may have, and the old owner keeps the pin that long and a few seconds more; if it runs out, the new owner may receive before the old one has finished, so that one shard's rows are briefly written by two processes, out of order.
- **A clean stop** stops fetching every shard first, keeping their pins, so the worker writes what it holds and whatever those shards still deliver; then it releases every shard at once and resigns the membership lease, and the others take over within about a tick (2 seconds). A row the worker could not take while stopping is handed back to the partition before the release, so it comes back to the next owner ahead of anything newer. Rows the partition redelivers (handed back, or past `ack_wait`) come back ahead of newer rows, but not always in order among themselves across a handover or a stop: while the next owner's pull waits for the pin, the server requeues a due redelivery behind the others.
- **A process that dies** keeps its membership lease until the others have seen it unrenewed for 15 seconds, and its shards' pins until the pinned TTL (10 seconds in the generated manifests) after its last pull. Then each new owner resets the shard to its ack floor before pulling it, so the rows the dead process received and never acked come back at once rather than after the durable's `ack_wait` (at least `mq.ack_wait`, a minute by default). The reset delivers again every row of the shard that is waiting to be retried as well ([Limits that differ from the embedded queue](#limits-that-differ-from-the-embedded-queue)). The reset needs more than the membership view: the shard must also hold no pin and have delivered nothing and had no ack for the pinned TTL, so a process the others wrongly think dead, but which still works the shard, is never reset under it. A lone ingest process restarting after a clean stop does the same on its first pass, for every shard nobody holds. One restarting after a crash still sees its predecessor's lease as live for 15 seconds: the shards the new process is assigned beside it come back after `ack_wait`, the rest at once when that lease lapses. Rows it had written but not acked are written again: delivery is at least once, so use a deduplicating table engine, or [`dedupe`](/configuration#dedupe).
- **A live process that stops making progress** (a hung ClickHouse insert) keeps its shards, and their pins, however long its inserts take: liveness is not progress. The worker never holds up a shard's pulls, so its pins never lapse, and no other process takes its shards or resets them. Each shard may hold rows delivered and not yet acked up to its share of [`mq.max_ack_pending`](/configuration#message-queue-nats) (100,000 by default): an even share over the shards the process holds, but never under twice `mq.prefetch` (1,000 by default; `mq.max_ack_pending` itself if that is smaller), so a shard at its share still has a fetch-ahead in hand while as many rows are being written. At its share a shard fetches one row every 5 seconds, which keeps its pin (a row the partition redelivers comes back in order that way), up to one `ack_wait` of such rows past its share (12 at the default minute); past that it keeps its pin with pulls that deliver nothing, and a stuck shard's redelivered rows may then come back out of order among themselves; the rest stay on the partition, and one stuck shard never takes another shard's share. A process so holds about `mq.max_ack_pending` rows at most — 100,000 by default, or 1,000 per shard when it holds more than a hundred — plus those 12 per stuck shard, and raising `mq.max_ack_pending` raises the memory an ingest process can take by as much while it is the larger term; past a hundred shards it is `mq.prefetch` that does. Both are counts of rows, not bytes, so what that memory comes to depends on the width of the rows a stuck shard holds ([#957](https://github.com/Wave-RF/WaveHouse/issues/957)). A row stops counting at its first ack or nak, confirmed or not, or once `ack_wait` has passed, when the partition redelivers it anyway.

### Choosing and changing V

A shard's rows reach ClickHouse through one ingest process at a time, so V×N caps how many ingest processes get work, and one table's insert rate is bounded by what one process writes. A process splits its prefetch ([`mq.prefetch`](/configuration#message-queue-nats), 500 rows by default) between the shards it pulls, so one shard's pull asks for fewer rows the more shards the process holds. The default V of 32 leaves room to scale out; a larger V costs a consumer per shard on every partition (a Raft group each at 3 replicas), a permission entry per shard, and one pull a second per shard that has nothing to deliver. V must match `mq.nats.shards` in every process, and each partition records it in its metadata (`wavehouse.dev/shards`).

- **To raise V,** regenerate with `--shards <new V>` and apply the whole output: the new shards' durables are added, and the existing ones keep their names and their rows. Regenerate the permissions with the new V too, then roll WaveHouse out with it promptly: the regenerated metadata says the new V, so processes still on the old V report `wavehouse_mq_topology_ok` `0` at their next check and cannot restart. Raising V to V′ moves (V′−V)/V′ of the tables, each into one of the new shards; a moved table's older rows drain from its old shard while its new rows go to the new one, so for that table alone two processes may insert at once for a while, and its events are not in order across the move. A process still on the old V publishes to the old shards. Until every ingest process runs the new V, the old and new processes share the shards out differently, so some shards (the new ones among them) may have no owner: their rows wait, and `wavehouse_ingest_shards_unowned` reads above `0` until the rollout ends.
- **To lower V,** apply the regenerated manifests (the generated durables set `preventDelete`, so the removed shards' durables stay with their rows) and roll WaveHouse out with the smaller V, promptly, for the same reason. Keep the permissions for the larger V until they drain. The ingest processes share out each durable past the new V and drain it, and boot warns about each with the rows it holds; once one holds none and no process runs the old V, delete its nack `Consumer` resource if it is still applied (nack's control loop would recreate the durable otherwise), then the durable itself with the operator's credentials (`nats consumer rm <stream> <durable>`): `preventDelete` keeps the durable when only its resource goes. That ends delivery from that durable only, not the worker. Then regenerate the permissions for the smaller V.

### Changing the dedupe shard count

[`dedupe.shards`](/configuration#dedupe) must be the same in every process, and the generated dedupe stream records it in its metadata, so change it by regenerating: `wavehouse mq manifests --dedupe-shards <count>`, apply the whole output, regenerate the permissions with the same `--dedupe-shards`, and roll WaveHouse out with the new value promptly, since a process still on the old count reports `wavehouse_mq_topology_ok` `0` at its next check and cannot restart. Under `dedupe.backend: dynamodb`, create the new count's tables first ([A shared dedupe table on DynamoDB](#a-shared-dedupe-table-on-dynamodb)). A changed count moves some tenants' tables to another dedupe shard, and what the store remembered of their ids stays behind, so a record sent again across the change is not seen as a duplicate. After a lower count, the durables past it stay, with their records: the dedupe workers drain them, boot warns about each with the records it holds, and once one holds none and no process runs the old count, delete it as you would a shard durable left by a lower V. Keep the permissions for the higher count until then.

### Before production: manual checks

Two things the automated tests do not cover. Check them once on your own cluster before production:

- **nack applies what the manifests say.** Apply the generated manifests with your nack release, then read back one partition and one shard durable (`nats stream info WH_INGEST_0`, `nats consumer info WH_INGEST_0 wh-ingest-0`): the partition needs `retention: workqueue`, `allow_direct` and its `republish`, the durable `pinned_client`, the group `wavehouse` and its pinned TTL. WaveHouse's boot check reports any field that did not arrive.
- **Three replicas behave as the design assumes.** On a three-server cluster at `--replicas 3`: kill the leader of a shard durable while a worker holds its pin, and check that the worker re-pins with its next pull and no row is lost; kill a partition's stream leader while events flow, and check that open SSE streams still receive every row, live or by replay after a reconnect (the rows themselves still reach ClickHouse); and watch the servers' CPU and memory with the full N×V consumers under load.

### Monitoring

These gauges are exported when [OTLP metrics or Prometheus](#observability) is on, under `mq.backend: nats`; `/readyz` fails, naming `mq`, while either reads `0`, so the orchestrator moves traffic away from a process the cluster has dropped ([Health Checks](#health-checks)):

| Gauge | Meaning |
| --- | --- |
| `wavehouse_mq_connected` | `1` while this process is connected to the cluster, else `0`. |
| `wavehouse_mq_topology_ok` | `1` while the last check found every required stream, consumer and (under `coord.backend: nats`) the lease bucket, and found that the `wavehouse` user may pull from and unpin every shard durable, read from every partition, write the history and subscribe to the live subject, else `0`. It drops at once when a publish finds a partition deleted, or when the server refuses a consumer request (see [Permissions](#permissions)), and the check runs again as soon as the process reconnects, so a cluster that came back without a stream is caught without waiting for the next periodic check. |

The ingest processes export these for their shards:

| Metric | Meaning |
| --- | --- |
| `wavehouse_ingest_shards_owned` | Shards this process holds and consumes. The sum over processes is partitions × shards, plus any extras still draining, once membership has settled. |
| `wavehouse_ingest_shard_members` | Ingest processes this process last counted. |
| `wavehouse_ingest_shards_unowned` | Shards with rows waiting that no process holds, and that have delivered nothing and had no ack for the pinned TTL, read every 15 seconds by the lowest-ranked member only (the others report nothing, so take the `max` across processes). Alert when it stays above `0` for a minute or more: rows nobody is writing. A shard whose process is stuck on a hung insert keeps its pin, so it does not count. |
| `wavehouse_ingest_shard_owned{shard}` | `1` for each shard this process holds and consumes, labeled by the shard's name (`<partition stream>/<durable>`, such as `WH_INGEST_0/wh-ingest-3`), so `max by (shard, instance)` says which process owns which shard, and a shard with no series has no owner. |
| `wavehouse_ingest_shard_pending{shard}` | Rows stored on the shard and not yet delivered to any process, read every 15 seconds by the lowest-ranked member only, like `wavehouse_ingest_shards_unowned`. A backlog that grows on a shard someone owns is that shard's owner falling behind. |
| `wavehouse_ingest_shard_ack_pending{shard}` | Rows delivered from the shard and not yet acked, read the same way. The durable has no cap on them, so this does not stop the shard: it is the rows a process still holds plus the rows handed back and waiting to be retried (a tenant whose ClickHouse refuses inserts, one with no ingest limits adopted, or one table that keeps failing). Alert on it growing with `wavehouse_ingest_retries_total`. |
| `wavehouse_ingest_shard_redelivered{shard}` | Rows delivered from the shard more than once and not yet acked, read the same way: rows being retried, or taken over from a process that died. |
| `wavehouse_ingest_rows_held` | Rows delivered to this process that it has not yet acked or nacked (confirmed or not), and that are younger than `ack_wait`, across its shards; each shard holds about its share at most (see [Scaling ingest processes](#scaling-ingest-processes)). |
| `wavehouse_ingest_shard_events_total{event}` | `taken`, `released`, `reset` (a dead owner's rows redelivered at takeover), `handover_timeout` (a shard released before its rows were acked or handed back), `lost` (the membership lease ended under the process), `bind_failed` (a shard could not be bound; tried again next tick, and logged as an error once it has failed for a minute). A configured shard durable (one of the N×V) that is gone, with its stream or alone, or that no longer fits the worker (its `ack_wait` shorter than `mq.ack_wait`, or a `max_ack_pending` set), ends the worker instead, as a durable deleted while it is pulled does; a leftover durable past a lower N or V is only logged. |
| `wavehouse_ingest_shard_handover_seconds` | From giving a shard up to releasing it. Buckets run from 0.05 s (one poll) to 120 s (twice the handover bound at the default `mq.ack_wait`): `.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120`. |

The dedupe processes export the same metrics for their dedupe shards under `wavehouse_dedupe_` in place of `wavehouse_ingest_`: `wavehouse_dedupe_shards_owned`, `wavehouse_dedupe_shard_members`, `wavehouse_dedupe_shards_unowned`, `wavehouse_dedupe_shard_owned{shard}`, `wavehouse_dedupe_shard_pending{shard}`, `wavehouse_dedupe_shard_ack_pending{shard}`, `wavehouse_dedupe_shard_redelivered{shard}`, `wavehouse_dedupe_rows_held`, `wavehouse_dedupe_shard_events_total{event}` and `wavehouse_dedupe_shard_handover_seconds`. A dedupe shard is named `<dedupe stream>/<durable>`, such as `WH_DEDUPE/wh-dedupe-0`. `wavehouse_dedupe_shard_pending` growing on a shard someone owns is a dedupe store that is slow or away for that shard, or an ingest queue that is full for one of its records; see `wavehouse_dedupe_retries_total` in [Ingest requests and queue publishes](#ingest-requests-and-queue-publishes). `wavehouse_dedupe_shard_handover_seconds` has buckets of its own, up to a day: a dedupe shard given up is not released until its worker has settled what it holds, which a dedupe store that cannot answer, or a full ingest queue, draws out (`.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 600, 3600, 21600, 86400`).

Each process also exports counters for its client connection to the cluster: see [Message queue connection](#message-queue-connection).

Under `coord.backend: nats` every ingest process and every dedupe process exports its lease, labeled by name (`ingest.m<j>` or `dedupe.m<j>`, its membership slot):

| Metric | Meaning |
| --- | --- |
| `wavehouse_coord_lease_held{lease}` | `1` for each lease this process holds, so `max by (lease, instance)` says which process holds each membership slot. |
| `wavehouse_coord_lease_renewal_failures_total{lease}` | Renewals of the lease this process could not store: the write failed or got no answer. A holder renews every 2 seconds and steps down once 10 seconds pass without a stored renewal, so a streak that keeps growing ends in the term's loss (`wavehouse_ingest_shard_events_total{event="lost"}` for a membership slot) and a candidate's takeover once it has seen the lease unrenewed for 15 seconds. Each streak is logged as well: `coord: lease renewal failed; trying again until the renew deadline` at `WARN` on its first failure, with the time left to the deadline, and `coord: lease renewed again` at `INFO` when a renewal is stored again. |

## One Deployment per role

By default one process runs all of WaveHouse. [`roles`](/configuration#process-roles) (`WH_ROLES`) lets the API and the background workers run as separate processes, so that each scales on its own. On Kubernetes that is one Deployment per role, from the same image, differing only in `WH_ROLES`:

| Deployment | `WH_ROLES` | Replicas | Serves on `:8080` |
| --- | --- | --- | --- |
| API | `api` | as many as your request load needs | the full API |
| Ingest | `ingest` | as many as your write load needs | the ops listener |
| Dedupe | `dedupe` | at least one, at most `dedupe.shards` get work | the ops listener |

- **API.** Each API pod runs its own schema discovery, token verifiers, SSE hub and chtypes type layer, and receives every event so that it can serve its own SSE clients. Mount the [chtypes cache](#cache-mounts) in this Deployment; an ingest-only pod loads no artifact and needs none. Put your Service and ingress in front of these pods only.
- **Ingest.** The ingest pods share the shards out, none owning more than an even share rounded up, and each shard is written by one pod at a time, so a table's rows are written by one pod. Scaling the Deployment moves only whole shards, never rows; at most partitions × shards pods get work. See [Scaling ingest processes](#scaling-ingest-processes).
- **Dedupe.** The dedupe pods open the dedupe store, which no other pod does, and share the dedupe shards out as the ingest pods share theirs, each dedupe shard checked by one pod at a time. Run at least one: with none, the records of tables with dedupe on that carry a dedupe id are accepted and wait on the dedupe stream, never reaching ClickHouse or SSE subscribers, until the stream is full and refuses them. Under `dedupe.backend: dynamodb` these are the only pods that need access to the tables.

A split needs backends that every process can reach: a shared `mq.backend`, so that every process reaches the same queue; a shared `coord.backend`, so that the ingest and the dedupe processes' leases span pods; and, when `api` and `ingest` run in separate processes, a shared `cache.backend`, so that the ingest pods' invalidations reach the API pods' cache. This build has four shared backends: [`mq.backend: nats`](#external-nats) and `coord.backend: nats` on the same cluster, [`cache.backend: redis`](#multiple-instances-and-the-shared-cache), and [`dedupe.backend: dynamodb`](#a-shared-dedupe-table-on-dynamodb). Boot refuses a split the selected backends cannot serve, naming the backend to change:

- **Separate `api` and `ingest` Deployments need `cache.backend: redis`.** With a local cache, boot refuses a process that runs one of them without the other; run them together (`WH_ROLES=api,ingest`, or the default of every role) instead, and each replica's cache serves reads that may be stale until an entry expires (boot warns).
- **Dedupe across replicas needs `dedupe.backend: dynamodb`.** With `pebble` each process running `dedupe` knows only the event ids it has seen itself, so a repeat checked by another process, after its dedupe shard changed owner, is written twice (boot warns).
- **Ingest and dedupe processes need `coord.backend: nats`:** boot refuses `coord.backend: local` in a process running `ingest` or `dedupe` on a shared queue.

Run every role in one process, the default, until you need more than one.

A pod without the `api` role serves an ops listener on `:8080`: `/livez`, `/readyz` and their aliases, `/version`, the metrics path when `prometheus.port` is `0`, and `POST /v1/ops/settings/reload`. Every other route answers 404 (under `/v1/ops`, 403 without the operator key, and 401 for a bearer token). Point the same probes at it as at an API pod. `/livez` does not wait for schema discovery there, because only the API runs it. `/readyz` checks ClickHouse in an ingest pod, and the NATS connection in every pod. Every pod reads the settings directory, so mount it in every Deployment. The reload route on the ops listener accepts only the operator key, so whatever reloads your API pods over HTTP must send the operator key to the worker pods too, or rely on `SIGHUP` (or, over a flat directory, the directory watcher) instead.

Give each pod a stable `WH_INSTANCE_ID` only if you need one in the logs, the telemetry or the lease's `holder`. The default, the pod's hostname with a random suffix, already names each pod uniquely.

## Behind a reverse proxy

WaveHouse serves plain HTTP on `:8080` and does **not** terminate TLS, manage a server certificate, or rate-limit — put a reverse proxy, CDN, or tunnel (nginx, Caddy, Cloudflare Tunnel) in front for any internet-facing deployment. A few behaviors only matter behind a proxy: TLS termination, the request-body size limits, Server-Sent Events buffering (WaveHouse now sends keepalive comments so quiet streams survive proxy idle timeouts, [#226](https://github.com/Wave-RF/WaveHouse/issues/226)), header/auth forwarding, and which health paths to expose. See **[Behind a reverse proxy](/reverse-proxy)** for the full guide and example nginx/Caddy/Cloudflare configs.

## Multi-tenant deployments

Most deployments serve one tenant and can skip this section: send no `X-Tenant-ID` header and none of it applies, with one exception — [a proxy that already sends the header](#upgrading-behind-a-proxy-that-already-sends-x-tenant-id).

A *tenant* here is one set of the four [settings files](/settings-directory): the `X-Tenant-ID` request header selects whose `roles.json`, `policies.json`, `pipes.json`, and `config.json` serve the request. The header is client-supplied and resolved before authentication, so it is **not** a row-isolation boundary — it picks which `policies.json` applies, and scoping a caller to their own rows stays that policy's job, from a value in the signed token ([row-level security](/access-control#row-level-security)). Tenant selection and row scoping are different axes.

Every `/v1` route outside `/v1/ops/*` resolves the tenant before it authenticates the request:

```text
X-Tenant-ID: 0
```

A request without the header, or with an empty one, resolves to tenant `0`, the default tenant. A settings directory that holds the four files itself defines that one tenant, so any other id is unknown; [a nested settings directory](#the-nested-settings-directory) defines one tenant per folder. Setting the header on every request is the client's or the fronting proxy's job; WaveHouse never derives it from the token.

A tenant id is 1–64 characters of ASCII letters, digits, `_`, and `-`. It is a string, not a number, so a long numeric id keeps every digit.

| Status | Body | When |
| ------ | ---- | ---- |
| `400` | `{"error": "invalid X-Tenant-ID: …"}` | The id breaks the grammar above, or the header was sent more than once |
| `404` | `{"error": "unknown tenant: <id>"}` | The id is well formed but no such tenant exists |
| `503` | `{"error": "tenant settings are invalid"}` | The tenant exists but its settings folder was rejected ([nested directories](#the-nested-settings-directory) only) |

All three are decided before authentication, so they are returned whatever token the request carries — which is why the `503` says nothing about what was wrong with the settings. Every response that passes through tenant resolution — a route's own answer and these three alike — carries `Vary: X-Tenant-ID`, so a shared cache that stores one keys it on the header. A router-level `405` is answered before tenant resolution and carries no such `Vary`, and neither does the CORS preflight `204`: its answer does follow the header (below), but a response to `OPTIONS` is never stored by an HTTP cache, so there is nothing to key. `Vary` covers the tenant and nothing else: a response also depends on who is asking, which is why [a shared cache must not store the authenticated reads](/reverse-proxy#header-and-auth-forwarding).

The probes (`/livez`, `/readyz`, `/healthz`, and the deprecated `/health` and `/ready`), `/version`, the Prometheus metrics path, and `/v1/ops/*` are tenant-exempt: they ignore the header entirely.

`X-Tenant-ID` is in the CORS `Access-Control-Allow-Headers` list, so a browser client can send it cross-origin. Behind the fronting proxy of a nested deployment the value is overwritten (below).

The CORS answer follows the header too. On a `/v1` route outside `/v1/ops/*` the response is decorated from the [`cors.allowed_origins`](/settings-directory) of the tenant the request names, absent meaning tenant `0`, so each tenant's list governs its own responses. The preflight is decided the same way, and a browser sends no custom header on an `OPTIONS`: a preflight carries `X-Tenant-ID` only when the fronting proxy sets it there as it does on every other request, which is what a multi-tenant deployment needs, and a preflight naming no tenant is tenant `0`'s. That [proxy](/reverse-proxy#header-and-auth-forwarding) must fix the tenant from the request's host or path and overwrite whatever the client sent, on every request: a browser caches a successful preflight by URL and reuses it whatever the header's value, so a tenant a page could pick by header would let one tenant's cached preflight release writes at another. With the tenant tied to the URL, no tenant's list widens another's. The tenant-exempt routes, and a request naming a tenant that is not served (the `400`, `404` and `503` above), are answered from tenant `0`'s list; with no tenant `0` being served they carry no CORS headers at all.

### The nested settings directory

Serving more than one tenant from one process takes a settings directory that holds one folder per tenant instead of the four files:

```text
settings/
├── acme/
│   ├── config.json
│   ├── pipes.json
│   ├── policies.json
│   └── roles.json
└── globex/
    ├── config.json
    ├── pipes.json
    ├── policies.json
    └── roles.json
```

That is the layout a control plane writes. Each folder's `clickhouse` block is its tenant's own ClickHouse, so a tenant answers queries once its first schema discovery against that ClickHouse succeeds (until then its schema-aware routes answer `503`, `schema not loaded yet`); what tenant `0`'s folder still supplies for the whole process — the token verifier of the routes that name no tenant, their CORS list — is listed under "What a lost tenant `0` costs", below.

The folder name is the tenant id, and each folder is a complete settings directory: everything on the [Settings Directory](/settings-directory) page applies to it as written, except where the rules below say otherwise. The two shapes don't mix — a folder beside the four files, or a loose file beside the folders, is a validation error — and a running server keeps the shape it booted with, so switching is stop, restructure, start. The dedupe store needs no restructuring: it keys every tenant's seen ids by tenant, and the four files are tenant `0`, as a `0` folder is. Dot-prefixed entries are ignored in either shape. `wavehouse validate` checks either shape with the same exit codes; a finding in a nested directory names its folder (`acme/policies.json`), and a folder whose name is not a tenant id is a finding of its own — that folder is skipped, and the rest of the directory still loads.

**Adding a tenant by hand.** `wavehouse bootstrap` seeds one folder, not a tree: `wavehouse bootstrap settings/acme` creates the folder and writes the four seed files into it, and refuses one that is not empty, so it never overwrites a tenant. Always give it the folder's path — with no argument it targets `WH_SETTINGS_DIR` itself, the root: refused once the root holds a folder, and a flat directory if it was empty. Then edit the folder as you would [the single-tenant directory](/settings-directory): point its `clickhouse` block at the tenant's own ClickHouse, write its `policies.json` and `roles.json` (the seed ships no policy, so the tenant denies every request until you do), and check the tree with `wavehouse validate settings`. The server does not hold the new folder yet, so a reload by name is a `404`: reload the whole directory — `POST /v1/ops/settings/reload` with no `?tenant=`, or `SIGHUP` — and the folder becomes a tenant. A new deployment's first folder is seeded the same way, before boot, since a root that would serve no tenant refuses to start.

**A rejected folder fails closed, for that tenant alone — tenant `0`'s excepted.** A folder that fails validation stops its tenant being served — its requests answer `503` — while every other tenant carries on, at boot and on a reload alike. Two checks pass validation and fail at adoption instead, at boot and on a reload alike, for that tenant alone. A folder whose `ingest.max_batch_wait_ms` plus `clickhouse.insert_timeout` is not under the boot config's `mq.ack_wait` less the flush's margin (a tenth of it, at most 5 s, plus 5 s) is refused by the ingest processes: a tenant that had valid values keeps them until the next restart, which serves it with none, while one refused at boot, new to the directory, or back after being rejected or removed is served with none — its ingest answers `200`, but its rows go back to the queue, one `mq.ack_wait` at a time (under `nats` for longer each time, as any row handed back again), until a reload adopts valid ones; under `nats` those rows wait under their shard's durable as a refused insert's do, which has no cap, so the shard's other tables are not stopped by them ([Ingest](/settings-directory#ingest); [Limits that differ from the embedded queue](#limits-that-differ-from-the-embedded-queue)). A folder whose `clickhouse` pool cannot be opened — it would put the open pools over the boot config's `clickhouse.max_total_conns`, or its `tls` files cannot be loaded — is refused by every process with ClickHouse pools: a tenant that had a pool keeps it until the next restart, while one refused at boot, new to the directory, or back after being rejected or removed is served on none — every route that reaches its ClickHouse answers `503` until a reload opens one ([ClickHouse](/settings-directory#clickhouse)). The restart serves on none the tenants that fail then: the one whose `tls` files cannot be loaded, or, under the ceiling, each in id order whose pool no longer fits, which can be other folders' — a raise refused for `acme` can leave `globex` on none after a restart. Tenant `0` is the exception: the process still draws some shared wiring from that folder, so rejecting it costs every tenant something ("What a lost tenant `0` costs", below, says what). There is no fall back to the tenant's previous settings, unlike [the single-tenant directory](/settings-directory#loading-and-hot-reload): the recovery is fixing the folder and reloading it. A request already in flight finishes on the settings it started with, except an open `GET /v1/stream`, which is ended at once: its reconnect gets the `503` until the folder is fixed — the SDKs keep retrying and then resume from `Last-Event-ID`, while a browser `EventSource` gives up on the `503` and has to be reopened. The rows the tenant had already accepted but not yet inserted, those of an ingest request in flight included, which still answers `200`, are parked on the DLQ under the tenant's own subject rather than held for the fix, as a removed tenant's are (see [Dead Letter Queue](#dead-letter-queue-dlq)). Under the embedded broker its message queue is kept, at the budget it last had, and so is the history that gap-fill replays: each written row for the `stream.gap_window_minutes` its folder last had, counted from the row's write (the window is stored with the history, so a restart does not change it); under `mq.backend: nats` the shared history ages out by its `max_age` whatever happens to the folder: a stream resumed after a fix within that window picks up where it left off. The findings go to the log and to the reload response, never into the `503`. A finding about the directory itself — a loose file, an entry or a directory that can't be read, a changed shape — is another matter: it refuses boot, and on a reload it rejects the reload whole and leaves every tenant as it was. A directory that would serve no tenant — every folder rejected, or none named by a tenant id, as a fresh volume whose only entry is `lost+found` is — refuses boot too, with the findings; on a reload the same directory drops every tenant and keeps running.

**Reloading is the writer's call.** A nested directory is not watched, because a watcher would validate a folder halfway through being written and drop its tenant. Whoever writes a tenant's folder reloads it once it is complete: `POST /v1/ops/settings/reload?tenant=acme` re-validates that folder and reads nothing else. It must name a tenant the server already holds (`404` otherwise), so a folder the server does not hold yet — one added since the last whole-directory reload — is picked up by a whole-directory reload, not by naming it; a tenant it holds but rejected is reloaded by name like any other. Without the parameter — and on `SIGHUP` — the whole directory is reloaded and mirrors its folders: a new folder becomes a tenant, and a removed one becomes unknown. That is how a tenant is removed: delete its folder, then reload the whole directory. Its open streams end, its routes answer `404`, and its queued rows are parked on the DLQ under its own subject; nothing it stored is deleted — under the embedded broker its message queue is kept at the budget it last had, and only the history that gap-fill replays goes from it, each row once the `stream.gap_window_minutes` its folder last had has passed since the row was written (under `mq.backend: nats` the history ages out by its `max_age`) — so restoring the folder restores the tenant, seen ids and parked rows included. Reloading a deleted folder by name instead leaves its tenant rejected, answering `503`. The last folder can be removed the same way, with two catches, since `wavehouse validate` and boot both read an emptied directory as the four files missing: `validate` exits `1`, so a writer that gates each reload on it has to skip the check for that one reload, and a server restarted before a folder is written back refuses to boot. A whole-directory reload re-validates every folder, so it carries the exposure the watcher would: a folder caught halfway through being written can fail validation, and its tenant then stops being served until a later reload adopts it. The response is the [single-tenant one](/api#post-v1opssettingsreload--reload-settings-directory). After a whole-directory reload, `adopted: false` with a `422` can mean adopted in part: the folders with an error among their `findings` were rejected and the rest were adopted — warnings included, since `findings` carries every folder's.

**The admin routes take the operator key only.** `/v1/ops/*` reaches every tenant, so over a nested directory no tenant's admin role opens it: the [operator key](/api#authentication) alone does, and a token carrying an admin role gets `403`. Boot a nested directory without `auth.operator_key` and no caller can reach these routes at all, which leaves `SIGHUP` as the only reload; the server warns about it at boot. `GET /v1/ops/pipes`, `GET /v1/ops/pipes/{name}`, `GET /v1/ops/schema`, `POST /v1/ops/schema/refresh` and `POST /v1/ops/query` take the same `?tenant=`, and address tenant `0` without it; `GET /v1/ops/dlq/stats` takes it too, and reads a rejected or removed tenant's dead-letter queue like a served one's, since the queue is kept; under the embedded broker a tenant that has none is a `404`. On the routes that take it the parameter is parsed strictly — a query string that does not parse, an empty or repeated `tenant`, or a malformed id is a `400`, never a silent read of the default tenant or, on the reload route, a reload of every tenant.

**What a tenant's folder decides.** A request is evaluated against its own tenant's `policies.json` and `pipes.json` (ingest, structured queries, pipes), its `query.*` keys, its `cors.allowed_origins`, and its `dedupe` block: whether its records are deduplicated, by which id, against the tenant's own store, which that folder's `dedupe.enabled` opens and closes on reload exactly as [the single-tenant one](/settings-directory#deduplication) does (every tenant's store is a share of the one Pebble instance at `<data_dir>/pebble`, each key led by its tenant and table), so a tenant's records are published un-deduped only around its own reload, whatever the other tenants' switches say (`wavehouse_dedupe_records_total{result="undeduped"}` counts them, and carries no tenant label). A tenant's seen ids are its own: the same event id is first seen under each tenant that sends it, and in each table. Its `auth` block is its own too: each tenant's folder wires that tenant's token verifier (`jwks_url`, `jwt_secret`, `audience`, `issuer`, `role_claim`), built when the folder is adopted and rebuilt when its wiring changes, so a JWKS-issued token verifies only under the tenants whose `jwks_url` names its provider's key set. Under another tenant's header a token is treated as invalid, and the request falls back to that tenant's `default_role` like any other unverifiable token (a live stream refuses it with `401`), possibly after a rate-limited key refetch (see [Authentication](/settings-directory#authentication)). Keep `X-Tenant-ID` pinned at the proxy so a token is never presented under the wrong tenant. Tenants can still accept each other's tokens: those whose folders carry the same `auth.jwt_secret` accept each other's HMAC tokens (with neither a secret nor a `jwks_url` a tenant validates no token at all), and those whose `jwks_url` names the same key set accept each other's tokens; isolate tenants on one key set by provider, by an [`auth.audience`](/settings-directory#audience-and-issuer) for each, which refuses a token whose `aud` does not name it (so it holds only while the provider never puts two tenants' audiences in one token), or by scoping rows to a signed claim ([row-level security](/access-control#row-level-security)). None of these isolates tenants that share a `jwt_secret` from whoever holds it, who can sign any audience, issuer, role or claim: give each tenant a secret of its own. A tenant whose `jwks_url` has not been fetched yet answers `503` with `Retry-After` to its token-bearing requests alone. A tenant that stops being served — its folder rejected or removed — loses its verifier and the JWKS refresh with it, and gets a fresh one when its folder is adopted again. The operator key stays boot config, shared by every tenant, and is stamped with the request tenant's `admin_role`. A tenant's `clickhouse` and `schema` blocks are its own as well: each tenant reads and writes its own ClickHouse — one native pool per distinct address, database, user, password and `tls` tuple, shared by the tenants naming it, under the process-wide [connection ceiling](/settings-directory#clickhouse) — and discovers its own tables from its own database on its own `schema.refresh_interval`. Tenants may have different server time zones: each tenant's tables compile in its own server's zone, and its literals and timestamps are read in its own ClickHouse user's ([time zones](#time-zones)), and a tenant whose zone chtypes cannot load is unavailable whole (see [time zones](#time-zones)). Its `ingest` block is its own too: its tables are batched at its own `ingest.max_batch_bytes` and `ingest.max_batch_wait_ms`, whatever the other tenants' ([Ingest](/settings-directory#ingest)). Under the embedded broker its message queue is its own as well (under [`mq.backend: nats`](#limits-that-differ-from-the-embedded-queue) tenants share the partitions): its events are queued on a stream of their own, capped at its own `mq.max_bytes_gb` — at that budget its ingest answers `503` while every other tenant's keeps publishing — beside a dead-letter stream and a [dedupe stage](/ingest-pipeline#the-dedupe-stage) of its own, each at a tenth of it, and the history that gap-fill replays from it is kept for its own `stream.gap_window_minutes`. Nothing checks what the tenants' budgets add up to against the disk, so size them together ([Message Queue](/settings-directory#message-queue)). An event is published on its tenant's subject (`ingest.{tenant}.{table}`), so a `GET /v1/stream` connection is authorized by its own tenant's `policies.json` and receives its own tenant's rows alone, the ingest worker inserts a row into its own tenant's ClickHouse, a rejected row is parked under its own tenant's `dlq.enabled` and subject (`dlq.{tenant}.{table}`), and two tenants' tables of one name never share a batch. The query cache is one pool, but its entries are keyed by tenant: identical `POST /v1/query` and pipe requests from two tenants are two entries and two queries to ClickHouse, and a tenant is never served another's cached rows. An insert invalidates the table's cached results under every tenant on the same ClickHouse address and database as the tenant it was ingested for, whatever their user or `tls` block, since they read the same tables; a tenant on no pool — its folder rejected or removed, or no pool could be opened for it, such as by the ceiling — is out of that fan-out while it is, and has its cached results (`POST /v1/query` and pipe alike) dropped the moment it is back on one, so a repaired or restored folder never serves rows cached before the inserts it missed. A tenant whose folder moves it to another address or database has them dropped too, since they came from other tables. Apart from those two drops, a cached pipe result stays until its TTL expires, since a pipe names no table and no insert invalidates it. Its SSE keepalive is its own too: a tenant's `GET /v1/stream` connections are nudged at that tenant's `stream.keepalive_interval`, spread over its `stream.keepalive_buckets`, whatever the other tenants ask for, and a reload of one tenant's pair changes that tenant's cadence alone.

**What a lost tenant `0` costs.** A `0` folder that a reload rejects or removes stops tenant `0` being served like any other, and what becomes of the shared settings depends on how they are read. Tenant `0` leaves its ClickHouse pool (closed only once no served tenant names its tuple), and its schema registry and verifier are released with the folder, like any other tenant's; the `/v1/ops/*` routes, which resolve no tenant, verify against it, so a token there reads as invalid (`401`) rather than merely non-admin (`403`) until tenant `0` is served again — the operator key, which never consults a verifier, is unaffected. CORS does not stay either: the responses that read tenant `0`'s list — the tenant-exempt routes, the refusals, a preflight naming no tenant — carry no CORS headers until the folder is served again, while every other tenant's routes keep their own list. Tenant `0`'s own dedupe store closes, as any rejected or removed tenant's does, its seen ids kept for the folder that restores it. What is read per event follows the event's tenant, so tenant `0`'s events are the ones affected: with no ClickHouse to insert into, its rows fail and are parked on the DLQ whatever its switch said, and its open `GET /v1/stream` connections are ended, as any tenant's are when it stops being served — the other tenants' events are untouched. A nested directory that has never served a tenant `0` — no `0` folder, or one rejected at boot — serves every other tenant from its own ClickHouse. Outside `/v1/ops/*`, a `/v1` request that sends no `X-Tenant-ID` resolves to tenant `0`, so with no `0` folder it answers `404 unknown tenant: 0` (`503` with a rejected one) — the SDKs' `/v1/health` reachability ping included.

### Upgrading behind a proxy that already sends `X-Tenant-ID`

This is one step of [upgrading from 0.1.0](/upgrading#from-010-to-020); follow that page for the full order, which includes exporting the policy and pipes while 0.1.0 still runs.

`X-Tenant-ID` is a generic name, and some gateways and service meshes stamp one on every request. WaveHouse used to ignore it; now, over a settings directory that holds the four files, any value other than `0` names an unknown tenant, so **every `/v1` route outside `/v1/ops/*` answers `404 unknown tenant: <id>`** (a `400` when the value is not a tenant id at all, a dotted hostname, say) — the SDKs' `/v1/health` reachability ping included, while the bare probes and the admin surface stay green. Strip the inbound header at the edge ([header forwarding](/reverse-proxy#header-and-auth-forwarding)) unless you are using it deliberately.

## Multiple instances and the shared cache

Several WaveHouse instances can serve one ClickHouse behind a load balancer. What they share is decided per layer. With the defaults, most of what each one holds is its own: the embedded message queue means an event is inserted by the instance that took its `POST /v1/ingest` and reaches only that instance's SSE subscribers, and the Pebble dedupe store means an id one instance has seen is new to another. [`mq.backend: nats`](#external-nats) gives every instance one queue, so each one's SSE subscribers see every event, and [`dedupe.backend: dynamodb`](#a-shared-dedupe-table-on-dynamodb) one set of seen ids.

The query-result cache is shared the same way. With the default `cache.backend: local`, each instance caches in its own memory, and an insert invalidates only the cache of the instance that made it. Every other instance keeps serving its cached results for the rows before the insert until each entry's TTL runs out, between 10 s and 1 h depending on how long the query took. With [`cache.backend: redis`](/configuration#cache), every instance reads and fills one Redis-compatible server, and an insert on any instance invalidates the cached results of every instance. The server is a standalone one or a Redis Cluster; Sentinel (`mode: sentinel`) refuses boot until [#656](https://github.com/Wave-RF/WaveHouse/issues/656), since the cache does not yet authenticate to the sentinels or refresh their topology.

**What another instance can see.** Ingest is already asynchronous: `/v1/ingest` answers before the batch is inserted. Once the inserting instance's worker has written the batch to ClickHouse, it replaces the table's version token in Redis, and from then on a lookup on any instance misses and reads the new rows. The cache adds no delay of its own beyond that single write. The exceptions:

- **The server is unreachable from the inserting instance.** The invalidation is kept and retried until it lands (`wavehouse_cache_invalidations_pending` counts what is owed). Meanwhile other instances that can still reach the server keep serving the older results, for as long as the outage lasts and at most until each entry's TTL. An instance that stops while invalidations are still owed loses them, with the same bound. The same thing happens today when a process stops between an insert and its invalidation.
- **A failover to a replica that had not yet received the latest token writes** can bring back entries filed under the older tokens, bounded by the replication lag at the moment of failover and those entries' TTL. WaveHouse never reads from replicas. Behind a stable address (a managed primary endpoint), an instance still connected to the demoted node has its writes refused, which bypasses its cache; connections are replaced every minute, so it reaches the new primary and delivers the invalidations it owes within about that long. The breaker's own probe write gets a longer budget for a reconnect — twice `dial_timeout` (the client bounds the dial and the handshake by it in turn) plus `timeout` for the write itself — but only closes the breaker when a write actually lands within `timeout`: one slower than that is repeated under `timeout` alone, and the repeat decides, so a server that merely answers slowly stays bypassed instead of flapping open and shut. Every other connection redials under `timeout` alone: size it above how long a reconnect actually takes, or operations that land on one of those keep failing after the probe has already succeeded.
- **The server is full and `maxmemory-policy` is `noeviction`.** It refuses the token writes. The inserting instance keeps its invalidations and retries them, bypassing its cache meanwhile, but every other instance serves the results from before the insert until one lands, up to their TTL.
- **A pipe that writes** (an `INSERT` in `pipes.json`) is neither cached nor coalesced: it runs on every call, on whichever instance takes it ([Pipes that write](/pipes#pipes-that-write)). It does not invalidate cached reads of the tables it writes ([#394](https://github.com/Wave-RF/WaveHouse/issues/394)), so with a shared cache every instance serves those results from before the write until their TTL.
- **Admin writes through `POST /v1/ops/query`** do not invalidate the cache ([#394](https://github.com/Wave-RF/WaveHouse/issues/394)). With a shared cache, the stale results they leave are served by every instance, not only one.

**Sizing the server.** Every key WaveHouse writes has a TTL, and a version token lost to eviction, expiry or `FLUSHALL` can only cause misses, never bring back an entry it had invalidated. So set `maxmemory` and let the server evict: `maxmemory-policy allkeys-lru` (or `allkeys-lfu`, `volatile-lru`, `volatile-lfu`). Under `noeviction`, a full server refuses the writes: each refusal (a fill's is counted by `wavehouse_cache_set_failures_total{reason="oom"}`) bypasses the cache of the instance that got it, and invalidations are kept and retried, so the pre-insert results above stay served by the others: avoid `noeviction`. A stored result is capped at `cache.redis.max_value_bytes` (1 MiB compressed). A tenant's version tokens share one hash tag, so each lookup reads them in one `MGET` in cluster mode as well. The results themselves carry no hash tag and spread across shards. **Run it without persistence** (`save ""` and `appendonly no`): stock Redis and Valkey persist by default (periodic RDB save points), so a crash that is followed by a restart reloads the last save on its own — the same rollback as restoring a snapshot by hand, not a loss. Without persistence, a restart can only cause misses, the same as any other token loss. With it on (the default), a restart reloads whatever snapshot or AOF it last wrote, tokens and values it had already invalidated included, so a fresh instance can serve the pre-write rows filed under them as hits until their TTL (up to 1 h) expires. Treat restoring a snapshot, or a crash-restart on a server that still has its defaults, as a rollback, not a resume.

**The server is inside the trust boundary.** A cached result is served after the access policy has filtered it, so whoever can write to the server can change what any caller reads. Keep it on a private network, require a password or ACL user (`WH_CACHE_REDIS_PASSWORD`), use TLS across links you do not trust, and share it only with deployments you trust as much as this one.

**Coalescing stays per instance.** `singleflight` collapses identical concurrent queries within each instance, so a cold hot query costs at most one ClickHouse query per instance, not one per request.

**Metrics** (meter `wavehouse-cache`, every series labeled `backend="redis"`, and those about one tenant with its [tenant label](/configuration#metric-labels)): `wavehouse_cache_lookups_total{result}` (`hit`, `miss`, `stale`, `bypass`, `error`), `wavehouse_cache_op_duration_seconds{op}` (`lookup`, `set`, `invalidate`), `wavehouse_cache_breaker_open` (1 while the cache is bypassed), `wavehouse_cache_invalidations_total{result}` (`ok` counts every bump that lands, retried ones included, and `deferred` each bump an invalidation could not deliver when made, a repeat of one already owed included; a failed retry is not counted again — the two overlap, not a split), `wavehouse_cache_invalidations_pending`, `wavehouse_cache_value_bytes`, `wavehouse_cache_oversize_total` and `wavehouse_cache_set_failures_total{reason}` (`oom`, `timeout`, `other`). Two signals are worth alerting on: `wavehouse_cache_breaker_open` at 1, or `wavehouse_cache_invalidations_pending` above 0, for more than a few minutes.

For local development, `docker compose -f deployments/compose/dependencies.yaml --profile redis up -d` starts a Redis on `localhost:6379` with no persistence.

## ClickHouse Schema

WaveHouse uses a **Bring Your Own Schema** model. You create your tables in ClickHouse with whatever columns and engines you need. WaveHouse discovers the schemas automatically via `system.columns` and validates ingest data against them — see [Schema Validation](/api#post-v1ingesttabletable--ingest-data) for the rules a record must satisfy. Ingest goes to tables only. A request addressed to a view, materialized or not, is a `400` that stores nothing: write to the table that the view reads from, and a materialized view gets its rows from there. A request addressed to a table of the engine `Merge`, `Dictionary` (a dictionary made by `CREATE DICTIONARY` included) or `GenerateRandom` is a `400` too, since ClickHouse takes no `INSERT` into one: for a `Merge` table, write to the table that holds the rows. All of these can be queried like any table, but an insert drops only the cached results of the table that it names, so a cached result of a view or a `Merge` table is served until it expires. A live stream of a view or a `Merge` table gets no rows, since an event belongs to the table that the request names: subscribe to that one.

Five schema-design consequences are worth knowing before you write the DDL. A `MATERIALIZED`, `ALIAS`, or `EPHEMERAL` column is never part of a published row: WaveHouse's ingest validation runs ClickHouse's own parser in-process (via [chtypes](#chtypes-artifacts)), and a record that names a `MATERIALIZED` or `ALIAS` one is rejected with ClickHouse's own code (117) rather than published, while an `EPHEMERAL` value is accepted only where the format names columns (the JSON family, `…WithNames`), the role may write it and a `DEFAULT` reads it (and no `MATERIALIZED`, `ALIAS` or other `EPHEMERAL` column does), and then feeds that `DEFAULT` without being stored or published (anywhere else it is code 117); a policy `check` naming any of the three is refused outright. An omitted column — on any table — takes its `DEFAULT` expression, or the type's default where none is declared (`NULL` on a `Nullable` column), evaluated by that same parser before the row is published; there is no longer a positional-encoding quirk that stores `NULL` on a `Nullable(T) DEFAULT …` column instead — see [Ingest Pipeline → High-level shape](/ingest-pipeline#high-level-shape) for detail. Rows retried after a ClickHouse outage reach ClickHouse out of ingest order, so a table whose engine picks a winner by insert order — a `ReplacingMergeTree` without a version column, a `CollapsingMergeTree` — needs a version column the producer sets in the record (`ReplacingMergeTree(ver)`, `VersionedCollapsingMergeTree`), not an insert-time `DEFAULT now64()` like the example's `received_timestamp`. And a retry after an insert whose outcome WaveHouse could not see (a timeout, a dropped connection) can land its rows twice on any engine — the example's plain `MergeTree` included, and a `VersionedCollapsingMergeTree` then keeps a state row its one cancel cannot remove — so a table that must not count a row twice needs a `ReplacingMergeTree` keyed on an id the producer sets, read with `FINAL` (it removes a duplicate only when parts merge; a [pipe](/pipes) can say `FINAL`, a structured query never adds it), or reads that tolerate duplicates, such as `uniqExact(id)`. `dedupe.enabled` does not prevent this: it drops a repeated publish at the dedupe stage, ahead of the ingest queue, and this duplicate is made after the queue. See [When ClickHouse cannot take an insert](/ingest-pipeline#when-clickhouse-cannot-take-an-insert). Last, on a table that turns on deduplication, make the column [`dedupe.id_field`](/settings-directory#deduplication) names `Nullable(T)` if producers may send records without an id: a plain column that neither holds `NULL` nor has a `DEFAULT` refuses them. A `Nullable` column in a `MergeTree` sorting key needs `allow_nullable_key`, so prefer a plain `String` there, and send an id with every record.

Example table:

```sql
CREATE TABLE IF NOT EXISTS clicks (
    page              String,
    button            String,
    score             Float64,
    received_timestamp DateTime64(3, 'UTC') DEFAULT now64(3, 'UTC')
) ENGINE = MergeTree()
ORDER BY (page);
```

WaveHouse discovers this schema on startup and refreshes it every `schema.refresh_interval` seconds (settings directory; seed default 60). You can also trigger an immediate refresh via `POST /v1/ops/schema/refresh` (admin-only).

## Upgrading across the dedupe key change

This is one step of [upgrading from 0.1.0](/upgrading#from-010-to-020); follow that page for the full order, which includes exporting the policy and pipes while 0.1.0 still runs.

The dedupe key now carries the tenant and the table as well as the id ([#222](https://github.com/Wave-RF/WaveHouse/issues/222)), so **an id deduped before the upgrade is not recognized after it**: a record carrying it is accepted once more. Nothing is migrated. The old keys never count as seen, and the dedupe sweep deletes them: its first pass runs about a minute after the instance opens, and `wavehouse_dedupe_swept_keys_total{reason="version_0"}` counts them ([#220](https://github.com/Wave-RF/WaveHouse/issues/220)). Pebble returns their disk space as it compacts, not at once. Only a tenant with `dedupe.enabled` on is affected, and only by a record sent both before and after the upgrade — typically a producer retrying across the restart. To avoid duplicate rows, let retrying producers finish, or pause them, before upgrading.

0.2.0 also adds an optional **`dedupe.retention`** key. No upgrade step is needed: a `config.json` without it keeps every id forever, as before. See [Deduplication](/settings-directory#deduplication) for a finite one.

## A shared dedupe table on DynamoDB

Pebble is per process, so two pods on it do not share seen ids. The DynamoDB backend keeps every tenant's ids in **shared tables, one per dedupe shard** (one table at the default [`dedupe.shards: 1`](/configuration#dedupe)), and a conditional write makes a claim atomic across every pod that uses them. WaveHouse **never creates a dedupe table in production**: the tables belong to your infrastructure code. The backend refuses to create a table unless it is pointed at a custom endpoint, so table creation only works against [dynamodb-local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html).

At `dedupe.shards: 1` the one table is [`dedupe.dynamodb.table`](/configuration#dynamodb-dedupe) as named. At N shards above 1 there are N tables, `<table>-0` to `<table>-(N-1)`, each with the key schema and TTL described below, and boot checks every one. An ingest table keeps all its ids in one dedupe table, that of its dedupe shard, chosen by a consistent hash of the tenant and the ingest table: dedupe shard `s` is the jump consistent hash (`Jump` in the public package `pkg/shard`), over `dedupe.shards`, of FNV-1a 64 of the tenant id, a `/` and the ingest table's escaped name (every byte but an ASCII letter, digit, `_` or `-` written as `%XX`, in uppercase hex), and its ids are in `<table>-<s>`. The dedupe worker checks a dedupe shard's records in order, so a dedupe table that throttles or slows holds back its own dedupe shard alone. Changing `dedupe.shards` moves some ingest tables to another dedupe table, and what the old one remembered of their ids stays behind: a record sent again across the change is not seen as a duplicate.

What the backend requires of the table:

| Attribute | Type | Role |
|---|---|---|
| `pk` | String | Partition key: the tenant, the ingest table and one of that table's 256 buckets, for example `acme/clicks/12`. The table name is escaped the way NATS subject tokens are: letters, digits, `_` and `-` kept, every other byte written as `%XX` in uppercase hex. |
| `sk` | String | Sort key: the id, escaped the same way, for example `evt-123`. An id longer than 1,024 bytes once escaped, or an empty one, is stored as `#` plus its SHA-256 in hex. |
| `st` | Number | `1` = pending claim, `2` = committed. |
| `ex` | Number | Epoch seconds: the lease end while pending, the retention end once committed; absent = never expires. |
| `tk` | Binary | The claim token that `Release` matches. |

Only `pk` and `sk` are declared in the dedupe table's definition. Each ingest table's ids spread over 256 partition keys, `<tenant>/<table>/0` to `<tenant>/<table>/255`. The bucket is the jump consistent hash, over 256, of FNV-1a 64 of `sk` passed through splitmix64's finalizer: the same functions the external broker routes tables with, in the public package `pkg/shard`. Your own tooling finds one ingest table's items with a paginated `Query` on each of its 256 keys, in the dedupe table of its dedupe shard when `dedupe.shards` is above 1 (the rule is above), so deleting that table's dedupe data is deleting what those queries return. A tenant's items are found by the same queries, on each ingest table it has ever deduped into. Dropping a table from ClickHouse leaves its dedupe items in place until TTL removes them (under a finite retention), and DynamoDB cannot list partition keys, so unless you kept the table's name, only a `Scan` of each dedupe table, filtered on the tenant's `<tenant>/` prefix, finds them (a tenant id holds no `/`, so `acme/` never matches `acme-2/`). WaveHouse itself makes no `Query` or `Scan`, so the policy below grants neither. The count of 256 is part of the layout and is not configurable, since changing it would move items.

DynamoDB documents a ceiling of 1,000 write units a second per partition. A new id costs two (the claim and the commit) and a duplicate one, for items under 1 KB; an id close to the 1,024-byte limit makes its item larger and each write cost two units. Hashed over 256 keys, one ingest table's ids by that figure take about 128,000 new ids a second, once DynamoDB has spread the keys over partitions. DynamoDB does not split one key's items across partitions while its sort keys keep increasing, which time-ordered ids (ULIDs, UUIDv7, counters) do, so plan on the 256 keys rather than on a split. In practice the dedupe table binds first, across every tenant and ingest table it serves: its default quota is 40,000 write units a second (about 20,000 new ids), raised on request, and a new on-demand dedupe table starts at about 4,000 writes a second (about 2,000 new ids), serving up to double its previous peak within 30 minutes. Raise its warm throughput before onboarding a tenant that will start near those figures. Throttled claims count toward the dedupe table's circuit breaker described below, which every tenant of its dedupe shard shares on a pod, so one ingest table over its limit can hold back the other ingest tables of its dedupe shard on that pod too, a second at a time.

Turn TTL on for `ex`. Correctness never depends on TTL, because a claim whose `ex` has passed counts as absent whether or not DynamoDB has deleted it yet; TTL only reclaims the storage. TTL removes lapsed claims, and a committed id once its [`dedupe.retention`](/settings-directory#deduplication) ends. With the default retention `"0"` (forever) a committed item carries no `ex` and is kept, so the dedupe table grows by one item (about 200 bytes) per distinct id. Boot checks each dedupe table, logs the key schema it found (`dedupe: dynamodb table checked`, with `key_schema=pk+sk` or `key_schema=pk`), and logs a warning if TTL is off; a key schema that is neither layout is a misconfigured table, handled as described below.

**A dedupe table keyed by `pk` alone**, the only layout 0.2.0 accepts, is served the same way, with no setting: its `pk` holds tenant, ingest table and id together (`acme/clicks/evt-123`), and the backend writes to the dedupe table in whichever layout its key schema has. Every id is then its own partition key, so there is no per-ingest-table write ceiling; the cost is that finding one tenant's or one ingest table's items means scanning the whole dedupe table. Create new dedupe tables with `pk` and `sk`, whose per-ingest-table ceiling is above the dedupe table's default quota. The choice lasts the dedupe table's life. WaveHouse 0.2.0 treats a `pk`+`sk` table as misconfigured, so do not point a 0.2.0 pod at one. DynamoDB cannot change a key schema in place, so leave an existing dedupe table's definition as it is: adding `range_key` to it makes Terraform replace the table, which deletes its seen ids, or fails with deletion protection on. Each process checks the dedupe table only until a check first passes, and every store keeps the layout that check read, so a dedupe table replaced under the same name needs every pod restarted; until then, a `pk`+`sk` store on a table keyed by `pk` alone fails a claim that finds another id's item rather than answer it from that item.

To move an existing deployment to a `pk`+`sk` table:

1. Create the second dedupe table under a new name, and grant the pods' role the same five actions on it (the policy below names one table's ARN). Without them the pods' table check fails as a misconfigured table.
2. Pause the producers that retry, then wait one [`dedupe.lease`](/configuration#dedupe) (30 seconds by default), so every claim already made is committed or has lapsed before the copy reads it. The copy holds only what it read: an id first seen on the old table after the copy passed it, or still pending when copied, would be new to the new table.
3. Copy the items. An item's new `sk` is the last field of its old `pk`, the id as already stored, except that an empty one becomes `#` plus the SHA-256 in hex of no bytes; its new `pk` is the rest of the old `pk`, `<tenant>/<table>/`, followed by the bucket of that `sk`.
4. Stop every pod, then start them all with `dedupe.dynamodb.table` set to the new dedupe table. A rolling restart leaves pods on different tables, which do not share seen ids.
5. Resume the producers.

Skipping the copy leaves the new dedupe table with no seen ids, so an event accepted before the switch and retried after it is stored again.

An example in Terraform. Replace the tags with your own conventions:

```hcl
resource "aws_dynamodb_table" "wavehouse_dedupe" {
  name                        = "wavehouse-dedupe-${var.environment}"
  billing_mode                = "PAY_PER_REQUEST" # provisioned + auto scaling once traffic is steady
  hash_key                    = "pk"
  range_key                   = "sk"
  deletion_protection_enabled = true

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "ex"
    enabled        = true
  }

  server_side_encryption {
    enabled = true
  }

  tags = {
    Name        = "wavehouse-dedupe-${var.environment}"
    Project     = "wavehouse"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# The pods' role (EKS Pod Identity or IRSA). No Scan, no CreateTable.
data "aws_iam_policy_document" "wavehouse_dedupe" {
  statement {
    actions = [
      "dynamodb:PutItem",
      "dynamodb:DeleteItem",
      "dynamodb:BatchWriteItem",
      "dynamodb:DescribeTable",
      "dynamodb:DescribeTimeToLive",
    ]
    resources = [aws_dynamodb_table.wavehouse_dedupe.arn]
  }
}
```

With `dedupe.shards` above 1, create one such table per dedupe shard, named `<table>-0` to `<table>-(N-1)`, and name every table's ARN in the policy. Only the pods running the `dedupe` [role](/configuration#process-roles) need the policy: a pod without that role makes no DynamoDB call.

Select it in the boot config, on every pod that should share seen ids (all the keys are in the [Configuration Reference](/configuration#dynamodb-dedupe)):

```yaml
dedupe:
  backend: dynamodb
  dynamodb:
    table: wavehouse-dedupe-prod
    region: us-east-1 # or leave empty for AWS_REGION
```

or `WH_DEDUPE_BACKEND=dynamodb`, `WH_DEDUPE_DYNAMODB_TABLE=wavehouse-dedupe-prod`. A table that is missing, has the wrong key schema, or refuses the pod's credentials refuses boot over a flat settings directory whose tenant has dedupe on, and is logged at `ERROR` otherwise. In every other case — a throttle or network failure, a nested directory, or no tenant with dedupe on — the pod boots, the records of every tenant with dedupe on (now or after a reload) that carry a dedupe id wait on the dedupe stage, and the check is retried in the background (backing off from one second to thirty, and at once after every reload). A reload makes no table call itself, and does not wait on a tenant whose dedupe setting is unchanged; it waits only for a tenant whose store it closes — dedupe switched off, or the tenant removed or rejected — and then only for that tenant's in-flight calls, before its store closes. No region at all (neither `region` nor one from the SDK chain: `AWS_REGION`, `AWS_DEFAULT_REGION` or a profile) refuses boot in both shapes. The check runs in every pod running the `dedupe` [role](/configuration#process-roles), whether or not any tenant has `dedupe.enabled` on; a pod without it opens no dedupe store. The per-tenant switch stays in each tenant's `config.json`.

For development against dynamodb-local, set `dedupe.dynamodb.endpoint` (for example `http://localhost:8000`) and `create_table: true`, and give the SDK any static credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) and a region. `create_table` without an `endpoint` refuses boot.

- **Credentials** come from the AWS SDK's default chain (EKS Pod Identity or IRSA in a pod; the environment or a profile locally), never from WaveHouse configuration.
- **Point-in-time recovery** is not needed. The table records which ids have been seen, so losing it produces duplicate rows, not lost events.
- **Cost:** every new event is two writes (the claim, then the commit), and a duplicate is one. On-demand, that is about $1.25 per million new events in us-east-1. Provisioned capacity with auto scaling is cheaper once traffic is steady. Storage is the other line: every distinct id stays in the table until its retention ends, forever at the default (see TTL above), at DynamoDB's per-GB-month rate.
- **One dedupe table serves every tenant of its dedupe shard,** so one tenant's burst can throttle the rest of that shard: every tenant, at `dedupe.shards: 1`. A throttled or unreachable dedupe table fails no ingest request while the dedupe stage has room: the dedupe worker keeps the shard's records on the dedupe stage and tries them again, in order, under a backoff, rather than publishing un-deduped, counted by `wavehouse_dedupe_retries_total{reason="store"}`. After five throttled or unreachable claims in a row within one second, the backend stops calling that dedupe table for a second and fails the claims against it immediately (`wavehouse_dedupe_dynamodb_short_circuits_total`), including when only one ingest table's partition keys are throttled in a `pk`+`sk` table. Each dedupe table has a breaker of its own, so the other dedupe shards' tables are still called. A duplicate or in-flight answer is not a failure and resets the count.
- **Metrics:** `wavehouse_dedupe_dynamodb_requests_total{op,outcome}`, `wavehouse_dedupe_dynamodb_request_duration_seconds{op}` (buckets from 1 ms to 2.5 s: `.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5`), `wavehouse_dedupe_dynamodb_unprocessed_items_total`, `wavehouse_dedupe_dynamodb_short_circuits_total`. `wavehouse_dedupe_dynamodb_table_ok` is 1 once every dedupe shard's table has passed its check and 0 until then: while it is 0, the records of tenants with dedupe on wait on the dedupe stage and no dedupe request is sent to the tables, and the check's own calls are not counted, so the request counter shows nothing. Alert on it staying 0. `wavehouse_dedupe_dynamodb_table_check_success_timestamp_seconds` is the Unix time the check passed, and 0 before that. Once the check passes it is not run again, so a table that later goes missing or refuses the pod shows in `wavehouse_dedupe_dynamodb_requests_total` outcomes instead. The table's own CloudWatch metrics `ThrottledRequests`, `SystemErrors` and `ConsumedWriteCapacityUnits` are worth alerting on too.

## Upgrading across the v2 ingest envelope

This is one step of [upgrading from 0.1.0](/upgrading#from-010-to-020); follow that page for the full order, which includes exporting the policy and pipes while 0.1.0 still runs.

The NATS envelope changed shape in 0.2.0: the row now travels positionally, with `format`, `columns` and `row` replacing `data` — and the queue changed layout with it: boot deletes the earlier build's queue (below), so nothing an older version published reaches the new worker, which could not read it anyway (it carries no `format`, so there is no way to say which value belongs to which column). **Drain first** to keep what the old build had not yet inserted.

The streaming surface loses something too, more quietly. SSE gap-fill (`?since=` / `Last-Event-ID`) replays from the queue, so the deletion takes the replay history with it, even after a *correct* drain: any replay spanning the upgrade silently omits the pre-upgrade events, with **no error and no frame**. Clients that need them should backfill over REST.

**The upgrade does not carry the old queue over at all.** Boot deletes the earlier build's queue and dead-letter queue (`WAVEHOUSE`, `WAVEHOUSE_DLQ`) and everything in them, logging a `WARN` with each one's message count: an event the old build had not yet inserted, and a row it had already parked, do not survive the upgrade. Draining first keeps the events not yet inserted; a row already parked is lost with the queue, since the earlier build offers no way to read one back (`GET /v1/ops/dlq/stats` returns counts only).

Three audits belong **before** the drain, because none of them is cheap to discover afterwards:

- **In 0.2.0 through 0.3.0, `Nullable(T) DEFAULT …` columns store `NULL` where they took their default.** A positional row has one slot per insertable column and no way to say *absent*, so a key the record omits rides as an explicit `null`. `input_format_null_as_default=1` turns that back into the default for a **non-nullable** column, but ClickHouse stores `NULL` on a nullable one whatever the setting says — only an absent key ever took the default. Following this runbook exactly still changes what lands in those columns, silently. The release after 0.3.0 stores the default again; see [From 0.3.0 to the next release](/upgrading#from-030-to-040).
- **Policy `check` blocks are now validated against the table.** A `check` naming a column the table lacks, one it computes (`MATERIALIZED`/`ALIAS`), or an `EPHEMERAL` one is a per-record `403` on *every* insert by that role. `wavehouse validate` cannot catch it — it never sees the ClickHouse schema — so audit them against their tables first. See [Access control → Insert checks](/access-control#insert-checks).
- **Every `WH_*` variable the binary does not bind refuses boot.** The old binary ignored a variable it did not read; the new one names every unbound one and exits before it opens the queue, so a pod spec or compose file that still carries one comes back from the upgrade as a container that will not start. Diff the environment against the [Configuration Reference](/configuration) first: a `WH_*` variable that is not in its tables is unbound, and whatever it used to configure now lives in the [settings directory](/settings-directory) or is gone. A Kubernetes Service in the pod's namespace named `wh` or `wh-*` counts too: it injects link variables under the `WH_` prefix (`WH_SERVICE_HOST` and `WH_PORT` for `wh`, `WH_FOO_SERVICE_HOST` and `WH_FOO_PORT` for `wh-foo`), so set `enableServiceLinks: false` on the pod spec.

**Keep ClickHouse healthy for the whole drain.** The build being drained does not retry an outage: every row of a failed insert is isolated and, failing again, parked on `WAVEHOUSE_DLQ` (or, with the DLQ off, left for redelivery), and the upgrade deletes both queues.

To drain before upgrading:

1. **Stop the producers**, or cut `/v1/ingest` at the reverse proxy. Nothing new should enter the stream.
2. **Wait for the in-flight batches to flush.** The build being drained closes a table's batch at 500 rows or after 5 s (it predates the `ingest.max_batch_bytes` and `ingest.max_batch_wait_ms` keys), so a few seconds after the last write is enough; give it longer if ClickHouse is slow.
3. **Confirm nothing is left unconsumed** before swapping binaries. Not that the stream is empty: it is dual-use, and deliberately retains ACKed messages for the SSE replay window, so a non-zero depth right after a clean drain is expected. Rows landing in ClickHouse is a success signal, **not proof the queue is drained** — when the DLQ is off, a row that fails its retry is skipped without being acked, so NATS keeps redelivering it while its neighbors land. Check that nothing is still failing or redelivering, and note which signal covers which case: [`GET /v1/ops/dlq/stats`](/api#get-v1opsdlqstats--dlq-statistics) is non-zero only where the DLQ is **on**; on a build that exposes it (from the v2 envelope on), `wavehouse_ingest_poison_total` counts unreadable envelopes on **either** setting, told apart by its `disposition` label (`parked` / `dropped`); and for a twice-failed row with the DLQ off — the case just described — the **only** signal is the `ERROR` log: `isolated bad row, DLQ disabled for table` on a build with the per-table switch, or, on v0.1.0, `isolated bad row, sending to DLQ` followed by `NATS DLQ publish failed`. A clean `dlq/stats` with the DLQ off proves nothing. There is no queue-depth gauge today ([#544](https://github.com/Wave-RF/WaveHouse/issues/544) tracks the related in-flight accounting), and `wavehouse_nats_in_msgs_total` (the old build's count of messages the embedded server received, its own pull requests included) dropping back to its idle rate is a supporting signal rather than a guarantee. Enabling the DLQ is not itself a drain: a parked row is not inserted, and the upgrade deletes it.
4. **Upgrade** as [Upgrading → Switch over](/upgrading#switch-over) describes, then re-enable ingest.

If you skipped the drain, the boot's `WARN` line for each deleted stream (`deleted the stream an earlier build kept for every tenant together`) says how many messages went with it: for `WAVEHOUSE_DLQ`, the parked rows lost; for `WAVEHOUSE`, a count that includes the acknowledged history kept for replay, already in ClickHouse — so it bounds the events lost rather than counting them, and is non-zero even after a clean drain.

## Dead Letter Queue (DLQ)

Under [`mq.backend: nats`](#external-nats) every tenant's parked rows go to the one shared dead-letter stream, under `<prefix>.dlq.{tenant}.{table}`, not `DLQ_{tenant}`, and a long outage fills the partitions its tables are in (or a table's `maxMsgsPerSubject`) rather than its `mq.max_bytes_gb`; the rest of this section holds. A batch insert ClickHouse **rejects** is retried row by row; while the tenant's `dlq.enabled` is `true` for the table (the seed default — a hot-reloadable [settings directory](/settings-directory#dead-letter-queue) key, overridable per table), the rows ClickHouse rejects again are published to the tenant's own dead-letter stream (`DLQ_{tenant}`) under subjects `dlq.{tenant}.{table}` (`0` for a directory that holds the four files) instead of retrying forever. A batch whose tenant has no ClickHouse connection — one no longer served, or one no pool could be opened for, such as by the connection ceiling — skips the row-by-row retry, which no row of it could pass: its tenant's switch is read once for the whole batch, and a tenant no longer served has no switch to read, so its batch is always parked. A ClickHouse that cannot take inserts at all — down, unreachable, overloaded, read-only, or refusing the configured credentials — parks nothing: its rows stay in the tenant's ingest queue and are retried with backoff, counted one per row each time they are handed back by `wavehouse_ingest_retries_total`, so a long outage shows up as a growing ingest stream (and, at the tenant's `mq.max_bytes_gb`, as ingest `503`s), not as a full DLQ — see [Ingest Pipeline](/ingest-pipeline#when-clickhouse-cannot-take-an-insert). Monitor DLQ depth via `GET /v1/ops/dlq/stats`, per tenant (`?tenant=`; tenant `0` without it).

## Observability

Set `otel.enabled: true` (or `WH_OTEL_ENABLED=true`) to export traces, metrics, and logs, then point the OpenTelemetry SDK at your collector or gateway with the standard `OTEL_EXPORTER_OTLP_ENDPOINT` env var (always include a scheme — `https://` selects TLS, `http://` selects plaintext; with the endpoint unset the SDK defaults to **TLS** at `localhost:4317`, so a plaintext local collector needs `http://localhost:4317` set explicitly). `OTEL_EXPORTER_OTLP_HEADERS` carries cloud auth and `OTEL_EXPORTER_OTLP_CERTIFICATE` trusts a private CA, so telemetry can go to a local collector or straight to a TLS-protected cloud gateway with no sidecar. Each signal can be toggled independently — see [Configuration → OTel](/configuration#otel) for the full table of knobs.

WaveHouse **pushes** to an OTel collector; scraping-style pipelines (Promtail/Grafana Alloy → Loki, Vector, Fluent Bit) read stdout directly and own their own sample rates. The `otel.{traces,logs}.sample_rate` knobs apply only to the OTLP push path. Stdout always emits 100%. The logger fans out to both stdout and OTLP, so stdout output never disappears regardless of collector state. gRPC exporters are lazy, so an unreachable collector does not block startup — transient export errors are surfaced via the OTel SDK's error handler instead.

### Following one request or one tenant

Every log record written through a request's context (as the request path logs) carries `request_id` and `client.address`, and `tenant` once the request's tenant is known: the `X-Tenant-ID` a `/v1` route resolves, or the `?tenant=` an ops route names, from authentication on (tenant `0` for any other ops route that names none, reads, raw SQL and the schema refresh alike; a settings reload that names none acts on every tenant and carries none). The request's server span carries the same attributes under the same names, so one query finds both (SSE streams on `/v1/stream`, the probes, `/v1/health` and the metrics path open no server span, so their correlation is on log lines only: `/v1/stream` and `/v1/health` carry `request_id`, `client.address` and `tenant`, while the bare probes and the metrics path resolve no tenant and carry the other two). `client.address` is the connection's address unless it comes from a proxy listed in [`server.trusted_proxies`](/configuration#server), which makes it the client the proxy names in `X-Forwarded-For`; a request from a listed proxy also joins the proxy's trace when it sends a `traceparent` (see [Reverse proxy → Client address and trace context](/reverse-proxy#client-address-and-trace-context)). A connection whose own address cannot be read has none: its log records leave `client.address` out, and its server span's `client.address` is empty. A record that already names a tenant keeps its own. The request id is the `X-Request-Id` the request arrived with, when it was sent once and is 1 to 128 printable ASCII characters with no spaces, and otherwise a fresh random 32-hex-character id; either way the response carries it back in `X-Request-Id`, so a log line can be joined to a proxy's access log or to a client's report. Have the proxy set the header (see [Reverse proxy](/reverse-proxy#header-and-auth-forwarding)). Neither the request id nor the client address is a label on `wavehouse_http_request_duration_seconds` or the OpenTelemetry HTTP server metrics, since either would add a series per request or per client; `wavehouse_http_request_duration_seconds` carries `tenant` instead (see [Many tenants](#many-tenants)). The ingest worker's lines are not request-scoped and carry the tenant only where they name it.

Each statement a query path sends ClickHouse is a `clickhouse.query` client span under the request's server span: one per statement on `POST /v1/query`, a pipe (with `pipe` naming it) and `POST /v1/ops/query`, carrying `operation` and `result` as `wavehouse_clickhouse_query_duration_seconds` labels them, with `db.system`, `db.name`, `db.operation` (the statement's verb), `server.address`, `server.port`, and on a structured query `db.sql.table`. A cache hit sends nothing and opens none, and callers coalesced onto an identical in-flight query share its one statement: the span is in the trace of the request that sent it, and the others' traces have none. Neither the statement nor its parameters are on the span, since both can hold row values: a failure is marked with `error.type` and a description of the `result` alone, as ClickHouse's message can quote the statement, and a call its client walked away from (`result` `canceled`) is not marked failed. The statement carries the span's trace context to ClickHouse (see below).

An ingest request's trace continues past the queue. The handler publishes a request's rows in windows of up to 256, and each window's publishes are one `mq.publish` producer span under the handler's span (`IngestHandler.Handle`), with `messaging.system` `nats`, `messaging.operation` `publish`, `kind` `ingest`, `messaging.batch.message_count` (the rows handed to its publishes, so a window cut short by a failed publish counts only the rows it reached, the failed one included) and `attempts` (the tries its publishes took, retries included), marked failed with the error recorded when a publish fails, unless the publish's context was canceled; it rides in the queue headers of each of its rows. One span per window rather than per row keeps a large request from crowding the rest of its trace out of the exporter's queue. A row the worker parks on the dead-letter queue gets one of kind `dlq`: under the flush span when its own `INSERT` failed, otherwise a root of its own. The worker's flush of a batch opens a span of its own, `IngestWorker.Flush`, linked to the first publish span of each distinct trace whose rows it holds (usually one per request; requests that joined one caller's trace share one link; a batch holds rows from many requests, so the link, not a parent, is what ties them; a request's trace shows no worker span inline, and the flush's `producers` attribute counts those traces, of which at most the first 128 are linked), with `tenant`, `table` and `rows`. Under it, `clickhouse.insert` wraps each `INSERT` with the standard database attributes (`db.system`, `db.name`, `db.operation`, `db.sql.table`, `server.address`, `server.port`) and `rows`, and records the error when the `INSERT` fails, refused by ClickHouse or ClickHouse unreachable or timed out. Each flush is a trace of its own, sampled at `otel.traces.sample_rate` independently of the requests it links to, so below `1.0` either end of a link may be missing; to keep them together, sample at 100% at the source and downsample at the collector. With the `api` and `ingest` roles in separate processes the link crosses them, so a slow or failed insert reads back to every request that produced its rows.

With traces on, each statement WaveHouse sends ClickHouse carries the trace context of the span it runs under. On the native protocol, which only the schema refresh uses, it rides in the query packet: the refresh's statements carry `SchemaRegistry.Refresh`. On the HTTP interface it is a W3C `traceparent` header (with `tracestate` when there is one): a structured query, a pipe and `POST /v1/ops/query` carry their `clickhouse.query` span, and the worker's `INSERT` its `clickhouse.insert`. It replaces any `traceparent` or `tracestate` set under [`clickhouse.headers`](/settings-directory#clickhouse); WaveHouse adds no `baggage` header, though one set there is sent as configured. A ClickHouse server with OpenTelemetry tracing set up records its own spans for a sampled statement as children of that span, in `system.opentelemetry_span_log`, so its side of a slow query joins the engine's trace once that table reaches your tracing backend; a server without it ignores the context. With traces off, WaveHouse opens no spans and adds no trace context, and a `traceparent` a client sent is never passed on to ClickHouse. A `traceparent` or `tracestate` set under `clickhouse.headers` is then sent as configured. Getting ClickHouse's spans out is ClickHouse's own monitoring: WaveHouse does not read or export them.

A failure is marked on the span it happened in, so a trace search for errors finds it. The handler's span is marked failed when the handler answers a `5xx` (a full or unavailable queue, a failed publish, a record that cannot be encoded, or a schema not discovered yet), with the response's message as the description. A `4xx` leaves it unset, as it leaves the server span: the client's mistake, or the `499` of a client that went away while its publish was in flight. Each tenant's schema refresh runs in a `SchemaRegistry.Refresh` span carrying `tenant`, marked failed with the error recorded when the refresh fails (a canceled refresh, at shutdown, for a tenant no longer served, or on demand with its caller gone, is not a failure, and is neither logged nor counted in `wavehouse_schema_refresh_failures_total`), and the `schema auto-refresh failed` and `schema discovery retry failed` lines are written inside it, so they carry its `trace_id` and `span_id`.

### Pattern: Local collector (SigNoz, OTel Collector, Alloy)

A local collector almost always speaks **plaintext** gRPC, but the SDK's unset default endpoint is **TLS** at `localhost:4317` — so enabling OTel alone is not enough. Point it at the collector with an explicit `http://` scheme: `OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317` (or leave the endpoint unset and set `OTEL_EXPORTER_OTLP_INSECURE=true`). All three signals (traces, metrics, logs) push to the same endpoint, each over its own connection. This is the simplest setup.

```yaml
otel:
  enabled: true   # plaintext local collector: also set OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 (the unset SDK default is TLS)
```

### Pattern: Direct-to-cloud OTLP (Honeycomb, Grafana Cloud)

Set `OTEL_EXPORTER_OTLP_ENDPOINT` to an `https://` URL to select TLS (system root CAs), and `OTEL_EXPORTER_OTLP_HEADERS` for the per-RPC auth every cloud OTLP gateway expects — no sidecar required to terminate TLS or inject auth. For a private or self-signed gateway, point `OTEL_EXPORTER_OTLP_CERTIFICATE` at the CA certificate; for mutual TLS, add `OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE` and `OTEL_EXPORTER_OTLP_CLIENT_KEY`. These apply to the trace, metric and log signals alike.

**Honeycomb** (single endpoint, per-RPC auth):

```bash
export WH_OTEL_ENABLED=true
export OTEL_EXPORTER_OTLP_ENDPOINT=https://api.honeycomb.io:443
export OTEL_EXPORTER_OTLP_HEADERS=x-honeycomb-team=YOUR_API_KEY
```

**Grafana Cloud OTLP gateway** (Basic auth):

```bash
export WH_OTEL_ENABLED=true
export OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp-gateway-prod-us-east-0.grafana.net:443
# instanceID:token, base64-encoded (tr -d '\n' strips base64's line wrap)
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Basic $(printf '%s' "$INSTANCE_ID:$TOKEN" | base64 | tr -d '\n')"
```

### Pattern: Datadog (via local DDOT Collector)

Datadog has no public direct-to-cloud OTLP endpoint — telemetry must transit a local OTLP receiver that re-exports over Datadog's own protocol. The supported receiver is the [DDOT Collector](https://docs.datadoghq.com/opentelemetry/setup/ddot_collector/) embedded in the Datadog Agent, which exposes a standard OTLP receiver on `4317`. Point WaveHouse at the local receiver as plaintext — the API-key auth lives on the Agent, so no `OTEL_EXPORTER_OTLP_HEADERS` is needed:

```bash
export WH_OTEL_ENABLED=true
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317   # plaintext gRPC; DD_API_KEY is on the Agent
```

### Pattern: Grafana Cloud / Mimir / Loki / Tempo via Grafana Alloy

The Grafana stack typically wants Prometheus-style scraping for metrics, stdout scraping for logs, and OTLP push for traces. Wire it like this:

- **Logs**: Alloy scrapes stdout via the Docker socket / file tail / k8s logs API — stdout always emits 100%. If traces also go via OTLP (`otel.enabled: true`), the stdout lines carry `trace_id`/`span_id` for Loki-to-Tempo links whether or not `otel.logs.enabled` is on. Leaving it on also pushes logs over OTLP, so drop that stream in Alloy, or turn it off and scrape stdout alone.
- **Traces**: Set `OTEL_EXPORTER_OTLP_ENDPOINT` to Alloy's `otelcol.receiver.otlp` listener (`http://alloy:4317`). Alloy forwards to Tempo.
- **Metrics**: Set `prometheus.enabled: true`. Alloy's `prometheus.scrape` reads `http://wavehouse:8080/metrics` (or whatever port you configured). The `prometheus` block is independent of `otel.*` — you can leave `otel.enabled: false` if Alloy is only scraping (no OTLP push at all), or combine the two if traces still go via OTLP, with `otel.metrics.enabled: false` so metrics aren't also pushed.

```bash
export WH_OTEL_ENABLED=true            # traces go via OTLP
export WH_OTEL_METRICS_ENABLED=false   # Alloy scrapes /metrics instead
export WH_PROMETHEUS_ENABLED=true
export OTEL_EXPORTER_OTLP_ENDPOINT=http://alloy:4317
```

For the metrics path specifically: WaveHouse uses the OTel SDK's Prometheus exporter under the hood, which translates OTel metric names to Prometheus conventions automatically (dots and dashes become underscores; counters get a `_total` suffix). Existing OTel instruments don't need renaming.

### Telling processes apart

Every span, metric series and OTLP log record names the process that sent it, so replicas of one role, or two builds during a rollout, never merge into one source. The identity rides as resource attributes: `service.name` (`wavehouse`), `service.version`, `service.instance.id` (the boot config's `instance_id`), `wavehouse.roles`, `wavehouse.git_commit` and `wavehouse.build_time`. A Prometheus-compatible backend that ingests OTLP (Mimir, Grafana Cloud) maps `service.name` and `service.instance.id` to a series' `job` and `instance` labels; the Prometheus endpoint reports them on `target_info`. Override any of them, or add your own, with the standard `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` environment variables, which win on a shared key; on Kubernetes, `OTEL_RESOURCE_ATTRIBUTES=k8s.pod.name=$(POD_NAME)` from the downward API is the usual addition. Every log line after the boot config loads carries `instance_id` as a field too, stdout included.

Which build each process runs is the `wavehouse_build_info` gauge, always `1`, labeled `version`, `git_commit`, `build_time` and `roles` (sorted, comma-separated, whatever order `roles` was written in). A mixed-version rollout shows as more than one `version`:

```promql
count by (version) (wavehouse_build_info)
```

### Request latency and ClickHouse queries

Every process times the HTTP requests on `server.port` (scrapes on a dedicated `prometheus.port` listener are not timed), and an API process times each statement its query paths send to ClickHouse. Both are histograms in seconds, with buckets from 5 ms to 30 s, and both carry the [tenant label](/configuration#metric-labels) of a served tenant's requests:

| Metric | Labels |
| --- | --- |
| `wavehouse_http_request_duration_seconds` | `route` is the route's pattern, such as `/v1/pipes/{name}`, never the path a client sent. A request answered under a prefix without reaching one of its routes (an unknown path or an unsupported method under `/v1`) is labeled with the prefix's pattern, such as `/v1/*`. The `/v1/ops` gates run before its routes, so a request they refuse (`401` or `403` from the admin gate, `503` while a token verifier is pending) is labeled `/v1/ops/*`, not the route it named. On the other `/v1` routes a request refused for its tenant keeps the route it matched (`4xx` for a malformed or unknown tenant, `5xx` for one whose settings were rejected). A request that reached no prefix (an unknown top-level path, a method net/http does not name, or a CORS preflight) is labeled `unmatched`. `method` is the request's, or `other` for a method net/http does not name. `status_class` is `2xx`, `3xx`, `4xx` or `5xx`; a panic counts as the `500` it answers, and an ingest request whose client went away while its publish was in flight as the `499` it is answered with, a `4xx`, so a `5xx` alert does not fire for clients that left. A publish the queue refused as full stays the `503` it is answered with, a `5xx`, even when the client has left. SSE streams on `/v1/stream` are not counted: `wavehouse_sse_stream_duration_seconds` is their lifetime. |
| `wavehouse_clickhouse_query_duration_seconds` | `operation` is the path that sent the statement: `query` (`POST /v1/query`), `pipe` and `pipe_write` (a pipe that reads, and one that writes) or `ops_query` (raw SQL on `POST /v1/ops/query`, timed to the end of the response body). `result` is `ok`, `canceled` when the client went away before the statement finished, or the [error code](/api#clickhouse-errors-on-the-query-paths) the response carries without its `clickhouse.` prefix: `rejected`, `limit_exceeded`, `access_denied`, `misconfigured`, `unavailable`, `response_too_large` or `unknown`. One value per statement sent: a cache hit records none, and requests coalesced onto one query record it once. |

The histogram's `_count` series is the request or query rate, so the error rate needs no counter of its own. The share of requests answering `5xx`:

```promql
sum by (route) (rate(wavehouse_http_request_duration_seconds_count{status_class="5xx"}[5m])) / sum by (route) (rate(wavehouse_http_request_duration_seconds_count[5m]))
```

Queries ClickHouse could not take:

```promql
sum by (operation) (rate(wavehouse_clickhouse_query_duration_seconds_count{result="unavailable"}[5m])) > 0
```

The 99th percentile of each route's latency:

```promql
histogram_quantile(0.99, sum by (route, le) (rate(wavehouse_http_request_duration_seconds_bucket[5m])))
```

### Ingest requests and queue publishes

An API process counts what `POST /v1/ingest` does with each record, and every process that publishes times each publish: the API its ingest rows and the records it puts on the dedupe stage, the `dedupe` role the records it passes on to the ingest queue, the `ingest` role its dead-letter parks. Both carry the [tenant label](/configuration#metric-labels):

| Metric | Meaning |
| --- | --- |
| `wavehouse_ingest_records_total{table, result}` | Each record the handler read, in a single object or a batch, once. `result` is `queued` (on the ingest queue, or on the dedupe stage for a record that carries a dedupe id); a rejection: `invalid_body` (in a body ClickHouse's parser refused, which publishes nothing: each record up to and including the one refused, whatever the cause, a value that does not fit its column, an unknown column or one the role may not write), `forbidden` (an insert `check` the record failed), `missing_id` (no dedupe id, under `dedupe.require_id` or in a column that [needs one](/settings-directory#deduplication)) or `too_large` (more than the queue takes in one message, a `413`); `declined`, a record the validation engine reached no verdict on, or whose check it could not evaluate (a `422`); or a whole-request failure: `queue_full`, `queue_unavailable` or `publish_failed` (any other publish or encode failure); or `canceled`, when the client went away before the request finished; a publish that failed while the client was still there keeps its failure's result. A whole-request failure stops the request in the window it hit: that window's records not yet published are counted under the failure's result, those already published as `queued`, and rejected ones under their rejection. The records after it are never processed or counted. A request refused whole for any reason but the parser's counts nothing here: `wavehouse_ingest_refusals_total` has it. |
| `wavehouse_ingest_refusals_total{table, reason}` | Each request refused whole with none of its records in `wavehouse_ingest_records_total`, once, where the HTTP histogram has only its status class. `reason` is `forbidden` (`401` or `403`: the role may not insert into the table); `read_only` (`400`: [it is addressed to a view, or to a table that takes no `INSERT`](#clickhouse-schema)); the body's own `content_type` (`415`), `too_large` (`413`), `unreadable` (`400`, a body that did not arrive whole) or `empty` (`400`); `busy` (`503`, no parse slot or no place for a long body: the process is short of CPU for its ingest); `time_limit` (`422`, past the tenant's `ingest.parse_timeout`); `declined` (`422`, the validation engine reached no verdict on the body); `unavailable` (`503`, [the type layer cannot serve the table](#chtypes-artifacts)); `role_refused` (`500`, the role's insert permissions cannot be enforced on the table); `failed` (`500`, the parse itself failed); or `canceled`, when the client went away first. A request for a table the tenant does not have, or whose schema is not loaded yet, or one that names no table, is in neither metric, only in `wavehouse_http_request_duration_seconds`. |
| `wavehouse_mq_publish_duration_seconds{kind, result}` | Each publish, retries included, on either broker. `kind` is `ingest`, `dedupe` for a record published to the dedupe stage, `dlq` for a row the worker parked on the [dead-letter queue](#dead-letter-queue-dlq), or `history` for a batch of written rows it recorded for SSE replay (one value per batch). `result` is `ok`, `queue_full`, `unavailable`, `error`, or `canceled` when the caller went away first (a client gone, or a worker stopping mid-park). Buckets run from 1 ms to 20 s, which covers three attempts at the 5 s publish timeout. |

A process running the `dedupe` role counts what its dedupe worker does with the records it takes off the dedupe stage. These carry no tenant label:

| Metric | Meaning |
| --- | --- |
| `wavehouse_dedupe_records_total{result}` | Each record the dedupe worker settled. `result` is `unique` (its id was new: published to the ingest queue and committed), `duplicate` (dropped) or `undeduped` (published without a check, because dedupe was off for its tenant by the time the worker took it). |
| `wavehouse_dedupe_retries_total{reason}` | What the worker tried again. Each failed try of a window of up to 256 records counts once, the window staying in place and holding its dedupe shard: `store` (the dedupe store could not answer), `in_flight` (another claim held one of the ids), `queue_full` (the ingest queue refused a record as full), `publish` (the ingest queue could not take a record for another reason) and `commit` (the claims could not be committed). A window held through an outage counts once for every try, so the rate is of tries, not of windows held. Alert on `store` growing: the records of that shard are waiting on the dedupe store. `queue_full` growing is every table of that shard waiting on an ingest queue that has no room. |

A body the parser refuses is one `400` to the HTTP histogram, however many records it held, and a batch answers `200` with its rejected records in the body. Its `WARN` line, `ingest body refused by the parser`, names the tenant, the table, the record and ClickHouse's `exception_code`; ClickHouse's message goes only to the client, since it can quote the record. The share of records refused by the parser, which jumps when a producer starts sending a field the table does not have:

```promql
sum by (table) (rate(wavehouse_ingest_records_total{result="invalid_body"}[5m])) / sum by (table) (rate(wavehouse_ingest_records_total[5m]))
```

Dead-letter parks that failed, whose rows stay in the ingest queue and are retried:

```promql
sum(rate(wavehouse_mq_publish_duration_seconds_count{kind="dlq", result!="ok"}[5m])) > 0
```

### Ingest writes

An ingest process reports what it writes to ClickHouse. Each carries the [tenant label](/configuration#metric-labels) of the rows' tenant, when that tenant has a ClickHouse connection; rows of a tenant with none (see `dead_lettered` below) carry no tenant:

| Metric | Meaning |
| --- | --- |
| `wavehouse_ingest_rows_total{table, outcome}` | Rows the worker settled. `outcome` is `inserted` (written by an `INSERT` that succeeded; if the ack that follows fails, the row can come back on redelivery, and is then written and counted again), `dead_lettered` (parked on the [DLQ](#dead-letter-queue-dlq) after ClickHouse rejected the row on its own, or because its tenant had no ClickHouse connection) or `left_unacked` (neither, so the row comes back on redelivery: the DLQ is off for the table, or the DLQ publish or its ack failed). A row left unacked is counted again on every attempt. |
| `wavehouse_ingest_insert_duration_seconds{mode, result}` | Each `INSERT` the worker sent, with buckets from 5 ms to the seed's 30 s [`clickhouse.insert_timeout`](/settings-directory#clickhouse). `mode` is `batch`, or `isolated` for one row of a batch that fell back to row-by-row isolation. `result` is `ok`, the failure's class as `wavehouse_ingest_retries_total` labels it (`rejected`, `unavailable`, `denied` or `unknown`), or `deadline` for an `INSERT` the flush cut off ahead of the ack wait. A tenant with no ClickHouse connection sends nothing and records nothing. |
| `wavehouse_ingest_batch_rows` | Rows in each bulk `INSERT`, with buckets from 1 to 100,000 (`1, 5, 10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000, 100000`), the default `mq.max_ack_pending`, the most rows a batch can hold. A batch is flushed once its rows' JSON reaches the tenant's [`ingest.max_batch_bytes`](/settings-directory#ingest) or `ingest.max_batch_wait_ms` after its first row, and keeps filling past the target while the table's previous flush is still running; when the worker stops, it flushes whatever each table holds, whatever its size. Read with `wavehouse_ingest_batch_bytes`: bytes per batch over rows per batch is the tenant's row width across its tables, since neither histogram carries `table`; one table's is `wavehouse_ingest_bytes_total` over `wavehouse_ingest_rows_total` under its `table`. |
| `wavehouse_ingest_batch_bytes` | Bytes in each bulk `INSERT`'s body — its rows' JSON lines, one newline each included, so one byte per row more than the JSON `ingest.max_batch_bytes` sums — with buckets in powers of four from 1 KiB to 64 MiB; the seed's 256 KiB target is one of them. Batches that sit under the target mean many small parts in ClickHouse and the timer doing the flushing (`wavehouse_ingest_flushes_total`); batches well past it mean rows arrived while the previous flush was still running, faster than one flush at a time drains them (see the insert latency below). |
| `wavehouse_ingest_bytes_total{table, outcome}` | The bytes of the rows `wavehouse_ingest_rows_total` counts, each row's JSON line with its newline, under the same `outcome`, so bytes per second per table and bytes per row read off one panel. |
| `wavehouse_ingest_flushes_total{table, trigger, queued}` | Batches the worker flushed, by what asked for the flush and whether the batch waited behind the table's previous flush. `trigger` is `size` (the batch's rows' JSON reached `ingest.max_batch_bytes`), `timer` (`ingest.max_batch_wait_ms` passed since its first row with the target out of reach), `shutdown` (what the table held when the worker stopped, which no trigger had asked for yet) or `none` (the batch of a tenant with neither limits nor a pool — no longer served, or served with both refused — flushed at its first row to be parked, which no target or timer sized). `queued` is `true` for a batch that waited behind the table's previous flush, counted under the trigger that fired first, or `shutdown` when the worker stopped before one did; that wait puts the previous flush's `INSERT` on its rows' way toward `mq.ack_wait`, which the ack-wait rule in [Ingest](/settings-directory#ingest) does not count; such a flush stops ahead of its batch's ack wait and hands back the rows it has not written, under `wavehouse_ingest_retries_total{reason="deadline"}` ([Ingest Pipeline](/ingest-pipeline#when-clickhouse-cannot-take-an-insert)). A busy table whose batches mostly flush on the timer never reaches its target: its traffic is too light for it, or the tables' batches hold the shared `mq.max_ack_pending` together before any does ([Ingest](/settings-directory#ingest)). |
| `wavehouse_ingest_isolations_total{table}` | Bulk `INSERT`s ClickHouse refused that the worker retried row by row. |

Every delivery the worker settles is counted in exactly one of `wavehouse_ingest_rows_total`, `wavehouse_ingest_retries_total` (handed back for a retry, delayed unless the flush only ran out of time, `reason="deadline"`; a hand-back whose NAK fails is still counted here, and that row comes back after the ack wait instead) and `wavehouse_ingest_poison_total` (an envelope it could not read). Two kinds are counted in none: an unreadable envelope whose DLQ publish or ack failed, which stays in the stream and is counted once it is parked or dropped, and rows handed back unprocessed when the worker stops. Whether ingest is writing:

```promql
sum by (table) (rate(wavehouse_ingest_rows_total{outcome="inserted"}[5m]))
```

The 99th percentile of a bulk `INSERT`'s latency, which rises before inserts start failing when ClickHouse is in trouble:

```promql
histogram_quantile(0.99, sum by (le) (rate(wavehouse_ingest_insert_duration_seconds_bucket{mode="batch"}[5m])))
```

The share of a table's batches that waited out the timer, the first thing to read when tuning `ingest.max_batch_bytes` or `mq.max_ack_pending`:

```promql
sum by (table) (rate(wavehouse_ingest_flushes_total{trigger="timer"}[5m])) / sum by (table) (rate(wavehouse_ingest_flushes_total[5m]))
```

The share that waited behind the table's previous flush, which grows as one flush at a time stops keeping up with a table's rows:

```promql
sum by (table) (rate(wavehouse_ingest_flushes_total{queued="true"}[5m])) / sum by (table) (rate(wavehouse_ingest_flushes_total[5m]))
```

### Message queue connection

WaveHouse reports its connection to the message queue, and under `embedded` the embedded server's traffic. These metrics count every message on the wire, including the client's own control traffic (JetStream API replies, KV reads, consumer heartbeats), so they climb on an idle deployment and are not a count of events. Count rows with `wavehouse_ingest_records_total` and `wavehouse_ingest_rows_total` instead ([Ingest requests and queue publishes](#ingest-requests-and-queue-publishes), [Ingest writes](#ingest-writes)).

Under `mq.backend: nats` each process reports its own client connection:

| Counter | Meaning |
| --- | --- |
| `wavehouse_mq_client_messages_total{direction}` | Messages this process's client connection has received (`in`) and sent (`out`). |
| `wavehouse_mq_client_bytes_total{direction}` | Bytes it has received (`in`) and sent (`out`). |
| `wavehouse_mq_client_reconnects_total` | Times it has reconnected to the cluster. |

Its connectivity is `wavehouse_mq_connected` ([External NATS monitoring](#monitoring)).

Under `mq.backend: embedded` the embedded server reports `wavehouse_mq_embedded_connections` (the clients connected to it, the process's own included) and `wavehouse_mq_embedded_messages_total{direction}` (messages it has received from and sent to all of them). Neither backend exports the other's set.

`wavehouse_nats_connections` and `wavehouse_nats_in_msgs_total` are deprecated and will be removed in the next minor release. They describe this process's client connection under `nats` (`1` or `0`, and the messages it has received), and the embedded server under `embedded`, and `wavehouse_nats_in_msgs_total` is a gauge despite its name. Use `wavehouse_mq_connected` or `wavehouse_mq_embedded_connections`, and the `direction="in"` series of the message counters, instead.

### Settings reloads

Every process reads the settings directory and reloads it on its own, so a reload can be adopted by one pod and rejected, or only half applied, by the next. These metrics report each process's reloads; none carries a tenant label, and which tenant was rejected is in the reload's log line:

| Metric | Meaning |
| --- | --- |
| `wavehouse_settings_reloads_total{trigger, result}` | Reloads since boot, boot's own included. `trigger` is `boot`, `sighup`, `watch` or `api`. `result` is `adopted` (every tenant's folder adopted, and every component reconciled with it), `partial` (a tenant's folder was rejected, or a component failed to reconcile) or `rejected` (the reload was refused: a flat directory with an error, or a finding about the directory itself, where nothing changes; or the one folder a `?tenant=` reload read, whose tenant then stops being served). A whole-directory reload that rejects every folder counts as `partial`. |
| `wavehouse_settings_last_reload_successful` | `1` while the last reload's result was `adopted`, else `0`. |
| `wavehouse_settings_last_reload_success_timestamp_seconds` | Unix time of the last reload whose result was `adopted`; `0` if none has been. |
| `wavehouse_settings_tenants{state}` | Tenants this process holds, `served` or `rejected` (their folder failed its last validation, and their requests answer `503`). A flat directory is one served tenant. |
| `wavehouse_settings_tenants_removed_total` | Tenants a reload stopped serving because their folder was gone. |
| `wavehouse_settings_reconcile_failures_total{component}` | Components that failed to apply adopted settings: `clickhouse` (a tenant's pool not built or resized), `dedupe` (a tenant's embedded dedupe store not opened or closed as its `dedupe.enabled` asks), `mq` (a tenant's embedded queue not opened at its `mq.max_bytes_gb`, or not resized to it), `ingest` (a tenant's `ingest.max_batch_wait_ms` plus `clickhouse.insert_timeout` not under `mq.ack_wait` less the flush's margin (a tenth of it, at most 5 s, plus 5 s), so its previous values stay in force, or, with none to keep, its rows go back to the queue until a reload adopts valid ones; [Ingest](/settings-directory#ingest)) or `parse_timeout` (a tenant's `ingest.parse_timeout` over the boot config's `ingest.max_parse_timeout`, so the limit it had stays in force: the boot `ingest.parse_timeout` if it had none of its own; [Ingest](/settings-directory#ingest)). Each failure is logged as an error, and the next reload retries. |

A component that fails to reconcile does not change what `POST /v1/ops/settings/reload` returns, which reports on the folders alone, but it makes the reload `partial`. A failure while boot applies the settings counts against the boot reload the same way.

Alert when a process stops following its settings, and when a tenant starts being rejected:

```promql
wavehouse_settings_last_reload_successful == 0
max by (instance) (wavehouse_settings_tenants{state="rejected"}) > 0
```

### Dropped SSE frames

Each SSE stream has an outbound queue of its tenant's [`stream.subscriber_queue`](/settings-directory#streaming) frames (64 in the seed). When a client reads slower than its table's events arrive, the queue fills and the frames that do not fit are dropped. The drop is silent to the client: the stream carries on with later frames, so its `Last-Event-ID` moves past the gap, and a reconnect with it replays from after the gap, not across it. A client that notices a gap in its own rows can reconnect with `?since=` set to a time before it. A frame can also go unwritten because the stream ended with it queued. `wavehouse_sse_dropped_frames_total{table, kind, reason}` counts both, and `reason` tells them apart:

| `reason` | Meaning |
| --- | --- |
| `buffer_full` | The stream's queue was full: the client, or the network to it, is slower than the table's events. A burst of ingest can do this to a client that keeps up the rest of the time. |
| `client_gone` | The client disconnected, or a write to it failed before its token expired, with the frame queued or being written. |
| `stream_closed` | The server ended the stream with the frame queued, the token expired with the frame being written to a client that had stopped reading, or the frame came after the stream was told to end: a shutdown, its token's expiry, its tenant no longer served, or a live feed that may have skipped events (after a reconnect to NATS, for example), which ends every open stream so the clients replay. |

`kind` is the frame's: `event`, `replay`, `schema` or `keepalive`. `table` is the streamed table when the tenant's schema has it, and empty otherwise, since the name comes from the client. `tenant` is the stream's [tenant label](/configuration#metric-labels), as on the other `wavehouse_sse_*` metrics but the queue peak. A burst of drops often lands between two scrapes; `increase()` over a short window reads it as a count and clears soon after, where a 5-minute rate spreads it into a small average. Each `table`, `kind` and `reason` gets its series at its first drop, and neither `increase()` nor `rate()` counts a series' first sample, so the first burst for a combination can go unseen. With `prometheus.per_table_metrics` and `prometheus.per_tenant_metrics` both `false`, every `kind` and `reason` reads 0 from the start instead (see [counters that start at 0](/configuration#metric-labels)):

```promql
sum by (table) (increase(wavehouse_sse_dropped_frames_total{reason="buffer_full"}[1m])) > 0
```

`wavehouse_sse_queue_peak_frames` is the deepest any open stream's queue has been since the stream opened, across every tenant the process serves (it carries no tenant label). A peak near the smallest `stream.subscriber_queue` among them means a stream may be close to dropping; once one drops, its `SSE stream dropping frames` line (below) names the tenant and the queue's capacity. Because a peak only falls when its stream closes, a fill between two scrapes still shows.

The logs name the connection. Every stream logs `SSE stream opened` and `SSE stream closed` at `INFO`, with its `table` and `role` and, like every request's record, its `request_id` and `tenant` (the response's `X-Request-Id` is the same id). A stream dropping `buffer_full` frames logs `SSE stream dropping frames` at `WARN`, at most once every 10 seconds, with the frames dropped since its last such line (`frames_dropped`), its total so far, and its queue's depth, peak and capacity. Every close line says how the stream ended (`end`: `client_gone`, `shutdown`, `token_expired`, or `evicted`, which is a tenant no longer served or a live feed that may have skipped events), how long it lasted (`duration`), how many frames it dropped to a full queue (`frames_dropped_total`) and how many it left queued (`frames_discarded`); it is a `WARN` rather than an `INFO` when the stream dropped `buffer_full` frames.

### Panics

A panic is a bug in WaveHouse, and both kinds leave a record:

- **In a request handler.** The handler's panic is recovered, logged at `ERROR` as `panic recovered in handler` with `err`, `stack`, `path` and `method`, and answered with a JSON `500` unless the handler had already started its response. `wavehouse_http_panics_recovered_total` counts them. It has no labels, is present at `0` from start, and doesn't count `http.ErrAbortHandler`, which is `net/http`'s own way to end a response. A `500` it answers also lands in `wavehouse_http_request_duration_seconds` under `status_class="5xx"`, and a panic after the response started keeps the status already sent, so the counter is how you tell a panic from any other failure:

  ```promql
  increase(wavehouse_http_panics_recovered_total[10m]) > 0
  ```

- **In a background goroutine** (the ingest worker and its flushes and acks, the shard claims, a lease renewal, a schema refresh, the queue's consumers, the handler for each delivered message, the cache, and every other goroutine WaveHouse starts). WaveHouse recovers the panic only to record it, then panics again with the same value: the process may be left inconsistent, so it still exits with status 2, and your orchestrator, if one supervises it, restarts it. Before panicking again it logs one `ERROR`, `panic in background goroutine`, with `component` (`ingest_worker`, `shard_claims`, `mq_lease`, `schema_refresh`, …), `error`, `stack`, and what the goroutine was serving where it knows it: a `tenant`, `table` or `unit`, or the `lease`, `consumer`, `server`, `loop`, `releasing` or chtypes `line` it names. That record is JSON on stdout like every other, carries the process's `instance_id`, and with [OTLP logs](#observability) on, WaveHouse tries for up to two seconds to flush it to the collector before the exit. That is best effort: a collector that does not answer in time misses the record, which is still on stdout. Go's own plain-text panic trace still follows on stderr.

### Separating the `/metrics` listener

By default, `prometheus.port` is `0`, which mounts `/metrics` on the main API server port (typically `8080`). This is the friendliest setup for compose / quick-start use.

For production posture where metrics should not be exposed on the public API listener, set `port` to a separate non-zero value (e.g. `9091`). WaveHouse spins up a dedicated HTTP listener bound to that port serving only `/metrics`. Firewall the port to internal networks only; the main API listener stays where it was. Both listeners participate in graceful shutdown.

### Many tables

Thirteen metrics carry a `table` label, so each grows by one series per table that sees traffic, multiplied by its other labels. At a few dozen tables that is noise; with table-per-tenant schemas or thousands of tables it shows up in your time-series database's memory and bill. Set `prometheus.per_table_metrics: false` (`WH_METRICS_PER_TABLE=false`) to drop the label and report each metric summed over every table, on the Prometheus endpoint and OTLP push alike. WaveHouse logs one `WARN` naming the setting once its metrics have carried more than 500 distinct tables. See [Configuration → Metric labels](/configuration#metric-labels).

### Many tenants

The metrics about one tenant's work, such as request latency, ingest, the SSE streams and the cache, carry a `tenant` label, so each grows by one series per tenant that sees traffic, multiplied by its other labels: `wavehouse_ingest_records_total`, for one, adds a series for each table and result a tenant's records reach. Each process labels at most 100 tenants and reports every tenant after them as `tenant="_other"`, logging one `WARN` the first time it does. Each replica fills its own 100, so past that a tenant can be labeled on one replica and in `_other` on another. With more tenants than that, or a time-series bill that matters more than a per-tenant view, set `prometheus.per_tenant_metrics: false` (`WH_METRICS_PER_TENANT=false`) to drop the label and report each metric summed over every tenant, on the Prometheus endpoint and OTLP push alike. The OpenTelemetry SDK also keeps at most 2,000 label sets per metric (each a set of label values, which a histogram exports as one series per bucket plus two), and past 1,999 sends new ones to a single overflow set, labeled `otel_metric_overflow="true"` on the Prometheus endpoint and `otel.metric.overflow=true` over OTLP push. Counters and histograms are cumulative on the Prometheus endpoint, and on OTLP push by default, so their label sets, once recorded, hold their place until the process restarts; setting the SDK's `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta` makes OTLP push start each export interval with none, while the Prometheus endpoint stays cumulative. Tenants times tables can reach the limit well before 100 tenants, so alert on the overflow label in whichever form your backend receives it. See [Configuration → Metric labels](/configuration#metric-labels).

The OpenTelemetry HTTP server metrics carry no `server.address` or `server.port`, since both come from the request's `Host` header. Their request and response body size histograms are off by default; set `prometheus.http_body_size_metrics: true` (`WH_METRICS_HTTP_BODY_SIZE=true`) to keep them.

### Profiling

For a memory leak, a goroutine leak or a CPU hotspot in a running process, set `profiling.enabled: true` (`WH_PROFILING_ENABLED=true`). WaveHouse then serves Go's `net/http/pprof` endpoints under `/debug/pprof/` on `profiling.addr`, a listener of its own that is never the API port (see [Configuration → Profiling](/configuration#profiling)). It is off by default. The endpoints take no credential and a heap or goroutine dump shows the process's internals, so the default address is `127.0.0.1:6060`: nothing beyond the host reaches it. On Kubernetes, forward to it rather than exposing it:

```bash
# Leave this running; run the commands below in another terminal.
kubectl port-forward pod/<wavehouse-pod> 6060:6060
```

```bash
go tool pprof http://localhost:6060/debug/pprof/heap
go tool pprof 'http://localhost:6060/debug/pprof/profile?seconds=30'
curl -s 'http://localhost:6060/debug/pprof/goroutine?debug=2' > goroutines.txt
curl -s -o trace.out 'http://localhost:6060/debug/pprof/trace?seconds=5'
```

In Docker Compose, a loopback address inside the container is not reachable through a published port, so set `WH_PROFILING_ADDR=:6060` and publish it to the host's loopback only (`127.0.0.1:6060:6060`); boot logs a `WARN` for any address that is not loopback. The index at `/debug/pprof/` lists every profile. Block and mutex profiles stay empty, since WaveHouse sets no block or mutex sampling rate. A CPU profile or trace in flight ends when the process begins its graceful stop, rather than holding the stop to `server.shutdown_timeout`.

### Local Observability Stack

We intentionally do not maintain a heavy, multi-node observability cluster (like SigNoz or an ELK stack) for local development. Instead, we use lightweight, ephemeral, single-container tools that boot instantly and clean themselves up.

The underlying Docker run scripts live in `scripts/otel/` and are invoked via Make:

```bash
make obs-aspire   # Simplest, in-memory, no login
make obs-grafana  # Full Grafana LGTM stack, auto-login enabled
# Simple OTeL Frontend like aspire, with more control over dashboards
make obs-front
```

All three publish a **plaintext** OTLP gRPC receiver on `4317` (`make obs-front` also publishes OTLP/HTTP on `4318`). If you are running WaveHouse directly on your host, enable OTel and point it at them: `WH_OTEL_ENABLED=true OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 make dev` (`make dev` leaves OTel off, and the SDK's unset default dials `localhost:4317` over **TLS**, which a plaintext receiver rejects).

If you are running a containerized WaveHouse (e.g., via `deployments/compose/standalone.yaml`), add `WH_OTEL_ENABLED: "true"` and `OTEL_EXPORTER_OTLP_ENDPOINT: http://host.docker.internal:4317` to the `wavehouse` service's `environment:` block (exporting them in your shell is not enough: the compose file does not pass them through). On Linux Docker Engine also add `extra_hosts: ["host.docker.internal:host-gateway"]` to the service, since only Docker Desktop defines that name.

### Dashboards

Because we use ephemeral, single-container observability tools for local development, we no longer maintain strict, version-controlled JSON dashboards in this repository.

- If you use `make obs-aspire`, the UI is pre-built and requires zero configuration.
- If you use `make obs-grafana`, it is pre-configured to automatically provision the internal data sources and bypass the login screen. You can use Grafana's "Explore" tab to quickly jump between logs and traces.
- If you use `make obs-front`, it allows custom and comparison dashboards like grafana, but is simpler and easier to configure like aspire.

For production deployments, you should construct dashboards specific to your telemetry vendor (Datadog, Honeycomb, New Relic, etc.) based on the standard OpenTelemetry metrics and traces WaveHouse emits.

## Resetting Data in Development

### Option 1: Drop and Recreate Tables

```bash
docker compose -f deployments/compose/standalone.yaml exec clickhouse \
  clickhouse-client --query "DROP TABLE IF EXISTS clicks"

# Recreate the table, then restart WaveHouse to re-discover schemas
docker compose -f deployments/compose/standalone.yaml restart wavehouse
```

### Option 2: Full Reset (Clean Slate)

```bash
docker compose -f deployments/compose/standalone.yaml down -v
docker compose -f deployments/compose/standalone.yaml up -d
```

### Option 3: Reset for Local Binary Development

```bash
rm -rf data/         # Removes embedded NATS + Pebble data
                     # (run `make clean-all` to also drop docker volumes)
make clean           # Removes build artifacts:
                     # bin/, dist/, docs/dist/, docs/.dev-dist/
make build && ./bin/wavehouse
```
