---
title: "API Reference"
description: "All endpoints, authentication, request/response formats for the WaveHouse API."
sidebar:
  order: 7
---

Every HTTP endpoint WaveHouse exposes — ingest, query, streaming, and the admin-gated `/v1/ops/*` surface (raw SQL, schema introspection, DLQ stats, pipe inspection, settings reload) — with request/response formats, error codes, and examples. The JWT middleware always runs; what a caller can do is driven by the policy; see [Configuration](/configuration#authentication) for the full auth config surface.

## Authentication

**There is no auth on/off switch** — the JWT middleware always runs. A request to `/v1/*` may include a JWT Bearer token:

```text
Authorization: Bearer <token>
```

Before the token is read, every `/v1` route outside `/v1/ops/*` resolves the request's tenant from the `X-Tenant-ID` header — absent, tenant `0` — and answers `400` for a malformed id, `404` for an unknown one and `503` for one whose settings folder was rejected, whatever token the request carries; see [Multi-tenant deployments](/deployment#multi-tenant-deployments). A settings directory that holds the four files is tenant `0` alone, so a client that sends no header never meets these.

The JWT must use HMAC signing (HS256/HS384/HS512) or be validated via a JWKS endpoint (configured via `auth.jwks_url` in the [settings directory](/settings-directory#authentication) — per tenant, over [a nested directory](/deployment#the-nested-settings-directory), so a JWKS-issued token verifies only under the tenants whose `jwks_url` names its provider's key set; a tenant that leaves `jwks_url` empty verifies against its own `auth.jwt_secret` — tenants carrying the same secret accept each other's tokens, and an [audience or issuer](/settings-directory#audience-and-issuer) does not stop whoever holds that secret, so give each tenant its own — or validates no token at all while that is empty). While a tenant's JWKS has not been fetched yet — at boot, or after a reload built or rebuilt its verifier (a new tenant folder, one adopted again after being rejected or removed, or a changed `jwks_url`; a changed `audience`, `issuer` or `role_claim` keeps the key set already fetched, and `jwt_secret` is ignored under a `jwks_url`) — a request carrying a token is answered `503 {"error": "token verifier not ready: the tenant's JWKS has not been fetched yet"}` with `Retry-After: 30` rather than evaluated under the `default_role`; requests without a token are unaffected, and so is one authenticated by a valid operator key, which is checked first and never consults the verifier. The accepted signing algorithm is pinned to the active verifier and checked *before* any key is consulted: an HMAC deployment accepts only `HS256`/`HS384`/`HS512`, and a JWKS deployment accepts only the asymmetric family (`RS256/384/512`, `ES256/384/512`, `PS256/384/512`, `EdDSA`). Tokens using `alg: none`, or an algorithm from the other family (e.g. an `HS256` token sent to a JWKS deployment), are rejected outright. Under either verifier, when the tenant sets [`auth.audience` or `auth.issuer`](/settings-directory#audience-and-issuer), a token whose `aud` or `iss` does not match, or that has no such claim, is invalid.

For SSE connections where custom headers are not possible, you can pass the token as a query parameter:

```text
GET /v1/stream?token=<jwt>
```

The `Authorization` header takes precedence when both are provided: the `?token=` query parameter is only a fallback for clients that can't set headers — a hand-rolled browser `EventSource`, for instance — so a token in the more log-leakable URL never overrides an explicit header credential. A `?token=` is stripped from the URL after extraction whichever credential wins, so it stays out of WaveHouse's own logs — but it has already crossed the wire in the request URI, so redact query strings at any proxy, CDN, or load balancer in front.

Prefer the header wherever you can. Both SDKs always use `Authorization`, streams included, on browsers and servers alike; the query parameter exists for clients that have no other option.

**Authentication is decoupled from authorization.** A request with **no token**, or an **invalid/expired/malformed** one, is *not* rejected outright — it falls back to an empty role that resolves to the policy `default_role`, and authorization is decided downstream. Because the bad-token reason is remembered, a request that is then denied for lacking permission fails loud (`401` "invalid/expired token") instead of a bare `403`. [`GET /v1/stream`](#get-v1stream--server-sent-events-stream) is the exception: it refuses an invalid or expired token with that `401` whatever the `default_role` may read. Elevated access requires a valid token whose role is granted (or equals the `admin_role`). A `403` body has two forms: a request that resolves to **no role at all** (no token and no `default_role` configured) returns `{"error":"forbidden: request has no role and no public default_role is configured"}`, while a request carrying a concrete-but-unauthorized role returns the bare `{"error":"forbidden"}` shown in the tables below.

**Public (unauthenticated) access is driven by the policy.** Define a usable `default_role` and no-token requests are evaluated as that role (see [Roles & Access Control](#roles--access-control)); remove it and roleless requests are denied. Setting `default_role` equal to the `admin_role` is allowed — it makes every unauthenticated request admin (including `/v1/ops/*`), handy for local/dev — but it is logged loudly on every node that loads such a policy and must not be used in production. `/v1/ops/*` (raw SQL, pipe inspection, settings reload, schema, DLQ) is admin-only, and a pipe with **no `allowed_roles` authorizes nobody but the admin role** — but a pipe *can* be reached by the public when its `allowed_roles` lists the role the `default_role` resolves to (pipe access is plain allowlist membership, the same as any other role).

**Operator key (non-JWT, break-glass).** A separate, role-free credential — `auth.operator_key` — authorizes a caller as a **full-access platform operator** — the `/v1/ops/*` surface always, and the entire data plane while a policy is adopted (with none, its data-plane requests are denied like anyone else's) — without a JWT and independently of the token verifier. It carries no token claims, so a pipe whose SQL binds a `{{ jwt.<path> }}` claim answers it `[]` (a write pipe, `403`) — see [Binding token claims](/pipes#binding-token-claims). Present it in the standard `Authorization` header with the `Operator` scheme (forwarded verbatim by proxies, no collision with Bearer JWTs), or via the `X-Operator-Key` alias:

```text
Authorization: Operator <operator-key>
# or, equivalently:
X-Operator-Key: <operator-key>
```

It is checked *before* the Bearer token (so it wins when both are present), compared in constant time, and — unlike a JWT bearing the `admin_role` — is honored on `/v1/ops/*` **even when no policy is adopted** (an empty `policies.json`), making it the only credential that can still trigger `POST /v1/ops/settings/reload` over HTTP after the file is fixed. This deliberately bends "authentication is decoupled from authorization": a matching key both authenticates and authorizes in one step. It is disabled when empty (the default). See [Configuration — Authentication](/configuration#authentication) and [Access Control — Operator key](/access-control#operator-key).

### Roles & Access Control

WaveHouse extracts the role from a configurable JWT claim path (`auth.role_claim`, default: `role`). Role handling:

- **`admin_role`** (policy field, `"admin"` by default, exact case-sensitive match) — Full access to all tables, raw SQL, and admin endpoints. There is no separate `service` role, though the non-JWT operator key (above) reaches the same surface without a token.
- **Other roles** — Access determined by the access control policy, the settings directory's [`policies.json`](/settings-directory#policiesjson).

Policies support Hasura-style row-level and column-level permissions with JWT claim templating (e.g., `{{ jwt.app_metadata.tenant_id }}`).

## Response Format

### Error Responses

Error responses from WaveHouse carry a JSON body and the following headers:

```text
Content-Type: application/json
X-Content-Type-Options: nosniff
```

The body is always a JSON object that includes an `error` field describing the failure:

```json
{"error": "unknown table: clicks"}
```

Some endpoints attach extra fields alongside `error` on their **failure** responses — e.g. a failing `/readyz` returns `{"status":"not ready","error":"…"}`. The guarantee is scoped to failures: whenever a response signals an error (any 4xx/5xx), an `error` field is present and parseable. Success responses carry each endpoint's own shape and need **not** include `error` — a healthy `/readyz` returns just `{"status":"ready"}`.

The contract holds for handler-emitted errors (validation, permission denials, not-found, backend failures), for router-level `404`s and `405`s, and for the `500` a recovered handler panic produces — the last one only while no response headers or body bytes have been committed. Everything routes through one `writeJSONError` helper, so strict clients can branch on `Content-Type` consistently.

Every response, success or failure, also carries `X-Request-Id`: the id the request is logged and traced under. A request that sends one `X-Request-Id` of 1 to 128 printable ASCII characters, with no spaces, gets its own back; any other gets a fresh random 32-hex-character id. Quote it when reporting a failure ([Following one request or one tenant](/deployment#following-one-request-or-one-tenant)).

The per-endpoint error tables below list the bodies you can expect for each status code; the `Content-Type` and `X-Content-Type-Options` headers above apply uniformly and are not repeated.

:::caution[Streaming / partial-write responses]
For SSE, streaming endpoints, or any handler that has already started writing the response, a later panic is recovered and logged server-side but no JSON 500 body is written — once headers are flushed, replacing them would corrupt the stream. Clients consuming streams should treat connection termination or truncated output as the failure signal in those cases.
:::

### ClickHouse errors on the query paths

When ClickHouse fails a query on [`POST /v1/query`](#post-v1querytabletable--structured-query), [`/v1/pipes/{name}`](#getpost-v1pipesname--execute-named-pipe) or [`POST /v1/ops/query`](#post-v1opsquery--query-clickhouse), the status comes from **what kind of failure it was**, not from ClickHouse's HTTP status, which does not say which kind of failure it was: on 26.8 a syntax error is `400`, an unknown table `404` and a `TIMEOUT_EXCEEDED` `408` — the same statuses a proxy in front uses to mean something else. WaveHouse reads the ClickHouse exception code (the `X-ClickHouse-Exception-Code` header or the `Code: NNN.` in the message) and answers with two extra fields alongside `error`:

```json
{"error": "Code: 62. DB::Exception: Syntax error: …", "code": "clickhouse.rejected", "retryable": false}
```

When ClickHouse answers with an exception, `error` is its own message; a failure on the way to ClickHouse, or one of WaveHouse's caps, carries WaveHouse's text instead (for example `clickhouse request failed: …`). On `/v1/query` and pipes, which answer callers under [`default_role`](/access-control#default_role--public-unauthenticated-access) too, it drops the trailing `(version …)` ClickHouse ends the message with, and an answer with no exception code (usually from a proxy in front of ClickHouse) is reported by its status alone, `clickhouse answered HTTP 502 with no exception code`, never by its body; `/v1/ops/query` forwards both whole. On every path the server logs a codeless body at `WARN` when the answer is a `502 clickhouse.misconfigured` (`clickhouse refused WaveHouse's configuration`) or a `clickhouse.unknown` (`clickhouse answer with no exception code`); a codeless outage status (`503 clickhouse.unavailable`) or `413` is logged nowhere.

| Status | `code` | `retryable` | When |
| ------ | ------ | ----------- | ---- |
| 400 | `clickhouse.rejected` | `false` | ClickHouse read the statement and refused it: bad SQL, an unknown table, column or identifier, a type mismatch — any exception code not listed below; also a `413` with no exception code from a proxy in front of ClickHouse (the statement is too large for it). Sent again unchanged, it fails the same way |
| 400 | `clickhouse.limit_exceeded` | `false` | The query outran a limit it ran under: rows read or returned, bytes (`TOO_MANY_ROWS`, `TOO_MANY_BYTES`, `TOO_MANY_ROWS_OR_BYTES`), or, on `/v1/query`, the role's own `max_memory_usage` cap or a `max_execution_time` cap no longer than the tenant's `clickhouse.query_timeout` (`TIMEOUT_EXCEEDED`, `TOO_SLOW`, `MEMORY_LIMIT_EXCEEDED`). Narrow the query |
| 403 | `clickhouse.access_denied` | `false` | The ClickHouse user WaveHouse connects as lacks a grant the statement needs (`ACCESS_DENIED`). Grant it, or run something it may. Logged at `WARN` too |
| 502 | `clickhouse.misconfigured` | `false` | ClickHouse refused the credentials or database WaveHouse connects with: a wrong password, an unknown or expired user, a refused address, the database denied, a `401`/`403` from a proxy in front of it, or any other `3xx`/`4xx` with no exception code — a wrong path, a redirect WaveHouse does not follow, or a read the server refused as a write (`READONLY`, from a `readonly=1` profile or a statement the mutation classifier missed) (a codeless `408`/`429` is `503`, a `413` is `400 clickhouse.rejected`). Every query fails until the operator fixes the tenant's `clickhouse` settings, `clickhouse.password` included, so retrying does not help. Also a pipe whose SQL chooses an output format other than `JSONEachRow` (a trailing `FORMAT JSON` or `FORMAT CSV` on a `SELECT`), which fails every call until the clause is removed. Logged at `WARN` |
| 502 | `clickhouse.response_too_large` | `false` | The response outgrew the 64 MiB the reader buffers (`/v1/query`, pipes and `/v1/ops/query` alike). Narrow the query or add a `LIMIT` |
| 503 | `clickhouse.unavailable` | `true` | ClickHouse, or the way to it, could not take the query now: connection refused or dropped, a timeout, too many queries, memory pressure, lost replicas or Keeper, or a `502`/`503`/`504`/`429`/`408` from a proxy. `Retry-After: 5`. `READONLY` lands here on `/v1/ops/query` and write pipes, even from a permanent `readonly=1` profile — only a read sent under `readonly=2` reads it as the `502` above |
| 500 (`/v1/query`, pipes) / 502 (`/v1/ops/query`) | `clickhouse.unknown` | `true` | A failure with no verdict: no exception code and no recognizable transport error. Logged at `WARN` when the answer carried no exception code |

A [pipe that writes](/pipes#pipes-that-write) answers with the same status and `code`, but always `retryable: false` and with no `Retry-After`: the statement may have run, so a retry could run it twice.

On `/v1/query`, when the role sets `max_execution_time`, ClickHouse enforces it and reports an overrun as `TIMEOUT_EXCEEDED`, answered `400 clickhouse.limit_exceeded`; WaveHouse then waits two seconds past the cap before giving up itself, and that give-up — like a wait for a pooled connection or a dial timeout — is `503 clickhouse.unavailable`. If the tenant's `clickhouse.query_timeout` is shorter than the cap, that timeout is what ClickHouse enforces, and its overrun is answered as for a role with no cap. When the role sets `max_memory_usage`, every `MEMORY_LIMIT_EXCEEDED` is taken as that cap and answered `400`, even one caused by the server's total memory. Without a role cap of that kind, and always on pipes and `/v1/ops/query`, a timeout or memory limit is `503 clickhouse.unavailable`: it can be the server's state as much as the query's ([#620](https://github.com/Wave-RF/WaveHouse/issues/620)). The classes are the ones the ingest worker uses to decide between retrying a batch and dead-lettering it ([ingest pipeline](/ingest-pipeline#when-clickhouse-cannot-take-an-insert)); the lists of exception codes live in `internal/chconn/errclass.go`.

**Why a missing grant is a `403`.** A query path runs as the ClickHouse user in the tenant's settings, not as the caller, so `ACCESS_DENIED` is in one sense WaveHouse's configuration. It is still a verdict on *this statement*: ClickHouse understood it and refused it, the same statement is refused every time, and other statements from the same caller succeed. That is a `403`, and it matters most on `/v1/ops/query`, where the admin wrote the statement — a `CREATE USER` through a user without the grant is the admin asking for something this deployment does not allow. A `5xx` would tell clients and monitors that ClickHouse is down and invite retries of a request that can never pass. Denials that refuse every query, not one statement — the credentials, the user, the database — are the operator's to fix, so they are `502 clickhouse.misconfigured`, still not retryable.

## Endpoints

### `GET /livez` — Liveness Probe

> Canonical name (current Kubernetes convention — the kube-apiserver split that replaced the older conflated `/healthz`). Also served at **`/healthz`** (a permanent alias — the most widely-recognized name) and **`/health`** (a deprecated alias, still served in 0.2.1 and to be removed in a later release, [#818](https://github.com/Wave-RF/WaveHouse/issues/818)).

Returns `200 OK` once the gateway has discovered ClickHouse table schemas at least once. Returns `503 Service Unavailable` with a diagnostic body while the boot-time schema discovery retry loop is still running (ClickHouse unreachable, target database missing, etc.). No authentication required.

**Response (ready):**

```json
{"status": "ok"}
```

**Response (boot-degraded):**

```json
{
  "status": "degraded",
  "error": "schema discovery: dial tcp 127.0.0.1:9000: connect: connection refused"
}
```

Status code: `503 Service Unavailable`

The boot-degraded response lets an operator `curl /livez` to learn why the gateway isn't ready to serve traffic yet, instead of grepping a restart-loop log. The binary is bound on `:8080` and serves diagnostics, but is not yet accepting ingest/query traffic. Schema discovery retries with jittered exponential backoff (each wait a random time below a bound that doubles from 2s to 60s); once a Refresh succeeds, `/livez` flips to `200` and stays there for the rest of the process lifetime — transient ClickHouse blips after that point are reflected in `/readyz`, not `/livez`.

Over a [nested settings directory](/deployment#the-nested-settings-directory) the probe reads every tenant together: `/livez` is `503` while **no** tenant has completed a first discovery — the diagnostic names the tenant whose attempt it reports (`schema discovery: tenant acme: …`), and reads `schema discovery: no tenant has completed a first discovery yet` before any attempt, when the directory serves no tenant, and once the tenant it named stops being served — and `200` from the first tenant's success on, for the rest of the process lifetime. A tenant whose ClickHouse is unreachable after that is a log line and the `wavehouse_schema_refresh_failures_total{tenant}` counter, never a probe failure. A tenant that has not completed its own first discovery answers `503` (`schema not loaded yet`) on its schema-aware routes until it does; one whose ClickHouse goes down after that answers query errors, as a single-tenant server does.

---

### `GET /readyz` — Readiness Probe

> Canonical name (current Kubernetes convention). Also served at **`/ready`** — a deprecated alias, still served in 0.2.1 and to be removed in a later release ([#818](https://github.com/Wave-RF/WaveHouse/issues/818)).

Returns `200 OK` if the process is fully booted (schema discovery complete) and every backend it cannot do its job without is currently answering. Returns `503 Service Unavailable` otherwise, with `error` listing each check that failed, each starting with its name (`clickhouse: …`, `mq: …`) on a new line; the `clickhouse` failure continues over one line per pool that did not answer. No authentication required. Each check has 5 seconds to answer, and one that has not answered by then fails with a timeout error; a check keeps running if the probe client disconnects first, so its outcome is still recorded. The checks, every one run on every call once the process has booted (while schema discovery is still failing, `/readyz` answers `503` with its diagnostic and runs none):

- `clickhouse` — pings every open ClickHouse pool at once and passes at the first one that answers, so over a [nested settings directory](/deployment#the-nested-settings-directory) a tenant whose ClickHouse does not answer does not make the process unready; the failure names every pool that did not answer (one per line) when none does — including when no pool is open at all, a directory serving no tenant.
- `mq` — under [`mq.backend: nats`](/deployment#external-nats): fails while the connection to the cluster is down (the client reconnects by itself; this is the gap in between, or a cluster that is gone for good) and while the topology failed its last check (the same two states as the `wavehouse_mq_connected` and `wavehouse_mq_topology_ok` gauges). Under `coord.backend: nats` the lease bucket rides this connection and is part of that check, so it is covered here. The embedded queue is in-process and has no check.

The shared cache and the dedupe stores are deliberately not checks: a tripped cache breaker bypasses the cache and queries fall back to ClickHouse, and a dedupe store that is not answering holds back the records waiting on its dedupe shard ([A shared dedupe table on DynamoDB](/deployment#a-shared-dedupe-table-on-dynamodb)) while ingest requests are still accepted for as long as the dedupe stage has room (a full stage answers a record that carries a dedupe id with `503` and `Retry-After: 30`) and every other route carries on, so the process can still do its job.

Each call records the outcome of every check it runs, the boot diagnostic as `boot` among them, in the `wavehouse_readiness_check_ok{check}` gauge, and a check that starts failing or recovers is logged once ([Deployment → Health Checks](/deployment#health-checks)). Of two concurrent calls, the one that started later wins: an outcome older than the one already recorded is dropped.

**Response (ready):**

```json
{"status": "ready"}
```

**Response (not ready):**

```json
{"status": "not ready", "error": "clickhouse: localhost:9000 database acme user default: dial tcp 127.0.0.1:9000: connect: connection refused\nlocalhost:9001 database globex user default: dial tcp 127.0.0.1:9001: connect: connection refused\nmq: message queue unavailable: not connected to nats"}
```

Status code: `503 Service Unavailable`

### Liveness vs readiness — behavior matrix

`/livez` is **sticky**: after the first successful schema discovery it stays `200` for the rest of the process lifetime, even if ClickHouse later becomes unreachable — liveness asks "is the process alive and past boot," not "is its backend up right now." `/readyz` stays **conditional**: it runs its checks on every call and drops back to `503` whenever ClickHouse — or the external queue — is unreachable.

| State                      | `/livez` | `/readyz` |
|----------------------------|:--------:|:---------:|
| Booting, ClickHouse down   | 503      | 503       |
| ClickHouse up after retry  | 200      | 200       |
| Post-boot, ClickHouse dies | 200 ★    | 503       |
| Post-boot, ClickHouse back | 200      | 200       |

★ Once boot completes, `/livez` no longer tracks ClickHouse state — a runtime ClickHouse outage, like a queue disconnect, surfaces in `/readyz` only. This is what keeps a Kubernetes `livenessProbe` from restart-looping the pod during a transient backend blip (see [Deployment → Boot-time degraded mode](/deployment#boot-time-degraded-mode)). Over a nested directory the rows hold per process rather than per tenant: "ClickHouse up" means at least one tenant's pool answers, and "discovery complete" means one tenant's has.

---

### `GET /v1/health` — Liveness ping (public, content-free)

Returns **`200 OK` with an empty body** once the gateway is past boot, or **`503 Service Unavailable`** (also empty) while boot-time schema discovery is still failing. Like every `/v1` route outside `/v1/ops/*` it [resolves a tenant](/deployment#multi-tenant-deployments) first, so a malformed or unknown `X-Tenant-ID` answers `400`/`404` before the probe runs, and — over a [nested settings directory](/deployment#the-nested-settings-directory) — a tenant whose settings folder was rejected answers a `503` that carries the usual JSON error body rather than this route's empty one, as does a request carrying a token, with no valid operator key, while that tenant's [JWKS has not been fetched yet](#authentication) (`Retry-After: 30`; the SDKs send their token on this ping too). No authentication required and no response body — the caller only branches on the status code, so there's nothing to JSON-encode or cache per request. Resolving the tenant makes the ping an unauthenticated answer to whether a tenant is served, deliberately: every tenant route gives an unknown tenant the same `404` before authenticating, since authenticating takes that tenant's own verifier, so the ping reveals nothing the others don't. It also answers a served tenant's ping from that tenant's own CORS list, where a tenant-exempt route answers from tenant `0`'s, which a nested directory need not have.

This is what the SDKs' health calls (`wh.sys.health()`, Go's `Health`) use, and the endpoint to use when choosing among multiple servers in a distributed setup. It mirrors `/livez` under the hood but is intentionally a `/v1` API route rather than a Kubernetes probe path: an operator may filter the bare probe paths (`/livez`, `/readyz`, `/healthz`) out at the reverse proxy since they're internal probes, so the SDKs rely on `/v1/health`, which is documented public API surface meant to stay reachable. It does **not** ping ClickHouse — readiness-based load balancing is the proxy/LB's job (via `/readyz`), not the client's.

---

### `GET /version` — Build Info

Returns the build metadata embedded in the running binary — `version`, `git_commit`, and `build_time`, plus the `go_version` read from the runtime. No authentication required: these are the same values logged at startup, so the endpoint discloses nothing the logs don't already. Useful for confirming exactly which build is deployed when troubleshooting.

**Response:**

```json
{
  "version": "1.2.3",
  "git_commit": "a1b2c3d",
  "build_time": "2026-06-02T12:00:00Z",
  "go_version": "go1.27.5"
}
```

Where those values come from depends on how the binary was built:

| Build | `version` | `git_commit` / `build_time` |
| --- | --- | --- |
| Release artifact or container image | The tag **without** its leading `v` — GoReleaser injects `{{ .Version }}`, so `v1.2.3` reports `1.2.3` | Injected |
| `make build` | Whatever `git describe` returns, which **keeps** the `v` (e.g. `v1.2.3-4-gdeadbee`, or a bare short SHA before the first tag) | Injected |
| `go build` inside a checkout | The module pseudo-version Go derives from the commit (e.g. `0.0.0-20260815021004-1064a4fe6a59`) | Read from the VCS stamps Go embeds |
| `go install …/cmd/wavehouse@vX.Y.Z` | The module version, so the released tag without its leading `v` | `"unknown"` — a module-cache build carries no VCS stamps |

`go install` passes no `-ldflags`, so without the build-info fallback a perfectly good tagged install would report itself as `"dev"`. Ldflags always win when present.

---

### A process without the `api` role — the ops listener

A process whose [`roles`](/configuration#process-roles) leave out `api` (an ingest worker, possible with [`mq.backend: nats`](/deployment#external-nats)) serves only these routes on `server.port`:

| Route | Notes |
| ----- | ----- |
| `GET /livez` (and `/healthz`, `/health`) | `200` once booted. It does not wait for schema discovery, which only the API runs. |
| `GET /readyz` (and `/ready`) | The `mq` check (a process without `api` always runs `mq.backend: nats`), plus the `clickhouse` check in a process running `ingest`, as above. |
| `GET /version` | As above. |
| The metrics path | When `prometheus.port` is `0`. |
| `POST /v1/ops/settings/reload` | As [below](#post-v1opssettingsreload--reload-settings-directory), but it accepts only the [operator key](#authentication): no token verifier runs without the `api` role, so an admin token is `401`. |

Every other route answers `404`, including every tenant route. Under `/v1/ops`, the operator-key check comes first, so a request there gets `403` without a credential, and `401` for a bearer token.

---

### `POST /v1/ingest?table={table}` — Ingest Data

Validates a body of records against the ClickHouse schema for `{table}` and publishes each accepted one to the message queue. Returns immediately — ClickHouse insertion happens asynchronously via the batch consumer. A single-object body answers `{"ok":true}`; every other body answers the [batch summary](#batch-ingest). With [deduplication](/settings-directory#deduplication) on, `ok` means the queue accepted the record: the dedupe stage, ahead of the ingest queue, for a record that carries a dedupe id. Its id is checked against the dedupe store asynchronously, and a record that turns out to be a duplicate is dropped: the response does not report the outcome of the check.

**The body goes to ClickHouse's own parser as-is.** WaveHouse never decodes a record: validation, type coercion, `DEFAULT` substitution and timestamp parsing are ClickHouse's own, running in-process via [chtypes](/deployment#chtypes-artifacts) (`internal/typelayer`) — the same parser a real `INSERT` runs on the ClickHouse release its line's artifact is built from, under the settings WaveHouse pins. A refusal therefore carries ClickHouse's own message (less what it quotes of the table's definition, below) and its numeric error number as `exception_code` rather than a WaveHouse-authored sentence, and there is no separate coercion table to keep in sync with the server. The body is read as a ClickHouse `INSERT` reads it, with no error recovery: the first record ClickHouse cannot read refuses the **whole request**, a `400` with `code: "clickhouse.rejected"`, the `exception_code`, and the message led by the record's 1-based position (`record 2: Cannot parse …`), and nothing in the body is published, the records before it included. ClickHouse's message is cut in the middle past 1 KiB, with the number of bytes left out in the gap (`… [31740 bytes not shown] …`): some quote the record and what follows it. The TypeScript SDK reports it with `error.code` `clickhouse.rejected` and the number in `error.details.exception_code`; the Go SDK's `APIError` has the `Code` and the message, and no field for the number in v0.2.0 (the next release adds one). Answers per record remain for what WaveHouse itself decides once the body parses: the role's insert [`check`](/access-control#insert-checks) clauses and the dedupe id. Per-record answers for type errors may return through an upstream chtypes feature ([Wave-RF/chtypes#497](https://github.com/Wave-RF/chtypes/issues/497)).

**`Content-Type` is required and authoritative**: it declares the format and the bytes never override it.

| `Content-Type` | Body |
| --- | --- |
| `application/json` | one flat object, **or** a top-level array of them |
| `application/x-ndjson`, `application/ndjson`, `application/jsonl`, `application/jsonlines` | one object per line; always a batch |
| `text/csv`, `text/tab-separated-values` | positional, with ClickHouse's own header auto-detection — see [Positional formats](#positional-formats-csv--tsv) |
| `text/csv; header=absent`, `text/tab-separated-values; header=absent` | strictly positional, no header detection |
| `text/csv; header=present`, `text/tab-separated-values; header=present` | a header line naming the columns, in any order — see [Header formats](#header-formats-headerpresent) |
| anything else, or none | `415`, listing the accepted types |

The two JSON families are one format to ClickHouse; the declaration decides only how the body frames its records. The single thing the body still chooses is *arity within `application/json`*: the first non-whitespace byte picks an array (`[`) or a single object. It is found the way ClickHouse's JSON reader starts a body: past a UTF-8 byte order mark at the very start, with form feed and vertical tab counted as whitespace. Under a single-object body only the first object is answered — concatenated objects after it are parsed but neither published nor reported, a `200` for one record (a malformed one still refuses the request); declare NDJSON for anything line-framed ([#561](https://github.com/Wave-RF/WaveHouse/issues/561)). The reverse works too: a JSON array declared `application/x-ndjson` is read as the same array, with every element answered, and one bad element refuses it as it would under `application/json`.

:::note[What counts as a valid declaration]
The header is parsed with Go's `mime.ParseMediaType` (RFC 9110 §8.3) and the **media type** decides the format, so no malformed *parameter* costs the request — `application/json; charset`, `application/json;;`, a value left mid-quote, a name repeated with different values all read as `application/json`. The one parameter that also decides a format is `header`, on `text/csv` and `text/tab-separated-values` only: `present` selects the header format, `absent` the strictly positional one, no `header` at all ClickHouse's default reading, and any other value is a `415`. A line whose parameters did not parse and that mentions `header` is a `415` as well, because guessing at it could ingest a declared header line as data or drop a data row as a header. Two more things are refused. A malformed parameter on a line that **also contains a comma** is a `415`, because the comma may be a second declaration joined on and the error cannot tell that from a comma inside data ([#563](https://github.com/Wave-RF/WaveHouse/issues/563)) — so `application/json; profile="a,b"` is fine and `application/json; profile="a,b"; charset` is not. And `Content-Type` is a **singleton** field (§5.3 forbids repeating it), so repeated header *lines* are accepted only when they agree, while a comma-joined value is refused outright: §8.3 warns that picking a member of the resulting pseudo-list is itself an interoperability and security hazard.

The 415 body quotes what you declared, bounded: at most **four distinct** header lines, each capped at 128 bytes and marked `…(truncated)` when cut, then `"…and N more"` counting every line not quoted, duplicates included. When declarations conflict, the one that actually disagreed is always quoted.
:::

The inbound request body is capped at 16 MiB and the `413` is decided before any record is processed, so nothing is published. The cap applies to every body shape — the whole body is read before it is parsed, so a line-framed batch is bounded exactly as a JSON array is. Split a larger upload across several requests, and set your own outer limit at the [reverse proxy](/reverse-proxy#request-body-size-limits). The `{table}` query parameter must name a table WaveHouse has discovered in ClickHouse; schemas refresh periodically.

:::note[Insert-only]
The ingest pipeline accepts only inserts. All other mutations — `DELETE`, `UPDATE`, `TRUNCATE`, `DROP`, `ALTER`, `REPLACE`, etc. — must be issued through [`POST /v1/ops/query`](#post-v1opsquery--query-clickhouse), which is restricted to the admin role (`admin_role`, the same gate as the rest of `/v1/ops/*`), or through an operator-authored [pipe that writes](/pipes#pipes-that-write): an operator authors its statement in `pipes.json`, and the roles in its `allowed_roles` run it with parameter values only.

The policy engine authorizes mutations by inspecting the columns being written. That works for inserts but not for predicate-driven mutations like `DELETE … WHERE` — there's no way to prove the predicate matches only rows the caller is allowed to touch. Routing those statements through the admin-gated raw-SQL surface, or through a pipe whose predicate the operator wrote, keeps the policy contract honest.
:::

**What ClickHouse decides, and what WaveHouse decides.** Everything about a *value* is ClickHouse's:

- A field the role may not write is indistinguishable from one the table does not have: both are code **117**, `Unknown field found while parsing JSONEachRow format: x` (WaveHouse pins `input_format_skip_unknown_fields=0`, so an unknown field is refused where a default 26.8 `INSERT` would silently drop it). So are `MATERIALIZED` and `ALIAS` columns — neither is ever part of a published row. A field name matches its column case-insensitively from ClickHouse 26.5 (`{"PAGE": …}` fills `page` on 26.8 and 26.10); on 26.3 the name must match exactly, else code 117. (An `_eq` [insert check](/access-control#insert-checks) on a column the role may not write is the one exception: it accepts exactly the required value, and the row carries it.) An `EPHEMERAL` column is accepted as input only where the format names its columns (the JSON family and the `…WithNames` formats), the role may write it, a `DEFAULT` column reads it, and no `MATERIALIZED`, `ALIAS` or other `EPHEMERAL` column reads it; its value feeds that `DEFAULT` and is never stored, selected or published. Any other `EPHEMERAL` column is refused like an unknown one (code **117**): ClickHouse computes `MATERIALIZED` columns at insert time from the published row, which never carries the ephemeral value, so accepting it there would drop it silently. A positional CSV or TSV body (no header, or `header=absent`) carries the wire columns only.
- An omitted column takes its `DEFAULT` expression — evaluated by ClickHouse, including a volatile one like `now()` — or the type's default where none is declared (`NULL` on a `Nullable` column), exactly as an `INSERT` naming fewer columns does. An explicit `null` does the same on a non-`Nullable` column (WaveHouse pins `input_format_null_as_default`); on a `Nullable` column it stores `NULL`.
- A coercion ClickHouse would make it makes here (a numeric string into an `Int*`, JSON `true` into an `Int*` as `1`, an out-of-range integer wrapping; a quoted `"true"` into a `Bool` it refuses, code 467); anything it would refuse refuses the request synchronously with its real code, rather than surfacing later in the DLQ. A table `CHECK` constraint refuses the body too (code 469) where chtypes models the table's definition, which the table then compiles from, and so does an engine's insert check (a `CollapsingMergeTree` row whose sign is not 1 or -1, code 117); a table it does not model, such as a `SharedMergeTree` table, is the exception at the end of this item. Such a message carries no text of the definition. ClickHouse's message is returned only for a code its reader raises for the record's own bytes (the `400` row below lists them), and a `CHECK` violation reads `` Constraint `c` is violated at row 2. `` (`` … is violated. `` when the expression came out `NULL`), without the table and its database, the constraint's expression or the row's values (a column the role may not write among them). A refusal of any other code keeps its code and record but withholds the message, whatever raised it, since a code the reader does not raise is how a `DEFAULT`, key, partition, TTL or `CHECK` expression refuses a record, and that message can quote the definition anywhere, the value a conversion failed on and every `DEFAULT` of the table included: `ClickHouse's message is withheld, since it can quote the table's definition`. So does a reader code raised while such an expression was evaluated. A kept message names no string the column's type declares (an `Enum`'s labels, a `Tuple`'s element names, a `Variant`'s members): a message quoting the type whole is withheld, and the labels ClickHouse suggests for a near-miss `Enum` value are dropped. It can give a number from the type of the column the record wrote, such as how many digits its `Decimal` takes, a column the role may write; a message that names a type with its parameters (`FixedString(2)`) is withheld. The server's log line for the refusal (`ingest body refused by the parser`) names the tenant, the table, the record and the `exception_code`, never the message, which can quote the record: the cause of a withheld refusal is found by running the record's `INSERT` against ClickHouse. An engine's insert check is returned without the value it read, which for a column the role may not write is its `DEFAULT`: `Incorrect data: Sign must be 1 or -1.` for a `CollapsingMergeTree`, `Incorrect data: is_deleted must be 1 or 0.` for a `ReplacingMergeTree` ([#976](https://github.com/Wave-RF/WaveHouse/issues/976)). The exception is a table whose definition chtypes does not model (such as an engine it lacks, `SharedMergeTree` among them, or a `CHECK` that reads a dictionary; [the list](/deployment#chtypes-artifacts)), or whose definition holds a value the server masks, which compiles from its columns instead: there a record that violates a `CHECK` is accepted with a `200` (and streamed to every subscriber whose role's `filter` admits it), then refused at the worker's `INSERT` (code 469) and parked on the DLQ, or, with [`dlq.enabled`](/settings-directory#dead-letter-queue) off for the table, delivered to the worker again and again ([#727](https://github.com/Wave-RF/WaveHouse/issues/727)). So can a record on a server running another patch of the line than its artifact, whose `INSERT` may refuse what ingest accepted ([Deployment → chtypes artifacts](/deployment#chtypes-artifacts)). `Nullable()` and `LowCardinality()` wrappers are transparent.

WaveHouse decides only policy: whether the role may insert at all, and whether the record satisfies the role's [`check` clauses](/access-control#insert-checks) — evaluated by the same compiled-filter engine as row-level security, in the same parse that validates the record and against the row ClickHouse produced, so a check sees stored values rather than the payload's spelling. A body with a record ClickHouse refuses is refused before any check result is reported; once the body parses, a record failing a check gets its own `403` while the others are published. A body or record chtypes did not answer for — as opposed to accepting or refusing it — is **declined** (`422`), which is not a verdict on the data.

**Error responses.** Rows marked **per-record** are reported in `results` on a batch body (the request itself stays `200`) and become the response status on a single-object body; every other row fails the whole request.

| Status | Body | Cause |
| ------ | ---- | ----- |
| 400 | `{"error":"record <N>: <ClickHouse message>","code":"clickhouse.rejected","exception_code":<code>}` | ClickHouse's parser refused the body, as its `INSERT` refuses one: the first record it cannot read (`N`, 1-based, a header line not counted) fails the **whole request**, and nothing is published, the records before it included. `exception_code` and the message are ClickHouse's own (less what the message quotes of the table's definition, above). `117` is an unknown field in a name-addressed format — which includes a column the role may not write and any `MATERIALIZED`/`ALIAS` column — too many fields on a positional CSV line (on a TSV line, `27`), a header naming a column twice, a JSON value it cannot read (a bare `None` or a single-quoted string) or a value a `JSON` column cannot read, or a TSV body whose first line ends in a carriage return; a `117` of any other shape has its message withheld; `27`/`26` are input it cannot parse, and `32`/`33` a body that ends mid-record; other codes are type-specific (`41` a `DateTime`/`DateTime64`, `38` a `Date`, `69` a `Decimal` with too many digits, `72` a number it cannot read — no digits, or a negative into a `UInt*`, `376` a `UUID`, `467` a `Bool`, `691` an unknown `Enum` element, without the labels ClickHouse suggests for a near miss, which are the definition's, `675` an `IPv4`, `676` an `IPv6`, `130` an `Array` value that is not one, `25` a string escape it cannot read, such as a lone UTF-16 surrogate `\ud800`, `563` a `Map` it cannot read from CSV or TSV, `632` text after a `DateTime` value in CSV or TSV, `407` a `DateTime64` out of its range, such as year 9999 at nanosecond scale, `190` a `Nested` group whose arrays differ in length, naming two columns the record may write; one naming a sibling it may not, which takes its own `DEFAULT` or `MATERIALIZED` value, is withheld, as is a `190` of another shape, since a definition's array function over unequal constant arrays raises it with no marker). A refusal of any other code has its message withheld (above), among them `131`, a value too long for its `FixedString`, and `36`, which the reader raises only for an `AggregateFunction` state with trailing bytes. An unterminated JSON array, or anything but whitespace after its closing `]`, is code 27 with no `record N:` prefix. An empty element (`[,…]`, `[…,,…]`, `[{…},]`) is code 27 named as the record it stands in for (`[{…},]` is `record 2`). An array cut inside a value gets that value's code (26 for a string). An out-of-range integer is not refused: it wraps (above). Per-record answers for these may return through [Wave-RF/chtypes#497](https://github.com/Wave-RF/chtypes/issues/497) |
| 400 | `{"error":"Unknown field found in format header: 'x' at position 1 …","code":"clickhouse.rejected","exception_code":117}` | A `header=present` body whose header names a column the table — or the role's writable set — does not have, or names one twice. ClickHouse refuses the body before reading any record, so the whole request fails and nothing is published |
| 400 | `{"error":"missing table"}` | No `table` query parameter. Checked before the body is read |
| 400 | `{"error":"invalid request body"}` | The body could not be read at all — a malformed transfer encoding, or a truncated upload (a body cut off *in transit*). A body that arrived complete but ends mid-value is not this error: it is ClickHouse's refusal above (code 26, 27, 32 or 33) |
| 400 | `{"error":"empty body"}` (declared variants: `empty ndjson body`, `empty csv body`, `empty tsv body`, `empty csvwithnames body`, `empty tsvwithnames body`) | The body holds no bytes, or only whitespace. A `header=present` body holding only its header line is a valid record-less batch (`200`, `total: 0`). ClickHouse's JSON reader takes a `;` as the end of the data, so a JSON body holding nothing else is empty too where a single object was expected, and a record-less batch in NDJSON |
| 400 | `{"error":"missing dedupe id field \"event_id\""}` | **Per-record.** The record sent no dedupe id: it left `id_field` out, sent `null` or an empty unquoted CSV field, or sent an empty string to a `String` or `FixedString` column, or its role may not write `id_field`. With `dedupe.require_id: true` every such record is refused. With `require_id: false` (the default) it is published un-deduped, with one exception: unless it sent an empty string, it is still refused where `id_field` is a plain column (not a computed or `EPHEMERAL` one) that neither holds `NULL` nor has a `DEFAULT`, since that column could only store its type's zero. Either way it is logged at `WARN` and counted by `wavehouse_ingest_dedupe_missing_id_total`. See [`dedupe.id_field`](/settings-directory#deduplication) |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid/expired token was supplied and denied (the gate surfaces the token reason rather than silently falling back to `default_role`) |
| 403 | `{"error":"forbidden"}` (empty-role variant: `forbidden: request has no role and no public default_role is configured`) | The resolved role lacks `insert` on the table — checked once, before any record |
| 403 | `{"error":"insert permissions were not resolved for this request"}` | The grant that resolved for the request is not an insert grant (an internal wiring fault, logged at `ERROR`). It is true for every record or none, so it fails the whole request — including an empty array, which answers `403` rather than `200` |
| 403 | `{"error":"check failed for column \"x\""}` (several: `check failed for columns "x", "y"`) | **Per-record.** The row does not satisfy the role's insert [`check`](/access-control#insert-checks). The filter is AND-joined over every checked column, so with more than one it names the set that was tested rather than guessing an attribution |
| 403 | `{"error":"policy check references column \"x\", which table \"t\" does not have"}` (also `… which is materialized and cannot be inserted`, the same for `alias`, and `… which is ephemeral and is never stored`) | **Per-record.** A **policy misconfiguration**, not a bad request: the role's `check` names a column the table lacks, one ClickHouse computes, or an `EPHEMERAL` one. None can be enforced, so the check would have passed silently while enforcing nothing. It fires on every insert by that role until the policy or the table is corrected, and names every offending column. `wavehouse validate` cannot catch it — it never sees the ClickHouse schema |
| 400 | `{"error":"\"rollup\" is a view, which takes no records: write to the table it reads from, \"events\""}`, or `{"error":"\"all\" is a table of the engine Merge, into which ClickHouse takes no INSERT: write to the table that holds the rows"}` | The table named is a [view](/deployment#clickhouse-schema) of any kind. The table to write to is named where a materialized view reads from exactly one in the same database, which has an engine of the `MergeTree` or `Log` family, `Memory` or `Null` and which the role may write to. Where none is named, `SHOW CREATE TABLE` shows what the view reads from. A table of the engine `Merge`, `Dictionary` or `GenerateRandom`, into which ClickHouse takes no `INSERT`, is refused too |
| 404 | `{"error":"unknown table: ..."}` | Table not found in the tenant's discovered schema |
| 413 | `{"error":"request body exceeded 16777216 bytes"}` | Request body over the 16 MiB cap |
| 413 | `{"error":"the record is too large: it takes N bytes in the message queue, more than the queue takes"}` | **Per-record.** The record does not fit in one message: the NATS server's `max_payload`, 1 MiB by default, or the smallest `max_msg_size` of the ingest streams, less 2 KiB for the message's headers, with a dedupe id or without. It is not stored, and a retry gets the same answer: send less in one record, or raise the limit under `mq.backend: nats`. Raising it above 8 MiB doesn't make every larger record storable: in some tables a body with a record that is one very long array of short values is refused as a whole (`422`, `call-memory-budget`) |
| 415 | `{"error":"no Content-Type: ingest requires one of application/json, application/x-ndjson, application/ndjson, application/jsonl, application/jsonlines, text/csv, text/csv; header=present, text/csv; header=absent, text/tab-separated-values, text/tab-separated-values; header=present, text/tab-separated-values; header=absent"}` (declared variant: `Content-Type "text/plain": ingest requires one of …`; conflicting variant: `conflicting Content-Type declarations "application/json", "application/x-ndjson": ingest reads one format per request, and requires one of …`) | No `Content-Type`, an unsupported or unparseable one, a `header` value other than `present`/`absent`, a comma-bearing value that does not parse as a single media type, or repeated lines that disagree. Checked before the body is read |
| 499 | `{"error":"client closed request"}` | The client went away (disconnected, timed out on its side, or was stopped) while the queue was being called, which is likely why the call failed. Nobody reads this response, but it is how the request is recorded: as a `4xx`, logged at `DEBUG`, with its record counted as `canceled`, rather than as an engine failure. A publish cut short this way may have stored the event, as for the `500` below. A publish the queue refused as full stays the `503` below even then, with its record counted as `canceled`. A client that goes away while its body waits for a parse slot, or between two of its parse windows, gets this `499` too, before anything is published: the request is counted in `wavehouse_ingest_refusals_total{reason="canceled"}`, none of its records is, and it is not logged |
| 422 | `{"error":"validation engine declined: <message>"}` | chtypes could not answer for the body, which is no verdict on the data: a record omits a column whose `DEFAULT` only the server can compute, or the table has such a `MATERIALIZED` column, in which case every body is declined until the table changes ([known limitations](/deployment#chtypes-artifacts)). It is also the answer to a CSV or TSV body whose [header](#header-formats-headerpresent) WaveHouse does not take, and the message then says what about it. The message is chtypes' reason, the column when the body could supply it, and the record at which validation stopped, or `for the body as a whole`: `reason non-reproducible-expression, column "sid", at record 3`. It never quotes the expression. `non-reproducible-expression` and `server-dependent-function` mean such a column; `admission-time-budget` and `admission-memory-budget` an expression that takes too much time or memory. The whole request fails and nothing is published; an unchanged retry gets the same answer. Logged at `WARN`, at most once a minute per tenant and table |
| 422 | `{"error":"ingest validation took longer than the time limit (60s), set by ingest.parse_timeout"}` | Validating the body ran past the tenant's time limit — its [`ingest.parse_timeout`](/settings-directory#ingest), else the boot config's [`ingest.parse_timeout`](/configuration#ingest-validation), `1m` by default — counted while the body is being parsed, not while it waits for a parse slot (that is the `503` below). The body is parsed in windows of up to 4,096 records, 20,480 values (records times the table's columns) and 4 MiB, and the limit is checked between them, so the parse stops at the next window: a window already running finishes, since the chtypes library builds published so far decline a cancellable call as unsupported (`option-not-implemented`), and a body read in one window is never stopped. The whole request fails and nothing is published. It carries no `Retry-After`. The limit is elapsed time, so an unchanged retry can pass when the machine is less busy, but nothing says when: send the records in smaller bodies or raise the tenant's limit. Logged at `WARN`, at most once a minute per tenant and table |
| 422 | `{"error":"validation engine declined: the insert check for column \"x\" could not be evaluated"}` | **Per-record.** The role's insert `check` could not be evaluated for the record: its claim is text the column cannot read, such as `abc` on a `Float64`, or it reads a column the record left to a `DEFAULT` that draws a value (`generateUUIDv4()`, `rand()`), or a column whose `DEFAULT` only the server can compute, even when the record supplies it, or a column that holds `JSON`, or, on ClickHouse 26.3, the record holds an [integer past 64 bits in a `Dynamic` column](/deployment#chtypes-artifacts). The `WARN` line `check clause failed` has the cause, at most once a minute per tenant, table and reason. A record chtypes did not answer for inside a body it otherwise read, or, on ClickHouse 26.8 and 26.10, one that holds a `DateTime64` before the year 1 in UTC ([times at the ends of a type's range](/deployment#chtypes-artifacts)), is declined the same way, with its own reason |
| 422 | `{"error":"validation engine declined: column \"x\" holds a value that would be stored as another one"}` | **Per-record.** WaveHouse has no JSON text for the column's value that ClickHouse reads back as the same one, so it refuses the record rather than store another value. The message can also be `column "x" holds a value whose text ClickHouse did not read back, so the record is not accepted` (`the row` in place of the column when it is not known), `column "x" holds a value that would be stored as another type` (mostly a CSV or TSV field that ClickHouse reads as one type in the client's record and would store as another), `column "x" holds an object key with a control character or half a surrogate pair, which cannot be passed on as text`, or `column "x" holds an object key with a \u escape, which decides the type that the object is stored as`; a column the role may not write is called `a column`. For a record of more than 1,000 KiB it can be `the record is too large to be stored as sent: N bytes, of at most 1024000`. A retry gets the same answer. See [numbers on their way to ClickHouse](/deployment#chtypes-artifacts) |
| 500 | `{"error":"validation failed"}` | The parse itself failed for a reason that is neither the record's fault nor an unavailable tenant or table (the `503` below); nothing was published. The body also carries `"retryable":false` when chtypes refused to run the parse as WaveHouse asked for it, which every retry would meet again. Logged at `ERROR`, at most once a minute per tenant and table |
| 500 | `{"error":"this role's insert permissions cannot be enforced on this table","retryable":false}` | The role's insert permissions cannot be enforced on the table (for example, the role may write no column of it). It persists until the policy or the table changes, so it carries no `Retry-After` and must not be retried; the cause is in the server log |
| 503 | `{"error":"ingest validation is busy"}` | Backpressure: nothing was published, so the retry is safe. Either every one of the process's ingest parse slots (one per processor, at most eight) stayed in use for the 100 ms a request waits for one (`Retry-After: 1`), or the body needs more than one parse window and as many of those as there are slots stayed in progress for 100 ms (`Retry-After: 5`, since each takes seconds), or such a body, once started, waited for its slots as long as the tenant's time limit in all (`Retry-After: 5`). A slot is held for one window at a time, so small bodies are served while long ones are read |
| 503 | `{"error":"schema not loaded yet"}` | The tenant's first schema discovery has not succeeded yet (its ClickHouse unreachable, or [no pool for it](/settings-directory#clickhouse)), so whether the table exists is not known; `Retry-After: 5`. Decided before the body is read |
| 500 | `{"error":"publish failed"}` | Message queue error whose outcome is unknown, other than a full queue or an unreachable broker (below): the event may have been stored, so a retry can store it a second time. With dedupe on, the repeat of a record that carries a dedupe id is dropped as a duplicate while the dedupe store still remembers the id ([`dedupe.retention`](/settings-directory#deduplication)). |
| 503 | `{"error":"service unavailable"}` | The tenant's ingest queue is full (backpressure, for that tenant alone) or not open (see [Message Queue](/settings-directory#message-queue)). Under [`mq.backend: nats`](/deployment#external-nats), the table's partition stream is full, which refuses every table in it, or the tenant's table holds as many unwritten rows as the stream allows one subject. Response includes `Retry-After: 30` header. With dedupe on, a record that carries a dedupe id is published to the dedupe stage ahead of the ingest queue, which is a stream of the tenant's own under the embedded queue, capped at a tenth of its `mq.max_bytes_gb`, and the dedupe stream under `mq.backend: nats`: a full stage under the embedded queue refuses that tenant's records that carry a dedupe id, while its records without one are still queued; a full dedupe stream refuses every tenant's records that carry a dedupe id, and a table that holds as many unchecked records as the stream allows one subject is refused alone. |
| 503 | `{"error":"service unavailable"}` | The message queue could not be reached or did not answer in time (`mq.ErrUnavailable`, a transient broker failure, not a full queue). Only under [`mq.backend: nats`](/deployment#external-nats), including a partition stream the operator deleted; the embedded broker never reports this, and its publish failures are the `500` above. Response includes `Retry-After: 5` header. |
| 503 | `{"error":"ingest validation is unavailable"}` | The type layer cannot judge the table, for a cause that clears by itself, so the answer carries `Retry-After: 5`: the tenant is not bound yet (only for a request racing a reload that stops serving it: before its first completed schema refresh the answer is `schema not loaded yet`, above); the chtypes artifact for its ClickHouse line could not be fetched or opened, which each schema refresh tries again while [autofetch](/deployment#autofetch-the-cache-and-mirrors) is on; or the table was altered, and a schema refresh saw it, while the body was being parsed: nothing of the body is published |
| 503 | `{"error":"ingest validation is unavailable","retryable":false}` | The type layer cannot judge the table until an operator changes something, so the answer carries no `Retry-After` and should not be retried: no chtypes artifact is published for the tenant's ClickHouse line (chtypes supports 26.8 and 26.10) or, with autofetch off, installed; chtypes cannot load the time zone of its server or of its ClickHouse user (see [time zones](/deployment#time-zones)); or the table's schema could not be compiled, holds a column expression with a value the server masks as `'[HIDDEN]'` ([known limitations](/deployment#chtypes-artifacts)), or has time columns in [no one zone that ClickHouse tells](/configuration#settings-of-the-ingest-workers-insert). The body of both answers is generic on purpose: the cause, with zone names and artifact search paths, goes to the server log only. Only that tenant (or, for a table that cannot be served, only that table) is refused, and every other tenant keeps working. Both are decided before the body is read, except when the table is altered while the body is being parsed, and nothing is published either way. See [Deployment → chtypes artifacts](/deployment#chtypes-artifacts) for how each cause recovers |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while the tenant's JWKS has not been fetched yet; refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

**curl example:**

```bash
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Content-Type: application/json" \
  -d '{"page": "/home", "button": "signup", "score": 42.5}'
# → {"ok":true}
```

#### Timestamp rendering

WaveHouse rewrites timestamps in neither direction. **Inbound**, any spelling ClickHouse's own parser accepts under `date_time_input_format=best_effort` (the setting WaveHouse pins, both at chtypes' ingest parse and on the worker's `INSERT`) is accepted — RFC 3339 with any offset, a zone-less `YYYY-MM-DD[ T]HH:MM:SS[.fff]` read in the column's declared zone else the [zone of WaveHouse's ClickHouse user](/deployment#time-zones), which is the server's unless the user's profile sets another, a Unix-seconds string, a bare integer (ClickHouse 26.8 reads a bare number in a `DateTime64` column as epoch **seconds**, so an epoch-millisecond number clamps to `9999-12-31` — send milliseconds as a quoted string, or as a decimal number of seconds), among the other forms its lenient parser reads. It is ClickHouse's grammar, not a reimplementation of it, so a value a real `INSERT` into this table would accept under the settings WaveHouse pins, on the ClickHouse release its line's artifact is built from (a server on another patch of the line can differ; see [Deployment → chtypes artifacts](/deployment#chtypes-artifacts)), ingest accepts, with the same coercions and the same refusals.

**Outbound**, `DateTime`/`DateTime64` values in the NATS/SSE wire row and in `/v1/query` / `/v1/pipes/{name}` results are the exact bytes ClickHouse's writer produces, as RFC 3339 in UTC, whatever zone the column declares (ClickHouse's `date_time_output_format=iso`): `"2026-06-21T04:00:00.123Z"` for a `DateTime64(3)`, `"2026-06-21T04:00:00Z"` for a `DateTime`, with the fraction at the column's own precision, trailing zeros kept (a `DateTime64(3)` on a whole second is `"…:00.000Z"`; releases before this one trimmed it to `"…:00Z"`). An event published before an upgrade to this spelling, or by an older instance during a rolling deploy, replays from the stream in the spelling it was published in. Every consumer renders from the same stored value the same way, so SSE, `/v1/query` and `/v1/pipes/{name}` agree on spelling for a given row **by construction**, with no WaveHouse rewriting step to keep in sync ([#372](https://github.com/Wave-RF/WaveHouse/issues/372)), and the strings order the same way the instants do. One case is not written as it is: in a zone ahead of UTC or behind it, a `DateTime64` can hold a time that in UTC is before 1900 or after 2299, such as midnight on 1900-01-01 in Kolkata. ClickHouse 26.3 writes such a time as the nearest end, `1900-01-01T00:00:00.000Z` or `2299-12-31T23:59:59.999Z`, and ingest stores what ClickHouse writes; 26.8 and 26.10 write and store it as it is. The raw-SQL proxy `/v1/ops/query` sets the same `date_time_output_format=iso`, so it spells a `DateTime`/`DateTime64` the same way; its other types are returned as ClickHouse renders them under `FORMAT JSON`. `Date`, `Date32` and `Time` columns keep their own form (`"2026-06-21"`) throughout.

**Time zones.** A zone-less timestamp is read in the tenant's own server zone, and so is every `DEFAULT` or computed expression over a zone-less `DateTime` column; a `DEFAULT timezone()` is filled with that zone. Where the profile of WaveHouse's ClickHouse user sets a `session_timezone`, `timezone()` answers that zone, and zone-less timestamps are read in it, except at a path that a `JSON` column declares as a time. Tenants in different zones are each served in their own. See [Deployment → time zones](/deployment#time-zones).

**Row-level security compares instants, not spellings.** A stream row filter on a `DateTime`/`DateTime64` column is compiled and evaluated by the same engine that validates ingest ([internal/typelayer](/access-control#where-each-rule-is-enforced)), so a filter constant matches the stored instant however the payload spelled it. The constant itself takes one of a few spellings: `YYYY-MM-DD hh:mm:ss[.fff]` (a `T` for the space is fine) or `YYYY-MM-DD` for its midnight, both in the column's declared time zone, else in the [zone of WaveHouse's ClickHouse user](/deployment#time-zones), RFC 3339 with a `Z` or an offset, or Unix seconds of nine or ten digits. Any other matches no row, and every row is withheld from that role (reason `filter`). See [JWT claim templating](/access-control#jwt-claim-templating) for the spellings, and for choosing the columns a claim is compared against.

#### Positional formats (CSV / TSV)

`text/csv` and `text/tab-separated-values` are **positional**; `header` is [RFC 4180 §3](https://www.rfc-editor.org/rfc/rfc4180#section-3)'s optional parameter, and WaveHouse maps it onto ClickHouse's own behavior three ways:

| Content-Type | Reading |
| --- | --- |
| `text/csv; header=present` | `CSVWithNames`: a header line is required and columns are addressed by name — see [Header formats](#header-formats-headerpresent) |
| `text/csv; header=absent` | `CSV`, strictly positional: header detection is off (`input_format_csv_detect_header=0`), so every line is a record |
| `text/csv` (no `header` parameter) | ClickHouse's default `CSV`: header auto-detection stays on |

`text/tab-separated-values` maps the same way, with `input_format_tsv_detect_header`. The auto-detection is ClickHouse's own heuristic, not WaveHouse's: send `header=absent` when a data row could spell the column names or you need the first line always read as a record. A leading UTF-8 byte order mark, which Excel and other spreadsheets write, is fine ahead of a `header=present` header. Without the `header` parameter, a mark ahead of a line that names the columns is refused with `422`: send `header=present`. Ahead of a first record it is ClickHouse's to read: it skips the mark ahead of most first columns (`UUID`, dates and times, numbers, `Enum`), but a `String` or `FixedString` first column (inside `Nullable` or `LowCardinality` too, or as the element of an `Array` or the key of a `Map`) keeps it as the start of the first value. A CSV line ends at LF, CRLF or LF CR, a TSV line at LF. In either positional reading (no `header` parameter, or `header=absent`), the fields are the table's **wire columns** — declaration order minus every `MATERIALIZED`, `ALIAS` and `EPHEMERAL` column, and, for a role with column restrictions, minus every column it may not write (an `_eq`-checked column stays) — and a producer must send **every one of them, in that order**. `GET /v1/ops/schema?table={table}` returns the columns in `position` order; drop the three kinds and that is the field order. Only `header=present` can name an `EPHEMERAL` column, and only one that meets the [conditions above](#post-v1ingesttabletable--ingest-data). Without the parameter, a first line that names one is refused, or is a record if its fields fit the wire columns: send `header=present`.

| Body | Outcome |
| --- | --- |
| every field, in order | accepted |
| an empty field (CSV) | that column takes its `DEFAULT` |
| an empty last element of a `Tuple` at the end of a line (CSV) | ClickHouse reads on into the next line for it, in its own `INSERT` too: the request is refused, or the next line's text becomes the element. Send such records as JSON |
| `\N` (TSV) | `NULL` on a `Nullable` column; any other column takes its `DEFAULT` |
| too few fields | the request is refused, code **27** — ClickHouse's own message, e.g. `record 2: Cannot parse input: expected ',' before: …` |
| too many fields | the request is refused, code **117** — `Expected end of line` |
| a header line, no `header` parameter | ClickHouse detects it and **consumes** it as a header: `total` and every `index` count data rows only |
| a header line, `header=absent` | **not a header** — read as a data row, so it fails to parse wherever a column cannot read its own name, with that column type's own code (72 for a `Float64`, for example), and refuses the request as record 1 |
| a blank line | a record, not skipped: a one-column table stores the column's empty value, a wider one refuses it, and with it the request. That includes a blank line at the end of the body (two newlines) |

The messages are ClickHouse's own, where they are not withheld (above), and differ between ClickHouse lines; branch on the `exception_code`. An empty **TSV** field is the empty string, not a default: `\N` is TSV's `NULL`, which a non-`Nullable` column turns into its default, and a `DateTime64` cannot read `""`.

A positional producer cannot self-describe, so a column-order change silently re-assigns values — pin it to the schema and re-check it after any `ALTER`, or send a header with `header=present`.

```bash
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Content-Type: text/csv" \
  --data-binary $'"/home","signup",42.5,\n"/about","nav",3,\n'
# → {"total":2,"succeeded":2,"failed":0,"results":[{"index":1,"ok":true},{"index":2,"ok":true}]}
```

#### Header formats (`header=present`)

`text/csv; header=present` and `text/tab-separated-values; header=present` open with a header line naming the columns, and the fields are addressed by it rather than by position. IANA's `text/tab-separated-values` registration defines no parameters, so `header` on TSV is WaveHouse's mirror of the CSV one.

| Body | Outcome |
| --- | --- |
| a header naming the columns, in any order | the header is **not a record**: `total` and every `index` count data lines only |
| a column the header omits | takes its `DEFAULT`, exactly as an omitted JSON field does — including a check clause's injected value |
| a header name in a different case | matched case-insensitively, as ClickHouse does from 26.5 |
| a header naming a column the table, or the role's writable set, lacks — or a name given twice | the whole request is a `400` with code **117**; nothing is published |
| a name that is not written plainly: in TSV one with a backslash (`\x69d` for `id`), in CSV one with a double quote inside (`"say ""hi"""`), or one with a single quote or a carriage return that is not in double quotes | the whole request is a `422` that quotes the name; nothing is published |
| a bad data row | the request is refused with its code, naming the data row (the header is not record 1); nothing is published |
| only the header line | a valid record-less batch: `200`, `total: 0` |

The rule on plain names holds for a header that ClickHouse detects in a body without a `header` parameter too. So a column whose name has a backslash, a tab or a line end in it cannot be named in a TSV header, nor one with a double quote in a CSV one: send JSON, or a body without a header. Names in double quotes are fine. A header padded with more than 4 KiB of spaces or blank lines is refused with `422` where WaveHouse reads the body in more than one part, and so is a record under it that is read a second time.

```bash
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Content-Type: text/csv; header=present" \
  --data-binary $'button,page\nsignup,/home\nnav,/about\n'
# → {"total":2,"succeeded":2,"failed":0,"results":[{"index":1,"ok":true},{"index":2,"ok":true}]}
```

#### Batch Ingest

A JSON array, an NDJSON body, a CSV body or a TSV body ingests a batch in one request. ClickHouse's parser reads the whole body first, as its `INSERT` does, with no error recovery: **a record it cannot read refuses the whole batch** with a `400`, its code, and the record's position in the message, and nothing in the batch is published. A large body is parsed a window at a time (up to 4,096 records and 4 MiB a window, and no more than 20,480 values, records times the table's columns, so 1,024 records of a 20-column table), each window cut where ClickHouse's own reader said a record starts, so the answer is the one a single parse of the body gives: the same verdicts, a refusal numbered from the body's first record, and every `now()` `DEFAULT` the same instant across the request. Once the body parses, each record is authorized and published independently, so a record that fails a `check` clause or lacks a required dedupe id is reported in `results` without blocking the rest. Per-record answers for type errors may return through [Wave-RF/chtypes#497](https://github.com/Wave-RF/chtypes/issues/497). (The TypeScript SDK's `insert([...])` and the Go SDK's `Insert` use the NDJSON form automatically; every form returns the same response.)

Error recovery is off because it cannot be trusted to keep a verdict per record. ClickHouse's reader recovers from a bad value by resuming at the next line, which can be inside the same record (a quoted or pretty-printed line break) or past the next one (a `UUID` shorter than 36 characters makes its reader take the next 36 bytes with it): records went missing behind an accepted verdict, fragments of a record were published as rows nobody sent, and errors landed on the wrong record. A ClickHouse server inserting the same body with `input_format_allow_errors_ratio` set stores the same wrong rows. Without recovery, those bodies are refused at the bad record.

ClickHouse's JSON reader treats a newline as whitespace, so an NDJSON line cut off mid-value can absorb the line after it, and the record a refusal names counts the pair as one. An explicit empty array (`[]`) is a valid record-less batch (`200`, `total: 0`) for a role whose insert grant resolves; blank lines in an NDJSON body are skipped.

The response counts the body's records (`total`) and those published and rejected, then lists per-record outcomes: each entry mirrors the single-object response (`ok` / `error`) plus its 1-based `index`. `results` is truncated to the first 10,000 entries; the three counts stay authoritative.

```bash
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Content-Type: application/json" \
  -d '[{"page":"/home","button":"signup","score":42.5},{"page":"/about","button":"nav","score":3},{"page":"/pricing","button":"cta","score":7}]'
```

```json
{
  "total": 3,
  "succeeded": 3,
  "failed": 0,
  "results": [
    { "index": 1, "ok": true },
    { "index": 2, "ok": true },
    { "index": 3, "ok": true }
  ]
}
```

With a field the table does not have in the third record (`"referrer":"/home"`), the same request is refused whole and nothing is published:

```json
{
  "error": "record 3: Unknown field found while parsing JSONEachRow format: referrer",
  "code": "clickhouse.rejected",
  "exception_code": 117
}
```

| Field | Meaning |
| ----- | ------- |
| `total` | records in the body, as ClickHouse's reader framed them |
| `succeeded` | records validated and published |
| `failed` | records rejected (a failed `check`, a missing dedupe id, a decline, a record too large for the queue) — see `results` |
| `results` | per-record outcomes, each `{ index, ok\|error }` with `index` the 1-based record position. Truncated to the first 10,000 entries for very large batches (the counts stay authoritative). |

With deduplication on, `succeeded` counts the records the queue accepted: their ids are checked asynchronously, and the duplicates among them are dropped, unreported, as on the single-object path.

A `200` is returned whenever the body parsed and the records were processed — **even if every record failed**, so branch on `failed`/`results`, not the status code. Per-record problems (a failed `check`, a missing dedupe id, a record the engine declined, one too large for the message queue) are reported in `results` and the batch continues. Whole-request conditions abort with a non-`200` instead, and a ClickHouse refusal is one of them:

| Status | Body | Cause |
| ------ | ---- | ----- |
| 400 | `{"error":"empty body"}` (declared variants: `empty ndjson body`, `empty csv body`, `empty tsv body`, `empty csvwithnames body`, `empty tsvwithnames body`) | The body holds no bytes, or only whitespace. A `header=present` body holding only its header line is a valid record-less batch (`200`, `total: 0`). ClickHouse's JSON reader takes a `;` as the end of the data, so a JSON body holding nothing else is empty too where a single object was expected, and a record-less batch in NDJSON |
| 400 | `{"error":"invalid request body"}` | The body could not be read at all — a malformed transfer encoding, or a truncated upload (a body cut off *in transit*). A body that arrived complete but ends mid-value is not this error: it is ClickHouse's refusal below (code 26, 27, 32 or 33) |
| 400 | `{"error":"record <N>: <ClickHouse message>","code":"clickhouse.rejected","exception_code":<code>}` | ClickHouse's parser refused a record (malformed JSON, a non-object array element, a value its column cannot read, an unknown or denied column, a short or long positional line); see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing in the body is published |
| 400 | `{"error":"Unknown field found in format header: 'x' at position 1 …","code":"clickhouse.rejected","exception_code":117}` | A `header=present` body whose header names a column the table — or the role's writable set — does not have, or names one twice; see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing is published |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid/expired token was supplied and denied (same auth gate as the single-object path; surfaces the token reason) |
| 403 | `{"error":"forbidden"}` (empty-role variant: `forbidden: request has no role and no public default_role is configured`) | The resolved role lacks `insert` on the table (checked once, before any record) |
| 403 | `{"error":"insert permissions were not resolved for this request"}` | The grant that resolved for the request is not an insert grant; see the [single-record table](#post-v1ingesttabletable--ingest-data). Fails the whole request, an empty array included |
| 400 | `{"error":"\"rollup\" is a view, which takes no records: write to the table it reads from, \"events\""}`, or `{"error":"\"all\" is a table of the engine Merge, into which ClickHouse takes no INSERT: write to the table that holds the rows"}` | The table named is a [view](/deployment#clickhouse-schema) of any kind. The table to write to is named where a materialized view reads from exactly one in the same database, which has an engine of the `MergeTree` or `Log` family, `Memory` or `Null` and which the role may write to. Where none is named, `SHOW CREATE TABLE` shows what the view reads from. A table of the engine `Merge`, `Dictionary` or `GenerateRandom`, into which ClickHouse takes no `INSERT`, is refused too |
| 404 | `{"error":"unknown table: ..."}` | Table not found in the tenant's discovered schema |
| 413 | `{"error":"request body exceeded 16777216 bytes"}` | Request body over the 16 MiB cap |
| 415 | `{"error":"no Content-Type: ingest requires one of application/json, application/x-ndjson, application/ndjson, application/jsonl, application/jsonlines, text/csv, text/csv; header=present, text/csv; header=absent, text/tab-separated-values, text/tab-separated-values; header=present, text/tab-separated-values; header=absent"}` (declared variant: `Content-Type "text/plain": ingest requires one of …`; conflicting variant: `conflicting Content-Type declarations "application/json", "application/x-ndjson": ingest reads one format per request, and requires one of …`) | No `Content-Type`, an unsupported or unparseable one, a `header` value other than `present`/`absent`, a comma-bearing value that does not parse as a single media type, or repeated lines that disagree. Checked before the body is read |
| 499 | `{"error":"client closed request"}` | The client went away while its body waited for a parse slot or was between parse windows (nothing published, no record counted, the request counted in `wavehouse_ingest_refusals_total{reason="canceled"}`, not logged), or while a publish was in flight, mid-batch. In that second case it is recorded as a `4xx`, logged at `DEBUG`, with the unpublished records of the window it failed in counted as `canceled` (one rejected keeps that result), and the records after that window neither published nor counted; the windows before it were published. After a publish cut short, the records of its window before the failing one were published too, and the failing record may have been, as for the `500` below. A publish the queue refused as full stays the `503` below even then |
| 422 | `{"error":"validation engine declined: <message>"}` | chtypes could not answer for the body; see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing is published |
| 422 | `{"error":"ingest validation took longer than the time limit (60s), set by ingest.parse_timeout"}` | Validating the body ran past the tenant's time limit, checked between parse windows; see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing is published, and nothing says when an unchanged retry would pass |
| 500 | `{"error":"validation failed"}` | The parse itself failed, `"retryable":false` in the body included when every retry would fail the same way; see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing was published |
| 500 | `{"error":"this role's insert permissions cannot be enforced on this table","retryable":false}` | The role's insert permissions cannot be enforced on the table (for example, the role may write no column of it). It persists until the policy or the table changes, so it carries no `Retry-After` and must not be retried; the cause is in the server log |
| 500 | `{"error":"publish failed"}` | Message-queue failure mid-batch, other than a full queue or an unreachable broker (below). The records before the failing one were published and the failing one may have been, so a whole-batch retry sends them again; with dedupe on, the repeats that carry a dedupe id are dropped as duplicates while the dedupe store still remembers their ids ([`dedupe.retention`](/settings-directory#deduplication)). |
| 503 | `{"error":"ingest validation is busy"}` | Every ingest parse slot stayed in use for the 100 ms wait (`Retry-After: 1`), or as many bodies of more than one parse window as may be read at once did, or this one waited for slots as long as its time limit (`Retry-After: 5`); see the [single-record table](#post-v1ingesttabletable--ingest-data). Nothing is published |
| 503 | `{"error":"service unavailable"}` | The tenant's ingest queue, or with dedupe on the dedupe stage for a record that carries a dedupe id, is full (backpressure) or not open, mid-batch; includes `Retry-After: 30`. The single-object table's `503` row [above](#post-v1ingesttabletable--ingest-data) says what each one's limit is. The records before the refused one were published; it and the rest of its window were not |
| 503 | `{"error":"service unavailable"}` | The message queue could not be reached or did not answer in time (`mq.ErrUnavailable`), mid-batch. Only under [`mq.backend: nats`](/deployment#external-nats); the embedded broker never reports this, and its publish failures are the `500` above. Includes `Retry-After: 5` |
| 503 | `{"error":"schema not loaded yet"}` | The tenant's first schema discovery has not succeeded yet; `Retry-After: 5`. Decided before the body is read |
| 503 | `{"error":"ingest validation is unavailable"}` | The type layer cannot judge the table. An outage that clears by itself carries `Retry-After: 5`; one only an operator can end carries `"retryable":false` in the body instead. The [single-record table](#post-v1ingesttabletable--ingest-data) lists the causes of each. Decided once, before the body is read, except when the table is altered while the body is being parsed; either way nothing is published |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while the tenant's JWKS has not been fetched yet; refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

:::caution[At-least-once on retry]
A batch aborted partway — a `503` or `500`, or a `499` for a client that went away mid-batch, after some leading records were already published — re-publishes those leading records when the whole batch is retried. Records are published in order, so what an aborted batch published is the records before the one whose publish failed, and possibly that one. Failures decided before any record is processed are not in this class: a `413`, a `415`, the `400 invalid request body` of an upload cut off in transit, the unterminated-array `400`, the empty-element `400` and every `400 clickhouse.rejected`, a `422` or a `503` of the validation itself (`ingest validation is busy` or `unavailable`) all publish nothing and are safe to retry as-is (once split, for a `413`). Enable deduplication if duplicate suppression matters: the single-object path has the same at-least-once property, and both SDKs resend an ingest call by themselves, after any `5xx` whose body does not say `retryable: false` (a `500 publish failed`, which may have stored the event, included) and after a network error or an attempt timeout, when the first request may have been published ([which calls are resent](/sdk/reference#which-calls-are-resent)).
:::

---

### `POST /v1/ops/query` — Query ClickHouse

Executes a SQL statement directly against ClickHouse. **WaveHouse proxies the SQL string verbatim to ClickHouse's HTTP interface** — any statement ClickHouse accepts works, including arbitrary DDL/DML/SYSTEM verbs and inline FORMAT directives. One statement per request: ClickHouse's HTTP interface refuses multi-statement input (`SELECT 1; TRUNCATE t` is `Code: 62 … Multi-statements are not allowed`, answered `400 clickhouse.rejected`), so send each statement as its own request. Read queries return a JSON array of result rows; mutations/DDL return HTTP 200 with `[]` on success. The proxy does not ask ClickHouse to hold its answer until the statement ends, so a statement that fails after ClickHouse began streaming a large result comes back `200` with ClickHouse's partial output followed by its exception text, which is not valid JSON: treat a body that does not parse as a failure. The request body is capped at 16 MiB. DateTime columns are ISO-8601 formatted via the upstream `date_time_output_format=iso` setting — the same server-side rendering `/v1/query`, pipes and the stream use, so a `DateTime64(3)` whole-second value returns `.000Z` on all of them — and `/` is left unescaped (`output_format_json_escape_forward_slashes=0`, as on those paths) unless the statement's own `SETTINGS` clause says otherwise; other types are returned as ClickHouse renders them under `FORMAT JSON`.

:::note[Inline `FORMAT` overrides the JSON envelope]
ClickHouse's inline `FORMAT` clause (e.g. `SELECT 1 FORMAT CSV` or `… FORMAT Pretty`) takes precedence over the URL-level `default_format=JSON` setting. When the SQL contains an explicit `FORMAT`, the proxy forwards ClickHouse's raw response body (CSV, Pretty, TSV, …) and passes through the upstream `Content-Type` header — `text/csv`, `text/tab-separated-values`, etc. — so consumers see the right MIME type. The "extract the `data` array" behavior only applies when ClickHouse returned the `FORMAT JSON` envelope, which is the default.
:::

:::caution[64 MiB response cap]
The proxy buffers the upstream response in memory before forwarding (no row-streaming yet), so a `SELECT *` from a large table can pin RAM on the API server. To avoid an admin OOMing themselves, responses larger than 64 MiB return 502 with a `clickhouse response exceeded N bytes` error. Narrow the query with `LIMIT`, or use a streaming client outside WaveHouse that talks to ClickHouse directly (the standard escape hatch — the same admin credentials work).
:::

This endpoint **does not cache, does not singleflight, and emits `Cache-Control: no-store`** — every request goes straight to ClickHouse, mutation or read, and downstream HTTP caches are explicitly told not to store the response. Raw SQL is an admin escape hatch with infrequent, ad-hoc traffic, so the cache/singleflight machinery would only add complexity without a real hit-rate win. Use [`POST /v1/query?table={table}`](#post-v1querytabletable--structured-query) or [`GET/POST /v1/pipes/{name}`](#getpost-v1pipesname--execute-named-pipe) for the cached read paths (dashboards, high-QPS clients, etc.) — both go through the query cache ([`cache.backend`](/configuration#backends): in-process, or a Redis shared by every instance) with singleflight coalescing.

:::note[Admin only]
The route is mounted under `/v1/ops/*`, behind the `RequireAdmin` gate: only a caller whose JWT role equals the policy `admin_role` (`"admin"` by default) — or who presents the non-JWT [operator key](#authentication) — may use it. A tokenless request (or a valid token without a role claim) resolves to the `default_role` (not the admin role unless `default_role` is deliberately set to it — a loudly-warned dev-only setting) and is rejected with `403`; a present-but-invalid token — expired, malformed, bad signature — keeps its stashed verification error and fails loud with `401` instead. Raw SQL has no per-statement scope check (a full SQL parser would be needed to authorize predicates), so the role gate is the entire authorization story, shared with the rest of `/v1/ops/*` (see [Admin Endpoints](#admin-endpoints)). The normal surfaces for non-admin callers are `POST /v1/ingest?table={table}` for writes, `POST /v1/query?table={table}` for structured reads, and `GET/POST /v1/pipes/{name}` for pre-defined queries — none of which expose raw SQL.
:::

`/v1/ops/query` is the only surface for ad-hoc non-insert mutations (the ingest pipeline is insert-only; a [pipe that writes](/pipes#pipes-that-write) runs only the statement an operator authored). Granting raw-SQL access to a non-admin role via the policy engine is no longer supported: authenticate with the admin role (`admin_role`).

An optional `?tenant=<id>` names the [tenant](/deployment#the-nested-settings-directory) whose ClickHouse the SQL runs against — its own database, credentials and HTTP wiring; without it the SQL runs against tenant `0`'s, which is the whole settings directory unless it is nested. The parameter is parsed as strictly as on the [schema routes](#get-v1opsschema--list-all-table-schemas): `400` for a query string that does not parse or an empty, repeated or malformed id, `404` for an unknown tenant, `503` for one whose settings folder was rejected — all decided before the body is read. A tenant on no ClickHouse pool ([no pool could be opened for it](/settings-directory#clickhouse), such as one the connection ceiling refused) answers `503` `{"error":"no ClickHouse connection is open for this tenant"}` with `Retry-After: 30`.

**Request:**

```json
{
  "sql": "SELECT * FROM clicks LIMIT 10"
}
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `sql` | string | Yes | SQL forwarded verbatim to ClickHouse's HTTP interface. |

:::note[No parameter binding on this endpoint (yet)]
The earlier handler accepted a `params` array bound to `?` placeholders; the HTTP proxy doesn't. ClickHouse's native named-param syntax (`WHERE id = {id:UInt32}` with `param_id=42` on the URL query string) is *not* forwarded today either — the proxy only sets `default_format`, `date_time_output_format`, `output_format_json_escape_forward_slashes`, and `database` on the upstream URL, and the request body is `{"sql": "..."}` with no escape hatch for query-string params. The current contract is "send raw SQL, get rows back": inline literals into the SQL for now. For safe binding from user-supplied input, use the structured query endpoint (`POST /v1/query?table={table}`) — that's its job.
:::

**Response:**

```json
[
  {
    "page": "/home",
    "button": "signup",
    "score": 42.5,
    "received_timestamp": "2026-03-24T12:00:00.123Z"
  }
]
```

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 400 | `{"error":"invalid ?tenant: …"}` / `{"error":"invalid query string: …"}` | The query string does not parse (`?tenant=acme;x=1`, a bad `%` escape), or `tenant` is empty, repeated, or not a tenant id — parsed as strictly as on the [pipe reads](#get-v1opspipes--list-named-pipes) |
| 404 | `{"error":"unknown tenant: <id>"}` | No such tenant |
| 503 | `{"error":"tenant settings are invalid"}` | The tenant's settings folder was rejected |
| 400 | `{"error":"invalid json"}` | Malformed body, a field other than `sql` (such as the retired `params` array), or more than one JSON value |
| 400 | `{"error":"missing sql"}` | Missing `sql` field |
| 400 / 403 / 502 / 503 | `{"error":"<ClickHouse error message>","code":"clickhouse.…","retryable":…}` | ClickHouse failed the statement. The status and `code` come from the exception code, not ClickHouse's HTTP status — see [ClickHouse errors on the query paths](#clickhouse-errors-on-the-query-paths). The `error` is ClickHouse's own text verbatim, e.g. `Code: 60. DB::Exception: Unknown table expression identifier 'x' in scope SELECT * FROM x. (UNKNOWN_TABLE) (version 26.8.34.13 (official build))` |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | The request carried a present-but-invalid/expired token and was denied for lacking permission (the gate surfaces the token reason) |
| 403 | `{"error":"forbidden"}` | Caller's role is not the policy `admin_role` (`"admin"` by default) |
| 413 | `{"error":"request body exceeded 16777216 bytes"}` | Request body over the 16 MiB cap, the data-plane cap ingest uses |
| 502 | `{"error":"<message>","code":"clickhouse.unknown","retryable":true}` | An answer with no ClickHouse exception code that is not an outage — a `500` from something in front of ClickHouse. A codeless redirect or `4xx` such as a `404` (a wrong path) is `502 clickhouse.misconfigured`, `retryable: false`; a codeless `408`/`429` is `503 clickhouse.unavailable`, a `413` is `400 clickhouse.rejected` |
| 503 | `{"error":"clickhouse request failed: ...","code":"clickhouse.unavailable","retryable":true}` | ClickHouse could not be reached, or the query timed out (connection refused, the upstream went away mid-request); `Retry-After: 5`. A TLS failure, such as an untrusted certificate, is `502 clickhouse.unknown` |
| 502 | `{"error":"clickhouse response exceeded N bytes; ...","code":"clickhouse.response_too_large","retryable":false}` | Response body exceeded the 64 MiB memory-safety cap. Narrow the query, add a `LIMIT`, or use `FORMAT JSONEachRow` with a streaming client outside WaveHouse. |
| 503 | `{"error":"no ClickHouse connection is open for this tenant"}` | The tenant is on no ClickHouse pool — [no pool could be opened for it](/settings-directory#clickhouse), such as one the connection ceiling refused — so the SQL cannot run; `Retry-After: 30`, a settings reload retries the pool |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`); refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

**curl example:**

```bash
# Requires an admin-role JWT — see "Generating a JWT for Testing" below.
curl -X POST http://localhost:8080/v1/ops/query \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM clicks LIMIT 10"}'
```

---

### `POST /v1/query?table={table}` — Structured Query

Executes a type-safe structured query against a table. The query AST is validated against the schema and converted to parameterized SQL. Permissions from the access control policy are enforced (column filtering, row-level security, aggregation restrictions).

:::note[The column allowlist is a hard cap on every clause]
Every column the query references — in `columns`, an aggregation argument, `filters`, `group_by`, `order_by`, or `time_range` — must be permitted by the role's `allow_columns`/`deny_columns`, or the request is rejected with `403 column "x" not allowed`. A full-row read is requested with `"select_all": true` (expanded to the columns the role may read — never a raw `SELECT *`); **omitting `columns` returns nothing**, so a hidden column never leaks by being left out, grouped on, or filtered on. See [Access control → Column permissions](/access-control#column-permissions).
:::

**Request:**

```json
{
  "columns": ["page", "button"],
  "aggregations": [
    {"fn": "count", "column": "*", "alias": "total"}
  ],
  "filters": [
    {"column": "score", "op": "gt", "value": 10}
  ],
  "group_by": ["page"],
  "order_by": [{"column": "total", "dir": "desc"}],
  "limit": 100,
  "time_range": {
    "column": "received_timestamp",
    "since": "1h",
    "until": ""
  }
}
```

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `columns` | string \| string[] | No | Columns to SELECT — an array, or a single string for one column. A literal `"*"` is the column *named* `*`, **not** a wildcard. Omit (or send `[]` / `""`) to select nothing; use `select_all` for a full-row read. Mutually exclusive with `select_all`. |
| `select_all` | bool | No | Select every column the role may read (the all-columns wildcard, expanded server-side to the allow/deny set). Mutually exclusive with a non-empty `columns`, and with `aggregations`. |
| `aggregations` | object[] | No | Aggregation functions (`fn`, `column`, `alias`). A `column` of `"*"` is the all-rows argument of `count` only (`count(*)`). Under any other function it is the column *named* `*`, so on a table with no such column the request is rejected with `400 unknown column: *`. |
| `filters` | object[] | No | WHERE conditions (`column`, `op`, `value`). Ops: eq, neq, gt, gte, lt, lte, in, like. A value must be a scalar (string, number or boolean), or for `in` a flat list of them; a `null` value, an object, and a list anywhere but `in` are each a `400`. |
| `group_by` | string[] | No | GROUP BY columns. |
| `order_by` | object[] | No | ORDER BY clauses (`column`, `dir`). |
| `limit` | int | No | Max rows. Omitted or above the configured `query.default_max_rows` (default 10,000) → silently capped at that value; a policy `max_rows` can lower it further (see [Access Control](/access-control#resource-limits)). |
| `time_range` | object | No | Time window (`column`, `since`, `until`). `since`/`until` accept RFC3339 or Go-duration relative values ("1h", "30m", "7d", "2w" — day and week suffixes expand to hours). Relative values mean that long *ago*. Both bounds, absolute ones included, are truncated down to the tenant's `query.timestamp_bucket_seconds` (default 60; `0` disables) so near-identical queries share a cache entry, then reach ClickHouse as RFC 3339 in UTC, so the column's zone cannot shift them. Each bound applies on its own: `since` alone has no end, and `until` alone has no start. A bound without a `column` is rejected with `400`. |

A key that is not in this table is rejected with `400 unknown field "<key>"`, inside an aggregation, filter, `order_by` clause or `time_range` too, so a misspelled `filter` or `limits` never runs as a query without its filter or limit. Anything after the query object is rejected with `400 invalid json`.

:::note[Filter values bind as strings]
Every bound value — a caller's filter, a policy row filter, an insert `check` — binds as text, a `{p:String}` parameter or an element of a list, and is compared under the column's own type. One rule across all three surfaces, and the answer is the server's: send ClickHouse's own spelling for a value and it reads it. A policy claim on an integer column is compared through a strict cast on top, so a claim that is not the canonical spelling of a value the column can hold matches nothing instead of wrapping (see [Access Control](/access-control#jwt-claim-templating)); a caller's own filter compares as the number it is instead (next paragraph), since it can only narrow what the policy admits. On a `Decimal` or time column a claim with more digits than the column's scale equals nothing. A claim another type cannot read (`abc` on a `Float`) fails the whole read with `400 clickhouse.rejected` (code 72), where the stream withholds the row with reason `error`.

On **this endpoint**, `eq`, `neq`, `gt`, `gte`, `lt` and `lte` on an integer, `Decimal` or `Bool` column compare exactly with the number you send, whether or not the column can hold it, and the same for a JSON number as for a string that spells one: on a `UInt8`, `lt 300` matches every row, `gt 1.5` matches 2 and up and `eq 300` matches none, and `eq 1.505` matches nothing in a `Decimal(9, 2)`. `1.0` is 1 and `3e2` is 300. A number the column cannot hold is compared through the nearest value below it that it can, so the primary key still narrows the read. A boolean on an integer, `Decimal` or `Float` column is 1 or 0. Text that is not a number is `400 clickhouse.rejected`. A `Float32`, `Float64` or `BFloat16` column rounds the value to the nearest one it holds first: `eq 0.1` matches a stored `0.1`, `eq 9007199254740993` a stored `9007199254740992` on a `Float64`, and a number past the type's range is infinity.

A caller's filter on a `Date`, `DateTime` or `DateTime64` column (`Nullable`, `LowCardinality` or `SimpleAggregateFunction` too) is wrapped in a ClickHouse parse rather than left to the comparison's own cast: compared directly, a `Date` column refuses an RFC 3339 value (code 53), a `DateTime` column truncates a fraction to whole seconds, and whether RFC 3339 is read at all depends on the server's `cast_string_to_date_time_mode` (26.8's default `best_effort` reads it, `basic` refuses it). The value still reaches the server as you wrote it, inside `parseDateTime64BestEffort(…)` with the column's declared zone: an offset or `Z` is the exact instant, a zone-less `"2026-06-21 13:00:00"` is local time in the column's zone (else the one of WaveHouse's ClickHouse user), a JSON number on a `DateTime` or `DateTime64` column is Unix seconds (milliseconds at 13 digits), and a fraction compares exactly, so `>= "…04:00:00.5Z"` on a whole-second column excludes `04:00:00`. A `Date` column takes the date of that instant in the user's zone. A value ClickHouse cannot parse is `400 clickhouse.rejected`. `like` compares text and is never parsed. A policy row filter keeps the plain form, so the query path and the stream judge it alike.

An `in` list travels as a ClickHouse **external table**, not a query parameter, so no ClickHouse field limit applies to it: any list the 1 MiB request body can carry reaches the server. Each element is converted to the column's type (`accurateCastOrNull`, or the timestamp parse above), so `["12.5"]` matches a `Decimal` 12.50, and an element that is not a value of the column's type (`"256"` on a `UInt8`, `"1.505"` on a `Decimal(9, 2)`) matches no row — except on a `Date` or `DateTime` column, where an element the parse cannot read fails the whole query with `400 clickhouse.rejected`. A number or a boolean in the list compares as it does with `eq`: `1.0` and `true` are 1. The one exception is a stored `-0.0` in a `Float` column, which `eq 0` matches and `in [0]` does not. Scalar values ride on the request line, where ClickHouse takes at most 128 KiB per value once URL-encoded and about 1 MiB for the whole line. With an `in` list the SQL itself travels in one 128 KiB form field. Past any of these the request is a `400` that names the limit, before anything is sent.
:::

:::note[Identifier names]
Table, column, and alias names may contain any characters ClickHouse accepts — dots, spaces, unicode, reserved keywords — because every identifier is backtick-quoted automatically. The one exception is a name containing a literal `?`, which is rejected with `400`: the builder assembles positional placeholders before rewriting them to ClickHouse's named parameters, and a `?` inside an identifier would desync that rewrite ([#279](https://github.com/Wave-RF/WaveHouse/issues/279)).
:::

**Response:**

JSON array of result rows, **rendered by ClickHouse**: the query runs over its HTTP interface with `FORMAT JSONEachRow`, and WaveHouse frames the lines into an array without re-encoding a value. So every type is spelled the way the connected server spells it, per version, with no WaveHouse conversion table in between.

| ClickHouse type | JSON |
| --- | --- |
| `DateTime`, `DateTime64` | `"2026-06-21T04:00:00.123Z"` — RFC 3339 in UTC whatever zone the column declares; byte-identical to the [SSE stream](#get-v1stream--server-sent-events-stream) for the same row (see [Timestamp rendering](#timestamp-rendering)) |
| `Decimal*` | a JSON **number** (`12.5`), not a string |
| `Int64`/`UInt64` past 2^53 | an unquoted number — still lossy in a JavaScript `number`; read it as text if you need every digit |
| `String` | `/` as `/` (`"/home"`): WaveHouse pins `output_format_json_escape_forward_slashes=0`, where ClickHouse's default writes `"\/home"` |
| `FixedString(n)` | a string padded to `n` bytes with `\u0000` |
| `Enum*` | the name, not the ordinal |
| `Nullable(T)` | `null` for a SQL `NULL` |
| `Array`, `Map`, `Tuple` | ClickHouse's own JSON for the container |
| `NaN` / `Inf` | the strings `"nan"`, `"inf"`, `"-inf"` (a `Nullable` column's SQL `NULL` is still `null`) |

Keys come back in **SELECT order**, not alphabetical. The query runs with `readonly=2` and a server-side `max_execution_time`, so a statement that writes cannot slip through a read path and a runaway query is stopped by ClickHouse rather than only abandoned by WaveHouse. A filter value of `null` is a `400`, and an `in` list travels as an external table with no size cap of its own. The response carries `X-Cache: HIT` or `X-Cache: MISS` — this endpoint shares the query cache + singleflight machinery (unlike `/v1/ops/query`, which always hits ClickHouse), keyed by [tenant](/deployment#multi-tenant-deployments): a request is never served from, or coalesced with, another tenant's. The cache stores ClickHouse's own bytes.

The inbound request body is capped at 1 MiB; a body over the cap is rejected with `413`. It is also the only bound on an `in` list's length, and it blocks a single-request memory-exhaustion vector on this public endpoint. Set a tighter or higher outer limit at your [reverse proxy](/reverse-proxy#request-body-size-limits) — but it can only narrow the effective limit, not raise it past this cap.

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 400 | `{"error":"missing table"}` | No `table` query parameter |
| 400 | `{"error":"invalid json"}` | The body is not a structured query (malformed JSON, or a field of the wrong type such as a non-string entry in `columns`), or something follows the query object |
| 400 | `{"error":"unknown field \"x\""}` | A key the query does not have, at any level |
| 400 | `{"error":"columns and select_all are mutually exclusive"}` / `{"error":"select_all cannot be combined with aggregations"}` | Both projection forms, or `select_all` with aggregations |
| 400 | `{"error":"unknown column: x"}` | Schema validation error — an unknown column, a bad aggregation, an unparseable `time_range` `since`/`until` (neither a relative duration nor an RFC3339 timestamp), or a `since`/`until` without a `column` |
| 400 | `{"error":"filter value must not be null"}` | A filter carries `"value": null`. It is refused rather than answered: `col = NULL` is never true, and an empty parameter would silently ask a different question |
| 400 | `{"error":"unsupported filter value type …"}` / `{"error":"nested list in an 'in' value"}` | A filter value that is not a scalar: an object, or a list given to an operator other than `in` (the message ends in the Go type, such as `map[string]interface {}`). An `in` value must be a flat list of scalars, so a list inside it is refused |
| 400 | `{"error":"invalid value for 'in' operator"}` / `{"error":"unsupported operator: x"}` | An `in` filter whose value is not a non-empty list, or an `op` outside the list on the `filters` row |
| 400 | `{"error":"filter value too large: …"}` / `{"error":"filter values too large: …"}` / `{"error":"query too large: …"}` | A scalar filter value over the 128 KiB ClickHouse's HTTP interface takes for one value once URL-encoded, all of them over the request line, or a query with an `in` list whose SQL is over the 128 KiB form field it travels in. An `in` list itself is never refused for size |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid or expired token was supplied and the request was then denied (the gate surfaces the token reason) |
| 403 | `{"error":"forbidden"}` | Role lacks select permission on table |
| 403 | `{"error":"column \"x\" not allowed"}` | Column denied by policy |
| 403 | `{"error":"aggregation \"x\" not allowed"}` | Aggregation fn denied by policy |
| 403 | `{"error":"no columns readable for role"}` | `select_all` from a role that may read no column of the table |
| 404 | `{"error":"unknown table: x"}` | Table not found in the tenant's discovered schema |
| 413 | `{"error":"request body exceeded 1048576 bytes"}` | Request body over the 1 MiB cap |
| 400 / 403 / 502 / 503 | `{"error":"Code: 60. DB::Exception: …","code":"clickhouse.…","retryable":…}` | ClickHouse failed the query: a column dropped since the schema was discovered (`400 clickhouse.rejected`), the role's `max_rows_to_read`/`max_memory_usage` cap, or a `max_execution_time` no longer than `clickhouse.query_timeout` (`400 clickhouse.limit_exceeded`), a response over the 64 MiB read cap (`502 clickhouse.response_too_large`; earlier versions had no cap here), ClickHouse down (`503 clickhouse.unavailable`, `Retry-After: 5`), … — see [ClickHouse errors on the query paths](#clickhouse-errors-on-the-query-paths) |
| 500 | `{"error":"…","code":"clickhouse.unknown","retryable":true}` | A failure with no verdict |
| 503 | `{"error":"schema not loaded yet"}` | The tenant's first schema discovery has not succeeded yet, so whether the table exists is not known; `Retry-After: 5` |
| 503 | `{"error":"no ClickHouse connection is open for this tenant"}` | The tenant is on no ClickHouse pool — [no pool could be opened for it](/settings-directory#clickhouse), such as one the connection ceiling refused — so the query cannot run; decided before a cached result is served, so nothing cached before is served either; `Retry-After: 30`, a settings reload retries the pool |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while the tenant's JWKS has not been fetched yet; refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

---

### `GET/POST /v1/pipes/{name}` — Execute Named Pipe

Executes a pre-defined named query (pipe) with parameter binding. Parameters can be supplied via query string and/or JSON body. A `{{ jwt.<path> }}` reference in the pipe's SQL binds a claim of the caller's verified token, never a request value ([Binding token claims](/pipes#binding-token-claims)). A read's results are cached in the query cache ([`cache.backend`](/configuration#backends): in-process, or a Redis shared by every instance) with singleflight coalescing — same machinery as the structured query endpoint, keyed by [tenant](/deployment#multi-tenant-deployments) like it, and again, unlike `/v1/ops/query`; a [pipe that writes](/pipes#pipes-that-write) is neither cached nor coalesced (see Response).

**Query Parameters:** Any key matching a pipe parameter name.

**POST Body (optional):**

```json
{
  "start_date": "2024-01-01",
  "limit": 100
}
```

**Response:**

JSON array of result rows, with `X-Cache: HIT` or `X-Cache: MISS` indicating whether the rows came from the query cache. A read pipe that reads a claim the token cannot bind answers `200` with `[]` and no `X-Cache` header, without running ([Binding token claims](/pipes#binding-token-claims)). A pipe whose SQL is a write (`INSERT`, `ALTER`, `WITH … INSERT`, …) bypasses the cache and singleflight: it executes on every call, identical calls in flight are not coalesced, and the response is `[]` with `X-Cache: BYPASS` and `Cache-Control: no-store` (so an HTTP cache in front of a `GET` cannot answer a repeat) — see [Pipes that write](/pipes#pipes-that-write).

The POST parameter body is capped at 1 MiB; a body over the cap is rejected with `413` (the same 1 MiB parameter/AST-body cap as [`POST /v1/query`](#post-v1querytabletable--structured-query) — see [reverse proxy → body limits](/reverse-proxy#request-body-size-limits)). A malformed-but-within-cap body is ignored rather than rejected, since parameters may legitimately come from the query string alone.

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 404 | `{"error":"pipe not found"}` | Pipe name not registered |
| 503 | `{"error":"no ClickHouse connection is open for this tenant"}` | The tenant is on no ClickHouse pool — [no pool could be opened for it](/settings-directory#clickhouse), such as one the connection ceiling refused; decided before a cached result is served or a query runs; `Retry-After: 30` |
| 403 | `{"error":"forbidden"}` | Role not in pipe's `allowed_roles` (and not the admin role). Fails closed: a request with no role (no token, or a JWT missing `auth.role_claim`) is denied unless a `default_role` resolves it into the list; a pipe with no `allowed_roles` denies everyone but the admin role. |
| 400 | `{"error":"missing required parameter: x"}` | Required parameter not supplied |
| 400 | `{"error":"parameter \"x\": unsupported parameter type object"}` | A non-scalar value with no SQL literal form — a JSON object, whether supplied directly or nested as an array element. A JSON **array** is valid and renders as an `IN`-style `(…)` list. |
| 400 | `{"error":"parameter \"x\": array parameter must not be empty"}` | An empty array — it would render as the invalid `IN ()`. |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid or expired token was supplied and the request then failed: its resolved role is not in `allowed_roles`, or the pipe, read or write, reads a `{{ jwt.<path> }}` claim, which such a token cannot bind ([Binding token claims](/pipes#binding-token-claims)) |
| 403 | `{"error":"forbidden: claim \"x\" cannot be resolved from the token"}` | A [pipe that writes](/pipes#pipes-that-write) reads a claim the caller's token cannot bind — absent, `null`, an object, an empty array, an array with a non-scalar element, or a number with no canonical form — so the write is refused before anything is sent ([Binding token claims](/pipes#binding-token-claims)) |
| 413 | `{"error":"request body exceeded 1048576 bytes"}` | POST body over the 1 MiB cap |
| 400 / 403 / 500 / 502 / 503 | `{"error":"Code: 60. DB::Exception: …","code":"clickhouse.…","retryable":…}` | ClickHouse failed the pipe's query — for instance a parameter value it cannot use (`400 clickhouse.rejected`), a response over the 64 MiB read cap (`502 clickhouse.response_too_large`; earlier versions had no cap here), or ClickHouse down (`503 clickhouse.unavailable`, `Retry-After: 5`); see [ClickHouse errors on the query paths](#clickhouse-errors-on-the-query-paths). A [pipe that writes](/pipes#pipes-that-write) answers `retryable: false` with no `Retry-After` |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while the tenant's JWKS has not been fetched yet; refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

The three `400` parameter rows are decided after the claim check: a request to a pipe whose SQL reads a claim the token cannot bind gets the claim's answer instead — `200` with `[]`, `403` or `401` ([Binding token claims](/pipes#binding-token-claims)).

---

### `GET /v1/stream` — Server-Sent Events Stream

Opens a persistent SSE connection for real-time event streaming. A connection that names a point in time is first sent what the message queue still holds from then on ([Replay](#replay), below). A connection that carries a token, with no valid operator key, while the tenant's JWKS has not been fetched yet is refused with `503` + `Retry-After: 30` (see [Authentication](#authentication)); a browser `EventSource` treats that as fatal rather than reconnecting, so reopen it after the delay (the SDKs' streams re-dial on their own, after the `Retry-After`).

**A stream lasts no longer than its token.** The server ends it when the token's `exp` passes, so the client reconnects with a new one and [resumes](#replay) from its `Last-Event-ID`. A token with no `exp` sets no limit, and revoking a token at the identity provider does not end a stream opened with it. A connection that carries an invalid or expired token is refused with `401` and `{"error":"invalid token"}` or `{"error":"token expired"}`, even where the `default_role` could stream the table; one that carries no token is the `default_role`'s. Both SDKs ask for a token on every connect. A browser `EventSource` reconnects to the URL it was opened with, so its `?token=` is the expired one, and it treats the `401` as fatal: open a new `EventSource` with a fresh token. A new one sends no `Last-Event-ID`, so pass the last non-empty `lastEventId` you received as `&since=`. If there was none (a replayed event carries none), pass the `since` the old one was opened with, or the time you opened it if it had none. Without this, rows are skipped. Issue tokens that outlast a [replay](#replay): one cut short by the expiry starts again from the same point on the next connection, so a token too short for the backlog never catches up.

**Query Parameters:**

| Param | Type | Default | Description |
| ----- | ---- | ------- | ----------- |
| `table` | string | (required) | Table name to subscribe to. Returns `400` only if missing/empty; other values aren't rejected — the name is encoded into a NATS-safe subject token (wildcards `*` / `>` are percent-encoded), so a nonexistent or odd name simply matches no events. A view or a `Merge` table matches none either, since an event belongs to the table that its ingest request names: subscribe to that one ([ClickHouse Schema](/deployment#clickhouse-schema)). |
| `since` | string | — | RFC 3339 or RFC 3339 Nano timestamp. If provided, the table's events accepted from then on are [replayed](#replay) before the stream switches to live events. A value that does not parse is ignored: no replay, and no `400`. |
| `token` | string | — | JWT token (alternative to `Authorization` header, useful for `EventSource`). Stripped from URL after extraction. |

**Headers:**

| Header | Description |
| ------ | ----------- |
| `Last-Event-ID` | The last `id:` the stream sent: a live event's `received_timestamp`, or a [resume point](#replay). An RFC 3339 timestamp. If present, overrides the `since` query parameter for automatic reconnection (standard `EventSource` behavior). |

**Response:** SSE stream (`text/event-stream`). A live event's frame includes an `id:` field set to the event's `received_timestamp`; a replayed event's frame has none, and the stream gives the client its resume point in frames that are an `id:` line alone ([Replay](#replay)). The stream opens with a `: connected` comment and emits a minimal `:` keepalive comment periodically (every 30 seconds by default), which keeps a quiet connection from being closed by a proxy; both are standard SSE comments that `EventSource` ignores (raw consumers should skip `:`-prefixed lines). When the server stops (see [Stopping](/deployment#stopping)) it ends every open stream immediately rather than holding it for the drain; `EventSource` reconnects on its own and resumes from `Last-Event-ID`. A reload that stops serving the stream's tenant — its folder removed or rejected, over a [nested settings directory](/deployment#the-nested-settings-directory) — ends that tenant's open streams the same way, and the reconnect then gets its `404` (removed) or `503` (rejected): the SDKs stop on the `404` and retry the `503`, resuming from `Last-Event-ID` once the folder is back, while a browser `EventSource` treats either as fatal. A browser going cross-origin reads either refusal only when it passes CORS: it is decorated from tenant `0`'s list ([multi-tenant deployments](/deployment#multi-tenant-deployments)), so where tenant `0` is not served or its list does not admit the page's origin, the TypeScript SDK in a browser sees a network error instead and keeps re-dialing.

**Row values arrive positionally, and the column names are announced separately.** Before the first row, and again whenever the column list changes, the stream sends an `event: schema` frame naming the columns of the rows that follow — in order, already reduced to what the caller's role may read. That re-announcement is **not** guaranteed after a gap-fill across a column change; see the arity note below. Every data frame's `row` array then has exactly one value per announced column, in that order. `schema` is a **named** SSE event, so a browser `EventSource` must `addEventListener('schema', …)` — it never reaches `onmessage`. A schema frame carries **no** `id:` line, so it never moves the client's `Last-Event-ID`. In the example below the table has its own `received_timestamp` **column**, which collides by name with the frame's top-level `received_timestamp` **field** — they are different values: the field is when WaveHouse received the event (WaveHouse's own RFC 3339 timestamp), the row slot is that column as ClickHouse rendered it (a record that omitted it carries the evaluated `DEFAULT`, not `null` — see [the `row` field](#internal-wire-format-nats)).

```text
event: schema
data: {"table_name":"clicks","columns":["page","button","score","received_timestamp"]}

id: 2026-03-24T11:59:59.874512345Z

id: 2026-03-24T12:00:00.123Z
data: {"table_name":"clicks","received_timestamp":"2026-03-24T12:00:00.123Z","row":["/home","signup",42.5,"2026-03-24T11:59:58.512Z"]}

id: 2026-03-24T12:00:01.456Z
data: {"table_name":"clicks","received_timestamp":"2026-03-24T12:00:01.456Z","row":["/pricing","cta",7,"2026-03-24T12:00:01.456Z"]}
```

The frame that is an `id:` line alone is the stream's resume point ([Replay](#replay)), sent here because the client named no point of its own. A `/` in a string arrives as `/`, not as the `\/` ClickHouse's JSON writer produces by default: WaveHouse pins `output_format_json_escape_forward_slashes=0` on the export that produces these rows and on `/v1/query`, pipes and `/v1/ops/query`. A `Float*` NaN or infinity arrives as a string (`"nan"`, `"inf"`, `"-inf"`) on the stream, `/v1/query` and pipes alike. The stream forwards the published row's cells as they are, and that row is what the ingest worker inserts: the string is what stores the NaN or infinity (a `null` would store the column's default), which is why the export pins `output_format_json_quote_denormals=1`; `/v1/query` and pipes pin it too, so every surface spells these values the same way.

A raw consumer must keep the most recent announced column list and zip each `row` against it; a column the record omitted still has its slot, holding its evaluated `DEFAULT` (or the type's default — `null` only on a `Nullable` column with none), so positions never shift. **Check arity before zipping:** drop a `row` whose length disagrees with the last announced list rather than zipping it, because the announcement is not guaranteed in one case — a connection that gap-fills across a column change may receive live rows with no fresh announcement until the columns next change or it reconnects ([#543](https://github.com/Wave-RF/WaveHouse/issues/543)). An arity check covers an added or removed column; a *same-length* change (a `RENAME COLUMN`, or a drop paired with an add) it cannot see, and reconnecting is what resynchronizes. Separately, a replay spanning a server upgrade across the v2 ingest envelope silently omits the pre-upgrade events — see [Upgrading across the v2 ingest envelope](/deployment#upgrading-across-the-v2-ingest-envelope). Both SDKs do this for you and hand back rows by column name ([SDK Streaming](/sdk/streaming#events)). The announcement is **per connection**, so a client that joins mid-stream is told the columns before it is sent a row, and a reconnect is told again.

Each SSE connection is bound to a single `?table=`; to consume multiple tables, open one connection per table.

#### Replay

A connection that sends `since` or `Last-Event-ID` is first sent every event of the table accepted at or after that time that the message queue still holds, then the live ones:

- **The events not yet written to ClickHouse, whatever their age.** An event waits in the queue while its batch fills, and for as long as ClickHouse cannot take it.
- **The events written within the tenant's gap window**, [`stream.gap_window_minutes`](/settings-directory#streaming) (15 minutes by default). The window counts from the write, not from when the event was accepted, so an event written late is replayable for the window afterwards. The window is an upper limit: the history is also capped in size, at a tenth of the tenant's [`mq.max_bytes_gb`](/settings-directory#message-queue), and drops its oldest events to make room, so a tenant that writes more than that within its window keeps less than the window. Under [`mq.backend: nats`](/deployment#external-nats) both limits are the history stream's, its `max_age` and `max_bytes`, which the operator sets.

The written events come first, in the order they were written, then the waiting ones, in the order they were accepted. That is not the order of their `received_timestamp` across the two groups, or across batches written out of order. An event written while the replay runs can arrive twice, and so can an event that arrives live while the replay is still being sent. A replay never misses an event the history still holds. The one exception is an event written while the replay runs that the history drops, by its age or its size limit, before the replay ends: it can be missed ([The replay history](/ingest-pipeline#the-replay-history)).

A replayed frame carries **no** `id:` line, so it does not move the client's `Last-Event-ID`: because the replay is not in timestamp order, a replayed event's timestamp is not a point every earlier event has been sent before. A client that drops in the middle of a replay therefore reconnects with the point it started from and is sent that replay again. Delivery across a reconnect is at-least-once; a consumer that cannot take a duplicate keys on its own row identity.

The stream says where the client is caught up to in a frame of its own, an `id:` line with no `data:`, whose value is the time the stream opened:

```text
id: 2026-03-24T12:00:02.118452Z

```

It sends one as the stream opens when the client named no point, so a client disconnected before its first live event has a point to come back with, and one when a replay has been sent whole, so the next reconnect does not repeat it. A replay that failed, or was cut short, is followed by none, and neither is one from a point at or after the time the stream opened, which would move the client's point back. An `EventSource` takes the frame as its `Last-Event-ID` and dispatches no event. A raw consumer skips a frame with no `data:` line after noting its id. A parser that drops such a frame keeps its earlier point, which is safe and repeats the replay. Both SDKs take it as their resume point ([Resumption](/sdk/streaming#resumption)).

The server ends every open stream when its own feed of live events is interrupted, for example after its connection to an external NATS was lost: events may have passed unseen, so each client reconnects and replays from its `Last-Event-ID` rather than carrying on past a hole.

Values of `DateTime`/`DateTime64` columns inside `row`, nested ones included, are ClickHouse's own rendering of the stored value — the exact bytes chtypes' export (`JSONCompactEachRow`) produced for that record (see [Timestamp rendering](#timestamp-rendering)), not a WaveHouse rewrite — so a live event and a `/v1/query` read of the same row agree on spelling **by construction**, with no separate canonicalization step to keep in sync ([#372](https://github.com/Wave-RF/WaveHouse/issues/372)). A column declared with a non-UTC zone is still rendered in UTC (the `Z` form), so the strings compare as the instants do.

**Note:** When access control policies are active, streamed events are filtered per the caller's role: tables without `select` permission are skipped, denied columns are removed from each event, and the role's [row-level `filter`](/access-control#row-level-security) is compiled and evaluated per subscriber against the caller's JWT claims — supplied by the connection's token (the `Authorization` header, or the `?token=` fallback above), with replayed gap-fill events filtered the same way. This runs through the same in-process ClickHouse parser (chtypes) that validates ingest, so every column type but one that holds `JSON`, whose filter withholds every row, compares exactly as it would in the query path's `WHERE` clause on a server running the ClickHouse release its line's artifact is built from, at its default settings — there, a connection is never delivered a row the query path would hide for that role (a server profile that changes a comparison setting can split the two, see [JWT claim templating](/access-control#jwt-claim-templating), and so can a server on another patch of the line, see [Deployment → chtypes artifacts](/deployment#chtypes-artifacts)), and a predicate that can't compile or evaluate withholds the row instead of guessing (see [the enforcement caution](/access-control#where-each-rule-is-enforced) for the fail-closed reasons). A tenant or table the type layer cannot serve is unavailable — the tenant not bound yet, no installed artifact for its ClickHouse line, a time zone of its server or its ClickHouse user that chtypes cannot load ([time zones](/deployment#time-zones)), or a table whose schema chtypes could not compile, or one with a column expression holding a value the server masks as `'[HIDDEN]'` (that table alone); see [Deployment → chtypes artifacts](/deployment#chtypes-artifacts). A stream whose role has a row `filter` withholds that tenant's (or that table's) rows with reason `unavailable`, while other tenants' streams and roles with no row filter are unaffected. A withheld row is counted by `wavehouse_sse_rows_withheld_total{table,role,reason}`; `reason` is `filter` (the predicate answered false), `error` (it failed to evaluate, or the event's parse was refused), `decline` (the engine cannot answer for the row), `unavailable` (the tenant or the table cannot be served, above) or `drift` (the event's column list cannot be read on the live table: it names no column the table still has, or one twice; an event naming some dropped columns is evaluated on the rest). A role's row `filter` over a `MATERIALIZED` or `ALIAS` column (or one the table no longer has) never streams to that reader: a published row carries the table's wire columns, which leave those out because ClickHouse computes them when it stores the row, so the stream declines the row rather than guess — `/v1/query` still returns it. A `DEFAULT` column arrives already evaluated, so a filter on it is evaluated like any other. The residual payload-vs-stored case is an event whose insert ClickHouse later rejects and parks on the dead-letter queue — a record the in-process parse accepted that the insert did not (a schema change between publish and insert, for instance), since an outage only delays a row and never drops it — which the caution documents. The connection's claims are captured once, when the stream is established — a policy change applies from the next event, replayed or live (a gap-fill re-reads the policy per event too), but changed claims take effect only when the client reconnects, at the latest when its token expires.

**CORS:** `/v1/stream` honors the request's tenant's `cors.allowed_origins` allowlist (settings directory) like every endpoint — the preflight included, which a browser sends without `X-Tenant-ID`, so over [a nested settings directory](/deployment#multi-tenant-deployments) the fronting proxy has to set the header on the `OPTIONS` too. Note that a **header-authenticated stream preflights before it connects** — `Authorization` is not CORS-safelisted — where a bare `EventSource` never preflighted at all: its request is not a `fetch()`, so Fetch's unsafe-request flag is never set and `Last-Event-ID` rides on the plain `GET`. Both headers are allow-listed, so an allowed origin connects *and* resumes cross-origin.

:::caution[Behind a proxy: disable response buffering]
SSE needs one bit of proxy configuration: disable response buffering, or the proxy holds events until a buffer fills and clients receive nothing in real time. Idle timeouts are handled for you — the `:` keepalive comment above keeps a quiet stream alive under typical proxy/tunnel idle windows ([#226](https://github.com/Wave-RF/WaveHouse/issues/226)), so raising the idle/read timeout is now optional. Both SDKs' streams and a browser `EventSource` auto-reconnect (resuming via `Last-Event-ID`) if a connection drops. See [Behind a reverse proxy → Server-Sent Events](/reverse-proxy#server-sent-events-sse) for nginx/Caddy/Cloudflare specifics.
:::

**curl example:**

```bash
# Subscribe to a specific table
curl -N "http://localhost:8080/v1/stream?table=clicks"

# With gap-fill
curl -N "http://localhost:8080/v1/stream?table=clicks&since=2026-03-24T11:00:00Z"
```

---

### Admin Endpoints

Every admin-gated surface lives under the `/v1/ops/*` prefix, behind a single `RequireAdmin` gate: schema discovery, DLQ stats, and the pipe and settings-reload endpoints below, plus the raw-SQL passthrough [`POST /v1/ops/query`](#post-v1opsquery--query-clickhouse) documented with the query endpoints above. They require the policy `admin_role` (`"admin"` by default, exact case-sensitive match) — or the non-JWT [operator key](#authentication), which reaches the same surface without a token; other callers get 401 (present-but-invalid token) / 403, and the quickstart's trial `public` role cannot call any of them. Over a [nested settings directory](/deployment#the-nested-settings-directory) these routes reach every tenant, so the operator key alone opens them and an admin-role token gets `403`. There is no separate `service` role. The JWT middleware always runs — a tokenless request (or a valid token without a role claim) resolves to the `default_role` (not the admin role unless `default_role` is deliberately set to it — a loudly-warned dev-only setting) and is denied `403`, while a present-but-invalid token keeps its stashed verification error and is denied `401`.

No admin endpoint in this section accepts a request body — they are reads and triggers; the settings directory's files are the only write path. The raw-SQL `POST /v1/ops/query` carries the 16 MiB bulk-payload cap documented with the query endpoints above.

#### `GET /v1/ops/schema` — List All Table Schemas

Returns all discovered ClickHouse table schemas of one tenant. All three schema routes take an optional `?tenant=<id>` naming the [tenant](/deployment#the-nested-settings-directory) whose schema is read or refreshed; without it they address tenant `0`, which is the whole settings directory unless it is nested. The query string is parsed strictly, with the pipe reads' answers: `400` for a query that does not parse or an empty, repeated or malformed id, `404` for an unknown tenant, `503` for one whose settings folder was rejected. A tenant whose first discovery has not succeeded yet answers `503` `{"error":"schema not loaded yet"}` with `Retry-After: 5` rather than an empty list, which would read as "no tables".

**Response:**

```json
[
  {
    "name": "clicks",
    "columns": [
      {"name": "page", "type": "String", "is_nullable": false, "has_default": false, "position": 1},
      {"name": "button", "type": "String", "is_nullable": false, "has_default": false, "position": 2},
      {"name": "score", "type": "Float64", "is_nullable": false, "has_default": false, "position": 3},
      {"name": "received_timestamp", "type": "DateTime64(3, 'UTC')", "is_nullable": false, "has_default": true, "default_kind": "DEFAULT", "default_expression": "now64(3, 'UTC')", "position": 4}
    ]
  }
]
```

---

#### `GET /v1/ops/schema?table={table}` — Get Table Schema

Returns the schema for a specific table.

**Response:**

```json
{
  "name": "clicks",
  "columns": [
    {"name": "page", "type": "String", "is_nullable": false, "has_default": false, "position": 1},
    {"name": "button", "type": "String", "is_nullable": false, "has_default": false, "position": 2}
  ]
}
```

Per-column fields: `name`, `type` and `is_nullable` describe the column; `position` is its 1-based ordinal in the table's declaration order (always present, and the order `columns` itself is in); `has_default` says whether it declares any default at all, while `default_kind` (`DEFAULT`, `MATERIALIZED`, `ALIAS`, `EPHEMERAL`) and `default_expression` say which and what — both omitted when the column declares none. A `MATERIALIZED` or `ALIAS` column is computed and **not** insertable, so it never appears in an ingest envelope or an SSE `schema` frame, though it is still reported here and can still be selected by name. An `EPHEMERAL` column is the reverse: ClickHouse accepts it in an `INSERT` — it exists to be written — and WaveHouse ingest accepts it where the format names columns (the JSON family and `…WithNames`), the role may write it, and a `DEFAULT` expression reads it (and no `MATERIALIZED`, `ALIAS` or `EPHEMERAL` one does), feeding that `DEFAULT`; it is never stored, never selectable and never published, so it appears in no envelope, no stream column list and no query result. The table's `CREATE TABLE` statement is captured on the same refresh but is deliberately **not** exposed here — for a table backed by an external engine it renders that engine's wiring — endpoint, bucket/host, database, username, access key id. (ClickHouse masks the password as `[HIDDEN]` from ~23.9; the topology is what is withheld here.)

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid/expired token was supplied and denied (the gate surfaces the token reason) |
| 403 | `{"error":"forbidden"}` | Caller's role is not the policy `admin_role` (`"admin"` by default) |
| 400 | `{"error":"invalid ?tenant: …"}` / `{"error":"invalid query string: …"}` | The query string does not parse (`?tenant=acme;x=1`, a bad `%` escape), or `tenant` is empty, repeated, or not a tenant id — parsed as strictly as on the [pipe reads](#get-v1opspipes--list-named-pipes) |
| 404 | `{"error":"unknown tenant: <id>"}` | No such tenant |
| 503 | `{"error":"tenant settings are invalid"}` | The tenant's settings folder was rejected |
| 404 | `{"error":"table not found"}` | Table not in the tenant's discovered schema |
| 503 | `{"error":"schema not loaded yet"}` | The tenant's first schema discovery has not succeeded yet (its ClickHouse unreachable, or no pool for it); `Retry-After: 5` |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`); refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

---

#### `POST /v1/ops/schema/refresh` — Refresh Schemas

Triggers an immediate re-discovery of the `?tenant=`'s ClickHouse table schemas (tenant `0`'s without it), then returns the refreshed schema list (same array shape as `GET /v1/ops/schema`). Admin-only, like the rest of this section.

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 401 / 403 | as above | Not the admin role |
| 400 / 404 / 503 | as on `GET /v1/ops/schema` | The `?tenant=` could not be resolved |
| 503 | `{"error":"no ClickHouse connection is open for this tenant"}` | The tenant is on no ClickHouse pool — [no pool could be opened for it](/settings-directory#clickhouse), such as one the connection ceiling refused — so nothing can be discovered; `Retry-After: 30`, a settings reload retries the pool |
| 503 | `{"error":"refresh failed: clickhouse unavailable"}` | ClickHouse could not be reached (connection refused, a timeout, overload); `Retry-After: 5` |
| 500 | `{"error":"refresh failed"}` | ClickHouse discovery query failed any other way |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`); refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

**Response:**

```json
[
  {
    "name": "clicks",
    "columns": [
      {"name": "page", "type": "String", "is_nullable": false, "has_default": false, "position": 1}
    ]
  }
]
```

---

#### `GET /v1/ops/dlq/stats` — DLQ Statistics

Returns per-table message counts in one tenant's Dead Letter Queue: the [tenant](/deployment#the-nested-settings-directory) an optional `?tenant=<id>` names, the default tenant `0` without it, which is the whole settings directory unless it is nested. The tenant is looked up in the message queue, not the settings, so a tenant whose folder was rejected or removed is read like one being served, since its queue is kept (nothing deletes it). The query string is parsed strictly, as on the other admin reads. Admin-only, like the rest of this section. Whether a poison row lands here is the settings directory's [`dlq.enabled`](/settings-directory#dead-letter-queue) switch (global or per table); a tenant's dead-letter stream is opened when the tenant is first served, and this endpoint always exists. Until a row has been parked, the endpoint returns `200` with `{"tables":{},"total":0}`. Under [`mq.backend: nats`](/deployment#external-nats) every tenant's rows are counted on one shared dead-letter stream, so any tenant id reads `200`, with zeros when it has never parked a row, and the `404` below does not occur.

**Error responses:**

| Status | Body | Cause |
| ------ | ---- | ----- |
| 401 | `{"error":"invalid token"}` / `{"error":"token expired"}` | A present-but-invalid/expired token was supplied and denied (the gate surfaces the token reason) |
| 400 | `{"error":"invalid query string: …"}` / `{"error":"invalid ?tenant: …"}` | The query string does not parse (`?tenant=acme;x=1`, a bad `%` escape), or `tenant` is empty, repeated, or not a tenant id |
| 403 | `{"error":"forbidden"}` | Caller's role is not the policy `admin_role` (`"admin"` by default) |
| 404 | `{"error":"no dead-letter queue for tenant: <id>"}` | Embedded queue only. The tenant has no dead-letter queue: it has never been served on this data directory, its queue could not be opened (see [Message Queue](/settings-directory#message-queue)), or the id names no tenant |
| 500 | `{"error":"stream info failed"}` | NATS JetStream stream-info lookup failed |
| 503 | `{"error":"token verifier not ready: the tenant's JWKS has not been fetched yet"}` | A token was supplied, with no valid operator key, while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`); refused before any policy runs, with a `Retry-After: 30` header — see [Authentication](#authentication) |

**Query Parameters:**

| Param | Type | Default | Description |
| ----- | ---- | ------- | ----------- |
| `tenant` | string | `0` | The tenant whose dead-letter queue is read. |
| `table` | string | — | Filter `tables` to one table name (e.g., `?table=clicks` lists only the `clicks` count); `total` stays the tenant's whole parked count, whatever the filter. |

**Response:**

```json
{
  "tables": {
    "clicks": 3,
    "page_views": 1
  },
  "total": 4
}
```

---

#### Access Control Policy — no HTTP surface

The policy has no endpoints: it is the settings directory's [`policies.json`](/settings-directory#policiesjson), read, edited, and validated where it lives. Check a draft with `wavehouse validate` on the edited directory — it enforces everything adoption enforces, including the cross-file role references against `roles.json` — then let the watcher adopt it or trigger [`POST /v1/ops/settings/reload`](#post-v1opssettingsreload--reload-settings-directory), whose findings report exactly why a rejected directory was refused. The document anatomy (`default_role`, `admin_role`, `tables`) is covered in [Access Control](/access-control#anatomy-of-a-policy).

#### `GET /v1/ops/pipes` — List Named Pipes

Returns every adopted named query pipe — the settings directory's [`pipes.json`](/settings-directory#pipesjson). Pipes have no write endpoints: edit the file and reload.

Both pipe reads take an optional `?tenant=<id>` naming the [tenant](/deployment#the-nested-settings-directory) whose pipes are read; without it they read the default tenant `0`, which is the whole settings directory unless it is nested. The query string is parsed strictly, so that a request is never answered for a tenant it did not name:

| Status | When |
| ------ | ---- |
| `400` | The query string does not parse (`?tenant=acme;x=1`, a bad `%` escape), or `tenant` is empty, repeated, or not a tenant id |
| `404` | No such tenant |
| `503` | The tenant's settings folder was rejected |
| `503` | A token was supplied, with no valid operator key, while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`), with a `Retry-After: 30` header — see [Authentication](#authentication) |

#### `GET /v1/ops/pipes/{name}` — Get Named Pipe

Returns a specific named pipe definition:

```json
{
  "name": "top_pages",
  "sql": "SELECT page, count() as views FROM clicks WHERE received_timestamp >= {{start_date}} GROUP BY page LIMIT {{limit}}",
  "parameters": [
    {"name": "start_date", "type": "string", "required": true},
    {"name": "limit", "type": "number", "default": 100}
  ],
  "description": "Top pages by view count",
  "allowed_roles": ["viewer"]
}
```

**`allowed_roles`** restricts execution: the caller's role (a tokenless or roleless request is first resolved to the policy `default_role`) must appear in the list. The admin role (`admin_role`) always passes. Matching is exact — there is no `"*"` wildcard — and empty-string entries are ignored. An empty or omitted list authorizes **nobody but the admin role**, and a request whose role is absent or unlisted is denied (fails closed). A `{{ jwt.<path> }}` reference in `sql` binds a claim of the caller's verified token ([Binding token claims](/pipes#binding-token-claims)).

#### `POST /v1/ops/settings/reload` — Reload Settings Directory

Re-validates the [settings directory](/settings-directory) — `roles.json`, `policies.json`, `pipes.json`, and `config.json` — and adopts it as one snapshot when no finding is an error — the same serialized reload path the file watcher and `SIGHUP` use. This is how a policy or pipe edit is applied on demand.

```json
{
  "adopted": true,
  "findings": [
    { "severity": "warning", "file": "policies.json", "message": "empty document — no policy; every request will be denied (fail closed)" }
  ]
}
```

`200` when adopted (warnings allowed); `422` when validation rejected the directory — the previous settings stay in effect, and `findings` says why.

An optional `?tenant=<id>` reloads that tenant's folder of a [nested settings directory](/deployment#the-nested-settings-directory) and nothing else; it is parsed as strictly as on the [pipe reads](#get-v1opspipes--list-named-pipes) (`400`), and an unknown tenant is a `404`. A token sent with no valid operator key while tenant `0`'s JWKS has not been fetched yet (the ops tree verifies as tenant `0`) is refused with `503` + `Retry-After: 30`. Over a nested directory a rejected folder is not kept on its previous settings, and a `422` for the whole directory can mean adopted in part — see that section.

## Event Message Format

### Internal Wire Format (NATS)

The message format used on NATS JetStream between ingest and the batch consumer:

```json
{
  "table_name": "clicks",
  "scope": "",
  "received_timestamp": "2026-03-24T12:00:00.123456789Z",
  "format": "JSONCompactEachRow",
  "columns": ["page", "button", "score", "received_timestamp"],
  "row": ["/home", "signup", 42.5, "2026-03-24T12:00:00.123Z"]
}
```

The request that produced this envelope omitted `received_timestamp` (`DEFAULT now64(3, 'UTC')` on the table); chtypes evaluated the default before publish, so `row` carries the resulting timestamp — ClickHouse's own rendering, not `null` and not a WaveHouse rewrite.

| Field | Type | Description |
| ----- | ---- | ----------- |
| `table_name` | string | Target ClickHouse table (from URL). |
| `scope` | string | Reserved; currently always empty. |
| `received_timestamp` | string | RFC 3339 nano timestamp when WaveHouse received the event. |
| `format` | string | Row format. Always `JSONCompactEachRow` today; stated on the wire so a reader can tell an envelope it understands from one it doesn't. |
| `columns` | string[] | The table's **wire** column names, in declaration order — what each position in `row` means (`internal/typelayer.Table.WireColumns`: the table's columns minus any `MATERIALIZED`, `ALIAS`, or `EPHEMERAL` column — none of the three kinds is ever part of a published row). It is the same list whichever role inserted the row: a column that role may not write holds what the server stores when an `INSERT` omits it. |
| `row` | array | One `JSONCompactEachRow` line: one value per entry in `columns`, in that order — ClickHouse's own writer output for this stored row (`internal/typelayer`'s `Table.IngestWith`, via chtypes); the envelope's JSON encoding only drops insignificant whitespace, and an object's keys hold the characters themselves rather than `\u` escapes, so every value decodes to exactly what ClickHouse wrote. A column the request body omitted carries its evaluated `DEFAULT`, or the type's default where none is declared (`null` only on a `Nullable` column) — the same as a native `INSERT` naming fewer columns than the table has. `DateTime`/`DateTime64` values are ClickHouse's own rendering (see [Timestamp rendering](#timestamp-rendering)), and an out-of-range integer is wrapped the way a real `INSERT` wraps it. |
| `source` | object | Only on some events: by column name, the request's own text of a cell that `row` holds in another way, where the `INSERT` could store another type or value for it, such as `20.0`, which `row` holds as `20` ([numbers on their way to ClickHouse](/deployment#chtypes-artifacts)). What the column's type does not store, a path that a `JSON` column skips or a field that a `Tuple` does not have, is left out of it. ClickHouse reads the row with these cells as `row`. The worker inserts `row` with these cells in place, and a role's row `filter` reads that row. Clients are shown `row`, and `source` does not cross to them. An event of more than 767 KiB, or larger than the queue takes, has no `source`: its `row` holds such cells in the request's own text, and clients are shown them so. A program that only displays events can ignore the field. One that writes `row` to ClickHouse has to put these cells in place first, or some values are stored as another type. |

`columns` and `row` are only meaningful together: a reader that cannot pair them — a length mismatch, an undecodable row, a `columns` list naming one column twice — has no way to map a value to a column. Both readers also refuse an envelope whose `format` they do not recognize. Either way the SSE fan-out withholds such an envelope rather than guess, and the batch consumer parks it on the DLQ with `X-DLQ-*` headers — acking and dropping it only where the DLQ is switched off for that table, since it can never insert on retry. Both outcomes increment `wavehouse_ingest_poison_total`, separated by its `disposition` label (`parked` / `dropped`).

### Client-Facing Format (SSE)

The same positional row, in a **narrower** body: a data frame carries `table_name`, `received_timestamp` and `row`, and neither `scope` nor `format` — those are envelope fields and do not cross to the client. The column list travels separately, in its own `event: schema` frame sent before the first row and again whenever the list drifts — though not guaranteed to re-announce after a gap-fill across a change ([#543](https://github.com/Wave-RF/WaveHouse/issues/543)) — rather than repeated on every event — see [`GET /v1/stream`](#get-v1stream--server-sent-events-stream) for the frame sequence. The announced list is the caller's **projected** columns (the role's allow/deny rules applied), so both it and the `row` it describes can be narrower than the envelope's — the row carries exactly one value per announced column, not per envelope column.

```json
{
  "table_name": "clicks",
  "received_timestamp": "2026-03-24T12:00:00.123456789Z",
  "row": ["/home", "signup", 42.5]
}
```

Three values, where the envelope above has four: this is the frame a role restricted to `page`, `button` and `score` receives, and its `event: schema` frame announces exactly those three.

## Dead Letter Queue (DLQ)

When ClickHouse **rejects** a batch insert (a value it cannot parse, a type mismatch, a table or column it does not have), the worker re-inserts the batch row by row: rows that succeed are acked, and only the rows ClickHouse rejects again are published to the tenant's own DLQ NATS stream (`DLQ_{tenant}`) under subjects `dlq.{tenant}.{table}` (the tenant the row was ingested under; `0` for a settings directory that holds the four files). This prevents infinite retry loops — those messages are ACKed from the main stream and moved to the DLQ for inspection. A ClickHouse that **cannot take** the insert — down, unreachable, timing out, overloaded, read-only, or refusing WaveHouse's credentials — never sends a row here: the batch stays in the tenant's ingest queue and is retried with backoff until it inserts (see [Ingest Pipeline](/ingest-pipeline#when-clickhouse-cannot-take-an-insert)). A batch whose tenant has no ClickHouse connection — one no longer served, or one no pool could be opened for (such as by the connection ceiling) — skips the row-by-row retry, which no row of it could pass, and is parked whole; only a served tenant whose DLQ is off for the table leaves it for redelivery, since a tenant no longer served has no switch to read. A second class lands here too: an envelope the worker cannot *read* at all — malformed JSON, an unknown **or absent** `format`, or `columns` and `row` that do not pair — is parked without ever reaching a table batch. **Two different body shapes land here, and a consumer must not assume one decoder.** A row that failed its INSERT is parked as the `EventMessage` envelope above. An envelope the worker could not *read* is parked as **its original bytes, verbatim** — `parkOnDLQ` republishes what arrived — so it is whatever the producer sent: malformed JSON, an envelope of an unknown `format`, or a v2 envelope whose `columns` and `row` do not pair. Being undecodable as an `EventMessage` is precisely why it was parked, so decode defensively and fall back on the `X-DLQ-Error` header, which names the reason. For an `INSERT` that failed it is ClickHouse's error, as in the worker's log and spans: the code, and the row and the column where ClickHouse names them. The row is counted within the `INSERT` that was refused, so for a row inserted by itself it is always row 1. The answer to the ingest request was sent before, and never holds it. For the first shape the body is the published `EventMessage` envelope (`{"table_name":…,"scope":"","received_timestamp":…,"format":…,"columns":[…],"row":[…]}` — the failed row is the `row` array, read against `columns`, its `DateTime`/`DateTime64` values exactly as published: ClickHouse's own rendering of the stored value, since chtypes already validated and coerced the record before it was ever published — see [Timestamp rendering](#timestamp-rendering), and with [`source`](#internal-wire-format-nats) on some events); the failure reason, table, and time travel in the `X-DLQ-Table` / `X-DLQ-Error` / `X-DLQ-Timestamp` message headers. Because chtypes catches the type and shape problems synchronously at ingest, a row that reaches this DLQ path is one ClickHouse later rejected rather than a record the in-process parse would have refused (a table `CHECK` constraint on a table whose own definition chtypes does not model ([#727](https://github.com/Wave-RF/WaveHouse/issues/727)), or a schema change between publish and insert); an outage only delays a row and never parks it.

Under [`mq.backend: nats`](/deployment#external-nats) the parked rows of every tenant go to one shared dead-letter stream instead, under `<prefix>.dlq.{tenant}.{table}`; the bodies and headers are the same.

Use `GET /v1/ops/dlq/stats` to monitor DLQ depth, per tenant (`?tenant=`).

## Generating a JWT for Testing

Needed whenever a caller must present a role — e.g. to reach an admin endpoint (role == `admin_role`) or any role beyond the policy `default_role`. The token must be signed with the tenant's `auth.jwt_secret` (or a key its `jwks_url` serves), both settings-directory keys, and must carry the role in its role claim (`auth.role_claim`, default `role`), plus the matching `aud` and `iss` claims when `auth.audience` and `auth.issuer` are set — a token without the role claim resolves to the policy `default_role`.

`"my-secret"` below stands for your settings directory's `auth.jwt_secret`. The seed `wavehouse bootstrap` writes (what `make dev` loads) and the compose quickstart's `deployments/compose/settings/config.json` both leave it empty, so no token validates until you set one — a settings key, so it reloads live — and sign with that value (see [Development — Validating tokens](/development#validating-tokens)).

```bash
# Using jwt-cli (https://github.com/mike-engel/jwt-cli):
jwt encode --secret "my-secret" '{"role": "admin", "exp": 9999999999}'

# Export for use with curl:
export TOKEN=$(jwt encode --secret "my-secret" '{"role": "admin", "exp": 9999999999}')
curl -X POST "http://localhost:8080/v1/ingest?table=clicks" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"page": "/home", "button": "signup", "score": 42.5}'
```
