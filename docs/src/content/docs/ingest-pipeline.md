---
title: "Ingest Pipeline"
description: "How the internal/ingest worker batches events per table into ClickHouse — goroutines, channels, timers, contexts, shutdown, the replay history, and the path to multi-instance scale."
cloudCta:
  body: "Moving from a PoC to a production deployment with multi-instance scale-out is real work. WaveHouse Cloud can do it for you, with the same open-source binary and SDKs."
---

This page is the deep-dive on `internal/ingest` — the worker that turns the stream of ingest events into batched ClickHouse inserts. The [Architecture](/architecture) page covers where it sits in the system; this page covers **how the code itself works** so contributors and reviewers can reason about (and safely change) it.

It is deliberately detailed: this is a hot, concurrency-heavy path, and the goroutine / channel / timer interplay is subtle.

## Responsibilities and files

| File | Contents |
| --- | --- |
| `worker.go` | `StartIngestWorker`, the `dispatchLoop`, `parseMsg` (+ `rejectPoison` for an envelope it cannot read), the per-tenant-table `tableBatcher`/`tableLoop`, `flushTable` (splits a batch per column list via `groupByColumns`, or hands the whole batch of a tenant with no ClickHouse connection to `parkBatch`) and `flushGroup` (bulk insert with a row-by-row isolation fallback when ClickHouse rejects the batch, or refuses a multi-row batch for its size — `chconn.Splittable`), `retryLater` (a batch ClickHouse could not take, handed back for a delayed redelivery), `insertToClickHouse` (into the batch's tenant's ClickHouse, `chconn.Pools.Target`; `send` posts one statement and reads the answer), `handleSuccess` (after `invalidate` bumps the tenant's cache namespaces — under every tenant on the same ClickHouse address and database, through the cache `internal/app` hands the worker, since they read the same tables — it records the batch on the replay history, `record`, and then acks it; see [The replay history](#the-replay-history)), `sendToDLQ`/`parkOnDLQ` |
| `insert_settings.go` | `insertSettings`, the ClickHouse settings each `INSERT` names so that a success means every row was stored and one batch is one block, `knowsBackground`, the `SELECT 1` ahead of an `INSERT` and what each pool answered to it, and `insertClass`, which says what a failed `INSERT` means for its rows — see [What a success from ClickHouse means](#what-a-success-from-clickhouse-means) |
| `trace.go` | The worker's spans: `IngestWorker.Flush` around one group's flush, linked to the first `mq.publish` span of each trace its rows came from (carried in the queue headers), and `clickhouse.insert` under it around each `INSERT` — see [Tracing a row](#tracing-a-row) |
| `write_metrics.go` | What the worker reports about its writes: `insert` times each `INSERT` (`wavehouse_ingest_insert_duration_seconds`) and sizes each bulk one (`wavehouse_ingest_batch_rows`, `wavehouse_ingest_batch_bytes`), `countFlush` records what asked for each batch's flush and whether the batch waited behind the table's previous one (`wavehouse_ingest_flushes_total{trigger, queued}`), `countRows` settles each row and its bytes in `wavehouse_ingest_rows_total` and `wavehouse_ingest_bytes_total`, and each isolation fallback counts in `wavehouse_ingest_isolations_total` — see [Ingest writes](/deployment#ingest-writes) |
| `backoff.go` | The retry backoff per ClickHouse pool: one outage backs off every table on it together, probing once per window; a failure of one table (read-only, too many parts or mutations, a missing grant) backs off that table alone — see [When ClickHouse cannot take an insert](#when-clickhouse-cannot-take-an-insert) |
| `compact.go` | `EncodeCompactRow` — renders one record as a `JSONCompactEachRow` line over the table's **insertable** columns, in declaration order. Serialization only: it validates nothing and judges no value |
| `dedupe_worker.go` | `StartDedupeWorker` — takes the records of tables with dedupe on off the dedupe stage, a dedupe shard at a time and in order: claims their ids in the dedupe store, publishes the ones not seen before to the ingest queue, commits, acks, and drops a duplicate. A window that does not go through, a record the ingest queue refuses as full included, is tried again in place under a backoff, holding its shard — see [The dedupe stage](#the-dedupe-stage) |
| `claims.go` | `ClaimShards` — over the external broker's shards, narrows the worker to this process's share: the membership lease, the per-tick assignment, handover by drain then release, the reset of a dead owner's shards at takeover, each shard's share of the `MaxHeld` budget of rows held, the halt that lets the worker write what it holds before a clean stop releases its shards, and the shard gauges. `ClaimUnits` does the same for the dedupe worker over the dedupe stage's dedupe shards; the stage (`StageIngest`, `StageDedupe`) names each one's membership leases, metrics and log lines. The behavior is in [Scaling ingest processes](/deployment#scaling-ingest-processes). |
| `assign.go` | `assignUnits` — rendezvous hashing capped at ⌈units/slots⌉, the same owners in every process for the same view |
| `types.go` | `EventMessage` wire format and the `BufferConsumerName` constant |

The pipeline is **insert-only**. (Upgrading across the v2 envelope? [Drain the queue first](/deployment#upgrading-across-the-v2-ingest-envelope).) The wire format carries `{table_name, scope, received_timestamp, format, columns, row}`: `row` is one `JSONCompactEachRow` line — a positional JSON array — and `columns` names its positions — the table's insertable columns, in declaration order (a `MATERIALIZED` or `ALIAS` column cannot be named in an `INSERT`, so it is not part of the row's contract). (`scope` is reserved and always `""` today.) Each NATS message is its own envelope, so the names ride along per record; where they are carried once is the `INSERT` the worker emits per group. The worker parses the envelope, groups a batch by column list, and bulk-`INSERT`s each group as `INSERT INTO … (cols) FORMAT JSONCompactEachRow` — schema validation already happened at the HTTP ingest handler, before publish. Non-insert mutations go through `POST /v1/ops/query` (admin-only) or an operator-authored [pipe that writes](/pipes#pipes-that-write).

## High-level shape

With the embedded broker each tenant's events are queued on a JetStream work-queue stream of its own, and one process holds one durable consumer on each tenant's stream (for `mq.backend: nats`, see [Scaling to multiple instances](#scaling-to-multiple-instances)), delivered into one handler, and fans events out to a goroutine per tenant table — the tenant is the subject's leading token. Each tenant's table batches independently and POSTs to ClickHouse over the HTTP interface (`JSONCompactEachRow`). When ClickHouse rejects a bulk insert the batch is re-inserted row by row, so a single poison row can't sink it: clean rows ack, and only the rows ClickHouse rejects again go to the dead-letter stream. When ClickHouse cannot take the insert at all — down, overloaded, read-only — nothing is dead-lettered for it: the batch goes back to the queue and is retried with backoff. The one exception is a multi-row batch refused for its size (too many partitions, the memory limit), which is first split row by row like a rejected one; if a row then fails any way but a rejection, that row and every row after it go back. A batch whose tenant has no ClickHouse connection — one no longer served, or one no pool could be opened for (such as by the connection ceiling) — skips the row-by-row retry, which no row of it could pass, and meets the dead-letter switch once, whole; a tenant no longer served has no switch to read, so its batch is parked. An envelope the worker cannot *read* — malformed JSON, an unknown row `format`, or columns and a row that don't pair — never reaches a table loop at all: `parseMsg` parks it on the same dead-letter stream, or, where the DLQ is off for the table, acks and drops it rather than redelivering a message that can never insert.

```mermaid
flowchart TB
    API["POST /v1/ingest"] -->|"publish ingest.TENANT.TABLE"| Stream

    subgraph NATS["Embedded NATS JetStream (in-process)"]
        Stream["INGEST_TENANT stream, one per tenant<br/>ingest.TENANT.><br/>work queue + DiscardNew"]
        Cons["buffer-consumer<br/>(durable, pull, one per tenant stream)"]
        History["HISTORY_TENANT stream<br/>hist.TENANT.><br/>max_age = gap window"]
        DLQ["DLQ_TENANT stream<br/>dlq.TENANT.TABLE"]
        Stream --> Cons
    end

    Cons --> D

    subgraph Worker["Ingest worker (one process)"]
        D["dispatchLoop<br/>(route by tenant + table)"]
        D --> TLa["tableLoop: clicks"]
        D --> TLb["tableLoop: events"]
        D --> TLc["tableLoop: ..."]
    end

    TLa -->|"JSONCompactEachRow POST"| CH[("ClickHouse")]
    TLb --> CH
    TLc --> CH
    TLa -.->|"written rows, then ack"| History
    TLa -.->|"poison rows"| DLQ
    D -.->|"unreadable envelope"| DLQ

    Stream -.->|"republish to live.TENANT.>"| Hub["live subscription<br/>(SSE fan-out)"]
    History -.->|"written rows"| Replay["replay, one per connection"]
    Stream -.->|"waiting rows, by direct get"| Replay
```

The ingest stream holds only what is not yet written: a row leaves it at its own ack, whatever the rows around it. What SSE clients gap-fill from is the history stream the worker writes, plus the rows still waiting on the ingest stream. With dedupe on, a record that carries a dedupe id is first published under `dedupe.TENANT.>` on the tenant's stage stream (`STAGE_TENANT`), and the dedupe worker publishes it to `ingest.TENANT.>` once its id has proved new (see [The dedupe stage](#the-dedupe-stage)). `mq.backend: nats` has the same layout, with partitions every tenant shares in place of a stream per tenant, and a history stream the operator owns (see [Scaling out](#scaling-to-multiple-instances) and [The replay history](#the-replay-history)).

:::note[Omitted columns on `Nullable` columns with a default]
Inserts also pin `input_format_null_as_default=1`. A positional row has one value per insertable column and no way to say "absent", so a field the record omitted rides as an explicit `null` in its slot. That setting turns the `null` back into the column's default for a **non-nullable** column, matching what omitting the key did under `JSONEachRow` — but on a `Nullable(T) DEFAULT …` column ClickHouse stores `NULL` whatever the setting says, because only an *absent* key ever took the default. So such a column now stores `NULL` where it previously took its default. Verified on ClickHouse 26.6.3.
:::

:::note[ClickHouse timestamp parsing]
Inserts pin `date_time_input_format=best_effort` — the server default since ClickHouse 26.5, but on older servers the `basic` default rejects the canonical RFC 3339 form's `Z` suffix ([#372](https://github.com/Wave-RF/WaveHouse/issues/372)). The ordinary spellings (zone-less date-times, 9–10-digit Unix-seconds strings) parse identically under both settings. (This is moot for anything an older build buffered: the upgrade deletes it — see [Upgrading across the v2 ingest envelope](/deployment#upgrading-across-the-v2-ingest-envelope).) Bare digit-strings of other lengths are the exception: `best_effort` reads them as ClickHouse's calendar/epoch shapes, where `basic` read a plain `DateTime` column's digit string of five or more digits as Unix seconds (shorter runs it rejected outright, where `best_effort` reads `"2026"` as a year): under `best_effort` `"20260711"` stores 2026-07-11, where `basic` stored 1970-08-23. `DateTime64` columns diverge the same way on calendar-shaped runs, and additionally whenever an epoch run's unit doesn't match the column scale (under `basic`, runs longer than 10 digits are ticks at the column's own scale; `best_effort` unit-detects 13/16/19-digit runs as ms/µs/ns). A producer relying on the old `basic` reading changes meaning as soon as this WaveHouse version is deployed — the pin, not a ClickHouse upgrade, is what flips the parse.
:::

## The journey of one event

```mermaid
sequenceDiagram
    participant P as POST /v1/ingest
    participant JS as JetStream
    participant CB as Consume callback (the tenant's)
    participant D as dispatchLoop
    participant TL as tableLoop
    participant CH as ClickHouse
    P->>JS: publish ingest.0.clicks (EventMessage)
    JS->>CB: deliver (prefetch up to mq.prefetch)
    CB->>D: msgChan channel send
    D->>D: parseMsg (validate envelope, route key = tenant + table_name)
    D->>TL: per-tenant-table channel send
    TL->>TL: add row#59; arm deadline timer on first row
    Note over TL: flush on bytes (ingest.max_batch_bytes) OR deadline (ingest.max_batch_wait_ms)
    TL->>CH: POST JSONCompactEachRow (flush goroutine)
    CH-->>TL: 200 OK
    TL->>JS: record the batch on the history stream (background, ackWg)
    TL->>JS: DoubleAck each row
    Note over JS: each acked row leaves the ingest stream#59; the history keeps its copy for the gap window
```

## Goroutine topology

The design rule is **single-owner state**: each piece of mutable batching state is touched by exactly one goroutine. The one shared exception is the retry backoffs (`backoff.go`), which every table loop and flush goroutine consults under their own locks: every flush takes them, and a row arriving costs one atomic load while no backoff is open and read-locked map lookups plus each backoff's mutex once one is — and a table that fails once and is never written again keeps one open. The one fan-in is at the top: each tenant's stream is delivered on a nats.go goroutine of its own, and they all send into the one `msgChan`, which is safe from all of them at once; everything from `dispatchLoop` down stays single-owner, and a full `msgChan` pauses every tenant's delivery (layer 2 below).

```mermaid
flowchart TD
    CB["Consume callbacks<br/>(one nats.go goroutine per tenant stream)"] -->|"msgChan (cap 2 × mq.prefetch)"| D
    D["dispatchLoop<br/>1 goroutine — owns the routing map<br/>the ONLY ctx watcher — tracked by wg"]
    D -->|"per-tenant-table chan (cap mq.prefetch)"| T1["tableLoop: clicks<br/>owns its batch + timer<br/>tracked by tableWg"]
    D --> T2["tableLoop: events<br/>tracked by tableWg"]
    T1 -->|"go (at most 1 in flight)"| F1["flush goroutine<br/>insert to ClickHouse"]
    F1 -->|"go"| A1["record, then ack goroutines<br/>DoubleAck — tracked by ackWg"]
    T2 -->|"go"| F2["flush goroutine"]
    F2 --> A2["record, then ack goroutines (ackWg)"]
```

Three `WaitGroup`s form a strict containment hierarchy, which is what makes shutdown correct (below):

- **`wg`** tracks the `dispatchLoop` goroutine.
- **`tableWg`** (owned by `dispatchLoop`) tracks the per-tenant-table `tableLoop`s.
- **`ackWg`** tracks the background `DoubleAck` goroutines, and the poison disposal (a DLQ publish *plus* a `DoubleAck`) that `rejectPoison` backgrounds from the dispatch loop.

## Why per table? The bug this design fixes

A single shared batch across all tables couples them: a high-volume table can trip the size trigger and strand a low-volume table's rows in a batch that then waits for the time trigger, and vice-versa. Routing each table to its own `tableLoop` gives every table an **independent** size trigger and timer, so one table's traffic never delays another's. (`dispatchLoop` does no batching itself — it parses the envelope, pairs `columns` with `row`, and picks the route key; an envelope it cannot read never reaches a `tableLoop`.)

## The `tableBatcher` state machine

Each `tableLoop` owns a `tableBatcher`. It has exactly two flush **triggers** — the batch's rows' JSON reaching the tenant's `ingest.max_batch_bytes` (checked in `add`) and the `ingest.max_batch_wait_ms` deadline timer, both read from the tenant's [settings](/settings-directory#ingest) at the batch's first row — plus a rule that **at most one insert runs per tenant table at a time** ("coalescing"). A flush *completing* is **not** a trigger.

The `flushing` channel signals "an insert is in flight" (it is `nil` when idle — and receiving from a `nil` channel blocks forever, so the loop's `<-flushing` arm is automatically inert while idle). The `queued` field **latches** the first trigger that fires while an insert is already running (the one `wavehouse_ingest_flushes_total` then counts the deferred flush under, with `queued` `true`), so the deferred flush runs the moment the slot frees.

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Accumulating: first row (arm timer)
    Accumulating --> Accumulating: add (under max_batch_bytes)
    Accumulating --> Flushing: size or timer — flush
    Flushing --> Flushing: add (fresh batch)
    Flushing --> FlushingQueued: size or timer — latch
    FlushingQueued --> FlushingQueued: add
    Flushing --> Accumulating: done — rows remain
    Flushing --> Idle: done — empty
    FlushingQueued --> Flushing: done — deferred flush
```

Two consequences worth internalizing:

- **`ingest.max_batch_bytes` is a "try to flush" threshold, not a hard cap.** If rows keep arriving while a flush is in flight, the next batch coalesces and can exceed it, flushing as one larger insert when the slot frees. That is *good* for ClickHouse part pressure (bigger batches when hot) and is bounded upstream by `mq.max_ack_pending`.
- **A partial leftover after a size flush waits for its own size/timer.** When a batch flushes and the rows that arrived meanwhile remain, those rows do **not** flush just because the first insert finished — they wait for their own byte target or timer. The `queued` latch is also what prevents a stranding bug: if the leftover's timer fires *during* the in-flight insert, the latch remembers it so the rows still flush when the slot frees (rather than the tick being silently lost).

### Why there are no data races

When a flush starts, the batcher hands the goroutine a **private snapshot**:

```go
rows, lim, ok := b.batch, b.limits, b.ok  // snapshot the slice header and the batch's limits
b.batch, b.bytes = nil, 0                 // fresh batch here; appends allocate a new backing array
go func() { b.w.flushTable(ctx, b.table, rows, lim, ok, trigger, waited) }()  // trigger: what asked for this flush; waited: whether it was latched behind the previous one
```

The flush goroutine only ever touches `rows`, its copies of the limits, and the worker's concurrency-safe collaborators (HTTP client, cache, `ackWg`, the backoffs); it never touches `b.batch`, `b.bytes`, `b.limits`, `b.ok`, `b.timer`, or `b.flushing`. Those are touched solely by the `tableLoop` goroutine, which rewrites the limits at the next batch's first row while this flush may still be running — which is why they are passed as copies. `b.batch = nil` (rather than `b.batch[:0]`) is load-bearing — reusing the array would let new appends overwrite rows the flush is still reading. The race detector (`go test -race`) guards this.

## Contexts

The signal context cancels `app.Run`'s errgroup context, which cancels `workerCtx` — the worker's stop signal. Two more are immune to it by construction: `flushCtx` is `context.WithoutCancel(workerCtx)`, and the drain deadline each component builds is rooted in `context.Background()`. Each has one job.

```mermaid
flowchart TB
    PC["signal ctx<br/>(main, WithCancel + signal.Notify)"] -->|"SIGINT/SIGTERM cancels"| RC["run ctx<br/>(app.Run's errgroup)"]
    RC --> WC["workerCtx<br/>(child — the STOP signal)"]
    WC -->|"context.WithoutCancel"| FC["flushCtx<br/>(values only; never canceled)"]
    WC -.->|"only dispatchLoop watches Done()"| D[dispatchLoop]
    FC -.->|"passed down; never watched"| TL["tableLoops + flushes"]
```

- **`workerCtx`** is the stop signal. **Only `dispatchLoop` watches it.** Every downstream goroutine stops via channel-close instead, which gives a deterministic drain with no select race that could abandon buffered rows.
- **`flushCtx` = `context.WithoutCancel(workerCtx)`** carries values but is never canceled. A flush that has started must finish, so data already written to ClickHouse gets acked rather than redelivered. Each of its `INSERT`s is bounded by the tenant's [`clickhouse.insert_timeout`](/settings-directory#clickhouse); shutdown bounds the *wait* for it with a deadline.
- Each component that drains builds its own **shutdown-deadline context** (`App.shutdownContext` in `internal/app`, `server.shutdown_timeout`), rooted in `context.Background()` so it survives `workerCtx` being canceled. The ingest worker's and the API server's run concurrently, so the drain phase is bounded by one timeout, not their sum.

The principle: **`ctx` cancellation is the stop mechanism for long-running loops; `Close()`/stop-funcs are the mechanism for resources.**

## Tracing a row

The HTTP handler publishes each window of a request's rows (up to 256) under one `mq.publish` producer span, a child of its request's span (`mq.StartPublishBatch`), and `internal/mq` writes that span's W3C trace context into each row's queue headers and reads it back onto the delivered message's `Ctx`, on the worker's consumer path as on the hub's. The worker starts no span per row: a batch holds rows from many requests, so one span cannot have them all as its parent. Instead, `flushGroup` opens `IngestWorker.Flush` as a root span of its own and **links** it to the first publish span of each distinct trace whose rows the group holds, so a request of many rows does not take every link (usually one trace per request; requests that joined one caller's trace share one link; `producers` counts the traces, and the first 128 are linked), with `tenant`, `table` and `rows` as attributes, and `insertToClickHouse` opens `clickhouse.insert` as its child around every `INSERT`, the row-by-row isolation ones included, with the database attributes and `rows`. A flush handed back for retry and an `INSERT` that fails, refused by ClickHouse or ClickHouse unreachable or timed out, end their span with the error recorded. The cache invalidation after a successful insert runs under the flush span too. So in a tracing backend a request's trace ends at its publish, and the flush that wrote its rows is one link away, whichever process ran it, as long as both were sampled: the flush is a trace of its own, sampled at `otel.traces.sample_rate` on its own, so below `1.0` either end of a link may be missing ([#774](https://github.com/Wave-RF/WaveHouse/issues/774)).

## Lifecycle and shutdown

Startup: `StartIngestWorker` creates the consumer, builds the worker, and launches `dispatchLoop`. It returns a `stopFunc` closure that the app's ingest-worker component holds and calls once the run context is canceled; `app.Run` does not return until that drain has finished. It also returns a `failed` channel, which carries at most one error if the worker ends on its own — see [When the consumer dies](#when-the-consumer-dies).

Shutdown drains **bottom-up through the containment hierarchy**, under the ingest-worker component's own `server.shutdown_timeout` deadline (the API server's drain takes another, concurrently):

```mermaid
sequenceDiagram
    participant M as app: ingest-worker component
    participant SF as stopFunc
    participant D as dispatchLoop
    participant TL as tableLoops
    participant A as ack goroutines
    M->>M: run ctx canceled (SIGTERM via app.Run) → shutCtx (deadline)
    M->>SF: stop(shutCtx)
    SF->>D: workerCancel() → ctx.Done fires
    D->>TL: close every per-tenant-table channel
    TL->>TL: drain buffered rows, await in-flight insert, final flush
    TL-->>D: tableWg drains
    D->>A: ackWg.Wait()
    A-->>D: background acks drained
    D-->>SF: dispatchLoop returns → wg drains
    SF-->>M: waitOrDeadline returns nil (or deadline error)
```

Why this ordering is correct: every `ackWg.Add` happens either inside a `tableLoop`'s lifetime **or on the `dispatchLoop` goroutine itself** (`rejectPoison`, reached from `parseMsg`), and `dispatchLoop` is the goroutine that `Wait`s — so no `Add` can race the `Wait` on either path. The `tableLoop` ones all complete before `tableWg.Wait()` returns — which means `dispatchLoop` can safely `ackWg.Wait()` afterward with no `Add` racing `Wait`. The old code relied on "flush runs synchronously" for this; the hierarchy makes it structural instead.

If the deadline fires first, `waitOrDeadline` returns the deadline error and the in-flight goroutines are abandoned — the process is exiting anyway, and anything un-acked is redelivered on the next boot (at-least-once).

Messages still sitting in `msgChan` or the consumer's prefetch buffer at shutdown are **not** flushed; they are simply redelivered next boot. Graceful shutdown flushes the in-hand per-tenant-table batches, not the entire in-flight pipeline.

### When the consumer dies

Delivery can end underneath a running worker: the durable consumer is deleted, or the MQ connection closes. The broker client reports either only through an asynchronous error callback and then stops delivering — no message ever arrives to say so, so a loop that only watches `msgChan` would wait forever while the API kept accepting events nothing writes. `mq.Consumer.Consume` therefore returns a `failed` channel next to `stop` (`mq.ErrDeliveryEnded`, wrapping the broker's reason), and `dispatchLoop` selects on it beside `ctx.Done()` and `msgChan`. On a failure it runs the same bottom-up drain as a shutdown — the rows already in hand are flushed and acked, not abandoned — and then reports the error on the worker's own `failed` channel. A consumer that cannot start at all takes the same path.

The worker does not try to revive the consumer. The app's ingest-worker component returns the error from `app.Run`, which stops every other component and exits non-zero, the same way any failed component does; with the embedded broker the supervisor's restart recreates the durable consumer at boot, and everything unacked is redelivered (at-least-once). Under `mq.backend: nats` WaveHouse never creates the durable: the restarted process waits `mq.nats.topology_wait` for the operator to recreate it, then refuses to boot naming it. Passing conditions the client also reports through that callback (a missed heartbeat) are logged at `WARN` and do not end the worker; a consumer leadership change, and a pull refused because another process holds the shard's pin, are logged at `DEBUG`. With the embedded broker (`DontListen`, no external client that could delete a durable) this path is hard to reach. A tenant's queue, opened at runtime, that the consumer cannot join is not a way in: the broker keeps that queue closed to the tenant's publishes, which answer `503` until a reload or a publish joins the consumer, and the worker goes on delivering every other tenant's rows. Under `nats` it is reachable: an operator deleting one of the configured shard durables, or a connection closed for good. The end of a removed partition's delivery, or of a durable past a lowered V (see [Choosing and changing N](/deployment#choosing-and-changing-n) and [Choosing and changing V](/deployment#choosing-and-changing-v)), only stops draining it.

## What a success from ClickHouse means

The worker acks a batch when ClickHouse answers its `INSERT` with success, and an acked row is gone from the queue. The settings profile of the ClickHouse user can make ClickHouse answer with success for rows it did not store. So each `INSERT` names the settings below in its URL, where they win over the profile (`insertSettings`). All rows of the table but the last are there so that a success means that every row is stored. The last is there so that one batch is stored as one block:

| Setting | Sent as | What another value in the profile would do |
| --- | --- | --- |
| `async_insert` | `0` | `1` with `wait_for_async_insert = 0` answers before the rows are stored, and nobody hears of a later failure. With either value it merges `INSERT`s that arrive together, so one refused row fails another worker's good batch too |
| `wait_for_async_insert` | `1` | `0` answers before the rows are stored on a table with [`async_insert = 1` of its own](/configuration#settings-of-the-ingest-user), which the row above does not turn off |
| `input_format_allow_errors_num`, `input_format_allow_errors_ratio` | `0` | Leaves out up to that many rows, or that share of them, that ClickHouse cannot read |
| `timeout_overflow_mode` | `throw` | `break` stops at `max_execution_time` and leaves out the rows not read by then |
| `send_progress_in_http_headers` | `0` | `1` can send the `200` before the `INSERT` has run, so a later failure comes behind a success |
| `insert_deduplication_token` | empty | One token for every `INSERT` makes each after the first a duplicate, on a table with block deduplication |
| `run_query_in_background` | `0`, on ClickHouse 26.8 and later | `1` answers before the `INSERT` has run, and nobody hears of a later failure |
| `min_insert_block_size_rows`, `min_insert_block_size_bytes` | `1048449`, `268402944` | A small value can store one batch as several blocks. WaveHouse expects the server to keep an insert's rows together as sent, so leave `use_strict_insert_block_limits` (ClickHouse 26.4 and later) off, as it is by default |

The answer to an `INSERT` is a success if its status is below `300` and it carries no ClickHouse exception. An exception behind a `200` is handled as that exception. A `301`, `302` or `303` would send the request on without its rows, so it is a failure, and the rows go back to the queue; a `307` or `308` is followed. For a `Distributed` table, a success means that ClickHouse has the rows, not that [its shards do](/configuration#settings-of-the-ingest-user).

**Whether it is ClickHouse that answers is settled before an `INSERT`, not after one.** After an `INSERT` it is too late to doubt the answer, because ClickHouse may have stored the rows. The worker sends a `SELECT 1` with `run_query_in_background = 0` and remembers a success or an `UNKNOWN_SETTING` for one minute for the pool, which is a ClickHouse address, user and database. After any other answer the next attempt asks again. Each ingest process asks for itself. Flushes of a pool that need the answer at the same time share one `SELECT 1`.

- **A success with an `X-ClickHouse-Query-Id` or `X-ClickHouse-Summary` header:** the pool's `INSERT`s are sent, with `run_query_in_background = 0`.
- **`UNKNOWN_SETTING`:** it is a ClickHouse that does not know the setting (those before 26.8 do not, 26.8 and later do) and cannot run an `INSERT` in the background either. The pool's `INSERT`s are sent without it. The exception in the text shows that ClickHouse answers, so the headers may be missing here.
- **Anything else**, such as an answer without those headers, a `301`, `302` or `303` redirect, another exception or a lost connection: no row is sent. The rows go back to the queue under the backoff below, and the `WARN` has the reason.

If a server refuses the setting on an `INSERT`, because an older one answers at the address by then, it has stored nothing. The worker sends the `INSERT` once more without the setting, and leaves it out for the pool for the next minute.

**Rows can be lost while two ClickHouse versions answer at one address.** This takes servers that know `run_query_in_background` (26.8 and later) and servers that do not (before 26.8) behind one address, and a profile that turns the setting on. An `INSERT` that is sent without the setting can then reach a newer server and run in the background. If it fails there, nobody hears of it, and its rows are lost, as before WaveHouse sent the setting. Until every server is on the newer version, set `run_query_in_background = 0` for the user on the newer servers, or remove the setting from the profile.

**A profile that forbids one of the settings** (`CONST`, a `MIN` or `MAX` that excludes the value, or `readonly`) makes ClickHouse refuse every `INSERT` while the profile's own value differs from the one sent. No row is lost or parked: the rows wait in the queue under the backoff below, and the `WARN` has ClickHouse's message, which names the setting. Allow the setting to change, or give it the value in the table.

**`max_execution_time` stays the operator's.** WaveHouse does not override it. When it stops a table's `INSERT`s, the rows go back to the queue under the backoff. After three flushes of the table in a row that ended so, a `WARN` names the table and the setting, and again after every three more.

**ClickHouse's block deduplication can drop a batch that equals an earlier one.** A replicated table, or one with `non_replicated_deduplication_window` set, then stores nothing and reports the rows as written, so they leave the queue and nothing is logged. That needs a batch of exactly the same rows, so it can happen only to rows without a time or an id that tells them apart. `deduplicate_insert = 'disable'` in the profile turns it off, or `insert_deduplicate = 0` on a ClickHouse without that setting (25.8 has none, and in 26.3 and later `deduplicate_insert` overrides `insert_deduplicate`).

## When ClickHouse cannot take an insert

A failed insert is classed by `insertClass` before anything else happens to it. That is `chconn.Classify` (`internal/chconn/errclass.go`), except that a setting ClickHouse does not know or the profile forbids is `Denied`, and that a failed [`SELECT 1` ahead of the `INSERT`](#what-a-success-from-clickhouse-means) is never `Rejected`. The class is needed because the HTTP status does not tell a rejected row from a ClickHouse that cannot take work — a row it cannot parse is a `400` and an unknown table a `404`, but a server out of memory, and many a rejected row, are a `500` — so the exception code decides:

| Class | What it covers | What the worker does |
| --- | --- | --- |
| `Rejected` | Any ClickHouse exception code outside the `Unavailable` and `Denied` lists (in full: `unavailableCodes` and `deniedCodes` in `internal/chconn/errclass.go`, plus the two setting codes in the `Denied` row — the `Unavailable` row below is abridged): `CANNOT_PARSE_*`, `TYPE_MISMATCH`, `INCORRECT_DATA`, `UNKNOWN_TABLE`, `NO_SUCH_COLUMN_IN_TABLE`, …; also a `413` from a proxy | Row-by-row isolation; the rows rejected again go to the DLQ (or, with `dlq.enabled` off, stay unacked) |
| `Unavailable` | Connection refused/reset, DNS, timeouts (the client's and `TIMEOUT_EXCEEDED`/`SOCKET_TIMEOUT`), `NETWORK_ERROR`, `TOO_MANY_SIMULTANEOUS_QUERIES`, `SERVER_OVERLOADED`, `QUOTA_EXCEEDED`, `MEMORY_LIMIT_EXCEEDED`, `TOO_MANY_PARTS`, `READONLY`, `TABLE_IS_READ_ONLY`, `NOT_ENOUGH_SPACE`, `KEEPER_EXCEPTION`, `ALL_CONNECTION_TRIES_FAILED`, lost replicas and quorum, `UNKNOWN_STATUS_OF_INSERT`, …; a `502`/`503`/`504`/`429`/`408` with no exception code | Retry with backoff; never dead-lettered. Not isolated, except a multi-row batch refused with `TOO_MANY_PARTS` or `MEMORY_LIMIT_EXCEEDED`, which is split first (below) |
| `Denied` | `AUTHENTICATION_FAILED`, `ACCESS_DENIED`, `UNKNOWN_USER`, `WRONG_PASSWORD`, `REQUIRED_PASSWORD`, `IP_ADDRESS_NOT_ALLOWED`, `DATABASE_ACCESS_DENIED`, `USER_EXPIRED`; for the worker's `INSERT` also `UNKNOWN_SETTING` and `SETTING_CONSTRAINT_VIOLATION`; a `401`/`403`/`407` with no code | Retry with backoff — the credentials, grants or settings profile are wrong, not the rows |
| `Unknown` | No exception code and no recognizable transport failure (a bare `500` from something that is not ClickHouse, a TLS setup error) | Retry with backoff — nothing says a row was judged |

The line is drawn at the exception code. A code means ClickHouse was up and read the request, and nearly all of its several hundred codes are verdicts on what it read, so an unlisted code — including one added by a future ClickHouse — is `Rejected`: the row is parked, not lost, and a retry storm on a row that can never insert would hold a share of its tenant's `mq.max_ack_pending`, which every table of the tenant shares, for as long as it went on. No code means ClickHouse never judged anything, so isolating the batch would only multiply the requests and dead-lettering it would park good rows. Schema drift — a table dropped or a column removed between publish and insert — is `Rejected` for the same reason: the row cannot insert into the table as it now is, and the DLQ keeps it rather than retrying it forever (reading parked rows back is [#237](https://github.com/Wave-RF/WaveHouse/issues/237)). `Denied` is retried rather than parked because a fix (a grant, a settings profile that allows the settings WaveHouse sends, or a corrected `clickhouse.username` or `clickhouse.password` and a reload) makes every row of the batch insert as it is.

Two `Unavailable` codes can be earned by a batch's size alone, each of its rows inserting on its own (`chconn.Splittable`): `TOO_MANY_PARTS` is also what ClickHouse answers for a batch spanning more partitions than `max_partitions_per_insert_block` (100 by default), and a large batch can exceed the memory limit (`MEMORY_LIMIT_EXCEEDED`) where a single row would not. A multi-row batch refused with either is split row by row, like a rejected one — ClickHouse's own Distributed async inserts split a batch on the same codes. Each row that inserts is acked. If a row fails any way but `Rejected` — typically the first row, failing the same way, because the server itself is the problem — isolation stops there as it does for an outage (below): the batch goes back to the queue under the backoff, at the cost of one extra request. A one-row batch is not split again.

A batch that is neither `Rejected` nor split is handed back to the queue with `mq.Message.NakWithDelay` (`retryLater`), counted one per row each time it is handed back by `wavehouse_ingest_retries_total{table, reason}` (`reason` is `unavailable`, `denied` or `unknown`, `backoff` for rows turned away without a try, `unconfigured` for the rows of a served tenant with no ingest limits adopted, or `deadline` for the rows a flush ran out of time for, both below). The delay comes from `backoff.go`, one backoff per ClickHouse pool — the target's URL, user and database, so every table of every tenant sharing that URL, user and database waits together (tenants on the same server under another database or user back off, and probe, on their own): 1 s doubling to the tenant's [`ingest.retry_backoff_max`](/settings-directory#ingest) (30 s in the seed; on a pool tenants share, a window opens under the cap of the tenant whose flush met the failure and is cut to the smaller cap of any tenant whose rows meet it), each delay jittered down to half so the tables of one outage do not come back in step. While the window runs, a flush for any table on that pool makes no request, and a row that arrives is handed straight back rather than buffered, so an outage's backlog waits in the queue, not in the worker; when it elapses one flush probes — rows that arrive meanwhile are handed back with a delay of at least half a second, since a probe to a server dropping packets can take the whole `clickhouse.insert_timeout` — and any answer that is not an outage — a success, or a rejected row — closes it. A failure ClickHouse reports for **one table** — `TABLE_IS_READ_ONLY`, `TABLE_IS_PERMANENTLY_READ_ONLY`, `TOO_MANY_PARTS`, `TOO_MANY_MUTATIONS`, and `ACCESS_DENIED`, which is usually a grant missing on that table (`chconn.TableScoped`) — backs off that table alone, on its own backoff: the server answered, so its other tables keep inserting — until the failing table's waiting rows fill its tenant's `mq.max_ack_pending` (below) — and their successes do not close the failing table's backoff. The outage is logged at `WARN` when it starts and at most every 30 s while it lasts, and at `INFO` when ClickHouse takes inserts again. If ClickHouse cannot take a row in the middle of row-by-row isolation — it stops answering, or answers with any class but `Rejected` — isolation stops there: the rows already inserted stay acked, the rows already rejected stay parked, and the row that met the outage and every row after it go back to the queue.

**A flush stops ahead of the ack wait.** The queue redelivers a row it has not seen acked within `mq.ack_wait`, and a row redelivered while its `INSERT` runs is written twice. A flush can run more than one `INSERT` (one per column list, one per row in isolation), and a batch whose trigger fired during the table's previous flush starts only when that flush ends. So each flush has a deadline: the time this process received its batch's oldest row, plus `mq.ack_wait`, less a margin: a tenth of it (at most 5 s), plus the 5 s the history write may take, 10 s at the default. Every `INSERT` of the flush, row-by-row isolation included, runs under `clickhouse.insert_timeout` or the time left, whichever is less (`flushDeadline`, `insertBy`).

- **What the deadline counts.** Because it counts from receipt, it includes the time a row waits inside the worker, both before the batcher takes it and while its batch fills. Under `mq.backend: nats` the receipt is the fetch, so a row's wait in the consumer's own queue is counted too. Under `embedded` it is the moment the NATS client hands the row to the worker, so a row the client fetched ahead of a busy worker has already used part of the margin.
- **What the margin is for.** The broker's ack wait started when it delivered the row, slightly before the receipt, and the ack after the last `INSERT` takes time too: that is the tenth. Between a batch's `INSERT` and its acks the worker also records the batch in the [replay history](#the-replay-history), which a history that does not answer holds for up to 5 s: those 5 s are in the margin whole, so the acks, not only the `INSERT`s, stay ahead of the ack wait. The flush is sure to stop before the queue redelivers only while the row's trip from the broker and the ack together take less than the tenth.
- **At the deadline.** The rows the flush has not written go back to the queue with no delay, counted under `reason="deadline"` and logged at `WARN`. So do the rows of an `INSERT` that timed out on the time left: that `INSERT` is recorded under `result="deadline"` in `wavehouse_ingest_insert_duration_seconds`, and may have landed all the same (below). The rows already written stay acked and the rows already rejected stay parked. Nothing failed, so no backoff opens: the rows come back into a batch with an ack wait of its own.
- **The first `INSERT` and the adoption-time rule.** The rule keeps a batch's wait plus one `INSERT` under the same limit, `mq.ack_wait` less the margin. Its slack (the limit less the sum) also has to cover the oldest row's wait before the batcher took it, the timer, and the start of the flush. While it does, a batch that did not wait for its flush gets its whole `clickhouse.insert_timeout` for its first `INSERT`, and a ClickHouse that hangs is timed out as an outage, with backoff. A sum set just under the limit leaves almost no slack, and a worker holding rows back (its tables' loops busy) uses up more of it: that `INSERT` is then cut short, and a hang ends at the flush's deadline, its rows handed back under `deadline` with no backoff.

A steady `deadline` rate means flushes are taking longer than the ack wait allows: look at `wavehouse_ingest_insert_duration_seconds` and at the share of flushes that waited (`wavehouse_ingest_flushes_total{queued="true"}`), and lower `ingest.max_batch_bytes` or raise `mq.ack_wait`.

Rows waiting out an outage stay unacked in their tenant's ingest stream, where an SSE replay still finds them whatever their age, and they count toward that tenant's `mq.max_ack_pending`: a long outage fills each affected tenant's stream to its `mq.max_bytes_gb` and that tenant's ingest answers `503` — backpressure, with nothing lost and nothing parked. The rows of a failure of one table hold only their own space in the stream: the tenant's other tables' rows leave it as they are written ([#653](https://github.com/Wave-RF/WaveHouse/issues/653)). They do count toward `mq.max_ack_pending`, so a failure that lasts — a missing grant, a permanently read-only table — suspends delivery for every table of that tenant once its waiting rows reach that number, and the tenant's other tables stop inserting until it is fixed. A batch whose tenant has no ClickHouse connection at all is a different case and keeps its own rule (`parkBatch`, above). So is a served tenant with no ingest limits adopted — its `ingest.max_batch_wait_ms` and `clickhouse.insert_timeout` refused against `mq.ack_wait` when its folder was adopted, with none to keep ([Ingest](/settings-directory#ingest)): its ingest keeps accepting rows, and the worker hands each one back for one `mq.ack_wait` (`reason="unconfigured"`) rather than parking good rows, until a reload adopts valid limits. This paragraph describes the embedded broker; under `mq.backend: nats` rows waiting to be retried stop no other table, since a configured shard durable has no cap on unacked rows (one a lower N or V left behind keeps the cap it had until it is taken off), an insert that hangs slows its shard alone, and a full partition refuses every tenant in it (see [Limits that differ from the embedded queue](/deployment#limits-that-differ-from-the-embedded-queue)).

A retry does not keep arrival order, and it can insert a row twice. Rows handed back return after their delay mixed in with rows that arrived since, so after an outage a table's rows reach ClickHouse out of the order they were ingested. (Under `mq.backend: nats` WaveHouse lengthens the delay it asks the NATS server for: doubled for each delivery the row has had after its first, up to five minutes (a longer one asked for is kept), then up to as long again, so a long outage's backlog is not delivered again every few seconds or all at once, and asks the NATS server for the waiting rows as soon as the backoff on their ClickHouse closes; see [Limits that differ from the embedded queue](/deployment#limits-that-differ-from-the-embedded-queue).) A plain `MergeTree` sorts every part by its `ORDER BY` key, so no query sees the order; it matters where insert order picks the winner — a `ReplacingMergeTree` without a version column keeps the last row inserted, and a `CollapsingMergeTree` expects a cancel row after the row it cancels. Give such a table a version column the producer sets in the record (`ReplacingMergeTree(ver)`, or `VersionedCollapsingMergeTree`) — not an insert-time `DEFAULT now64()`, which stamps a delayed retry later than the rows that overtook it. And a retried failure can follow an INSERT ClickHouse did commit — the insert's `clickhouse.insert_timeout`, or the shorter time a flush near its deadline left it, a connection reset or EOF after the body was sent, `UNKNOWN_STATUS_OF_INSERT` — so delivery after one of them is at-least-once: the first attempt may have landed, and because the retried rows come back regrouped with newer ones, ClickHouse's insert deduplication does not match them. Nor does `dedupe.enabled`, which drops a repeated publish at the dedupe stage, ahead of the ingest queue.

## The dedupe stage

With [deduplication](/settings-directory#deduplication) on for a table, a record that carries a dedupe id does not go straight to the ingest queue. The ingest handler publishes it to the dedupe stage (`mq.Stage`), a queue ahead of the ingest queue, with its id and its retention in headers (`Wh-Dedupe-Id`, the id base64url-encoded without padding so that the broker's trimming of header values cannot change it, or, for an id too long to store verbatim, the SHA-256 the store keeps in its place, so the header stays small, and `Wh-Dedupe-Retention`), and answers without consulting the dedupe store. The dedupe worker (`dedupe_worker.go`, `StartDedupeWorker`), which the `dedupe` [role](/configuration#process-roles) runs, takes the records off the stage a window of up to 256 at a time, and takes each window through four steps: it claims the window's ids in each tenant's dedupe store (`Reserve`), publishes the records whose ids are new to the ingest queue, each under its idempotency key, commits the claims, and acks the window. A duplicate is acked and dropped. Nothing tells the client which of its records were duplicates: the check is asynchronous, and the request does not wait for it. A record reaches SSE subscribers, the replay history and ClickHouse only after it has passed dedupe, since all three are fed from the ingest queue.

The stage is split into dedupe shards, [`dedupe.shards`](/configuration#dedupe) of them. A tenant's table belongs to one shard, by a fixed hash of the tenant and the table (`dedupe.ShardOf`), and the worker keeps a lane per shard, drained by one goroutine, so a shard's records are deduped in the order they were delivered. A step that does not go through is tried again in place: when the store cannot answer, when another claim holds one of the window's ids, when the ingest queue refuses a record as full or cannot be reached, or when the commit fails, the worker keeps the window, waits out a backoff (250 ms, doubling to 30 s, and at most a second while another claim holds an id) and tries the same window again. It does not skip ahead and hands nothing back to the stage: order within a dedupe shard has no exception. So a dedupe store that is slow or away delays the records of its shard and fails no ingest request for as long as the stage has room, and under `mq.backend: nats`, where each dedupe shard is delivered on its own, a shard that is held holds back no other shard. A shard's lane is shared by every tenant with a table in that shard, so other tenants' records in the held shard wait with it on either broker. On the embedded broker a tenant's stage is one queue delivered in order, so the tenant whose records fill the held lane, the 256 it queues behind a window of up to 256, has its tables in other shards held too; other tenants' tables in other shards are not held. An ingest queue that refuses a record as full holds the shard in the same way as a store that cannot answer. What is full is one tenant's queue on the embedded broker, and a partition or one table's cap in it under `mq.backend: nats`, and the shard's other tables could still be published, but nothing behind the refused record in the shard is published ahead of it, other tables' records included: dedupe keeps a shard's order before anything else. So one tenant's full ingest queue holds every table of its dedupe shard, which at `dedupe.shards: 1` is every tenant with dedupe on, until the queue has room. The records wait on the dedupe stage, and when the stage fills, records that carry a dedupe id are answered `503` with `Retry-After: 30`. Each failed try of a window counts once in `wavehouse_dedupe_retries_total{reason}` under `store`, `in_flight`, `queue_full`, `publish` or `commit`, so a window held through an outage counts once for every try, and each record the worker settles counts in `wavehouse_dedupe_records_total{result}`: `unique`, `duplicate`, or `undeduped` for a record published without a check because its tenant's dedupe was switched off by the time the worker took it.

On the embedded broker the stage is a stream of each tenant's own, `STAGE_<tenant>`, holding `dedupe.<tenant>.>`: a work queue that refuses new records when it is full and republishes nothing to the live feed, under a durable of its own (`dedupe-consumer`). It is capped at a tenth of the tenant's `mq.max_bytes_gb`, on top of the budget, as the history and the dead-letter stream are, so the records waiting on it never take room on the ingest stream. A full stage refuses that tenant's records that carry a dedupe id with `503` and `Retry-After: 30`, and its ingest queue is not affected. Under `mq.backend: nats` it is the dedupe stream, which has a pinned-client durable per dedupe shard (see [Scaling to multiple instances](#scaling-to-multiple-instances)).

## Backpressure and durability knobs

Several layers throttle the pipeline, inner to outer:

1. **`batch`** flushes at the tenant's `ingest.max_batch_bytes` of row JSON, or after its `ingest.max_batch_wait_ms` ([settings directory](/settings-directory#ingest)).
2. **`msgChan`** (cap twice `mq.prefetch`) — when full, the consume callback blocks and delivery pauses.
3. **`mq.prefetch`** — nats.go's client-side prefetch buffer in front of `msgChan`, shared by the tenants' streams (at least one message each); boot config, see [Message Queue](/configuration#message-queue-nats).
4. **`mq.max_ack_pending`** — the server suspends a tenant's delivery once this many of its messages are delivered-but-unacked; no other tenant's delivery waits on it. The outermost in-memory bound, and a per-tenant one: while ClickHouse stalls, the worker can hold up to `mq.max_ack_pending` rows for every tenant served, so its memory grows with the key and with the tenants; boot config too.
5. **`MaxBytes` + `DiscardNew`** on each tenant's stream (its `mq.max_bytes_gb` in the [settings directory](/settings-directory#message-queue), resized in place on reload) — when it fills (e.g. ClickHouse is down so nothing is acked), that tenant's new publishes are rejected and the API returns 503. The tenant's dedupe stage is a stream of its own, at a tenth of that budget on top of it: when it fills, the tenant's records that carry a dedupe id are rejected the same way, and its ingest stream is not affected. Steps 4 and 5 are the embedded broker's; under `mq.backend: nats` a shard slows to what keeps its pin at its share of the process's `mq.max_ack_pending` budget of unsettled rows (an even share over its shards, never under twice `mq.prefetch`, or `mq.max_ack_pending` if that is smaller: at the defaults a process with more than a hundred shards holds 1,000 per shard), which pauses every table in that shard, and a full partition refuses every tenant in it (see [Limits that differ from the embedded queue](/deployment#limits-that-differ-from-the-embedded-queue)).

| Knob | Default | Meaning / invariant |
| --- | --- | --- |
| `ingest.max_batch_bytes` | 262144 (seed) | row JSON that triggers a flush, per tenant (soft — coalescing can exceed it; never more than `mq.max_ack_pending` rows) |
| `ingest.max_batch_wait_ms` | 5000 ms (seed) | time after a batch's first row that triggers a flush, per tenant (one triggered while the table's previous insert runs starts when it ends) |
| `clickhouse.insert_timeout` | 30 s (seed) | longest each `INSERT` may run, per tenant (less when its flush is near its deadline); a timed-out one is retried with backoff, unless the flush cut it short, when it goes back at once |
| `ingest.retry_backoff_max` | 30 s (seed) | cap of that backoff, per tenant; it doubles from 1 s |
| `mq.ack_wait` | 60s | server redelivery timeout (boot config); **must exceed `ingest.max_batch_wait_ms` + `clickhouse.insert_timeout` by more than the flush's margin, a tenth of `mq.ack_wait` (at most 5 s) plus 5 s for the history write**, or in-flight rows get redelivered → duplicate inserts, which the ingest process checks when it adopts a tenant's settings. The rule bounds a batch's own wait plus one `INSERT`; a flush that runs more, or starts late behind the table's previous one, stops that margin before its batch's ack wait runs out and hands the rows it has not written back to the queue ([above](#when-clickhouse-cannot-take-an-insert)) |
| `mq.prefetch` | 500 | client prefetch (boot config), shared by the tenants' streams; at most `mq.max_ack_pending` |
| `mq.max_ack_pending` | 100,000 | server cap on a tenant's unacked messages under `embedded` (boot config; backpressure); under `nats` the ingest process's budget of unsettled rows |
| `dedupe.shards` | 1 | dedupe shards (boot config): a tenant's table belongs to one, and a shard's records are deduped in order, one window of up to 256 at a time |
| `dedupe.lease` | 30s | how long the dedupe worker's claim on an id stays pending while its record is published to the ingest queue (boot config) |

The dedupe worker's consumer on the dedupe stage takes the same `mq.ack_wait`, `mq.prefetch` and `mq.max_ack_pending`.

`DoubleAck` is used (not fire-and-forget `Ack`) because acking is what records "this data is durably in ClickHouse." With the embedded server's `SyncAlways` every JetStream write is an fsync: the ack of a work-queue row deletes it, which is a write of its own, and so is each row recorded on the history. Both are therefore *slow*, which is exactly why they run in the background (`ackWg`), off the insert path.

## The replay history

`GET /v1/stream` serves two things from the queue, and neither is the worker's durable consumer: the live events, and a [replay](/api#replay) for a client that names a point in time. A work-queue stream takes one consumer per subject, which is the worker's, so both are built beside it. The design is the same on both brokers; `internal/mq` holds it (`live.go`, `history.go`, `replay.go`), and nothing in `internal/ingest` knows a stream's name.

- **Live events.** The ingest stream republishes every row it stores under an ingest subject to a plain subject that no stream holds (`live.<tenant>.>` on the embedded broker, `<prefix>.live.>` on an external NATS), and each API process subscribes to it (`mq.Subscriber`). A row is handed over once, when the queue has stored it, whether or not anything has written it yet; a duplicate the queue dropped and a publish it refused are never handed over, and neither is a record waiting on the dedupe stage, which reaches the feed when the dedupe worker publishes it to the ingest queue. A plain subscription has no redelivery, so the feed checks each stream's sequence, which the server sets on every republished row, and reports a break, a row the client dropped from a subscription that fell behind (its own count), or a connection that was lost and is back. The hub then ends every open stream (`Hub.EvictAll`) before the next row is broadcast, and each client reconnects and replays from its `Last-Event-ID`.
- **Written rows.** After a batch's `INSERT` succeeds, the worker records its rows on the history stream (`mq.Recorder`), in batch order and each with the time the queue accepted it, and only then acks them, so a row the history took is on the ingest stream or in the history for as long as the history keeps it (recording is best effort, below). The history is a limits-retention stream whose `max_age` is the replay window: its clock starts at the write, so a row stays replayable for up to the window after it was written, however long it waited to be ([#1007](https://github.com/Wave-RF/WaveHouse/issues/1007)), and for less once the history is full (below).
- **A replay** (`mq.Replayer`) reads the history from the time asked for, picking rows by when the queue accepted them, then the topic's rows still waiting on the ingest stream, read without a consumer by direct get and once more from the stream's leader, and last whatever was recorded while it read the waiting ones. That order can send a row twice, and it never misses a row the history still keeps. The one exception is a row that reaches the history after the first read and that the history lets go before the last one, by its age or its size limit: it can be missed. It sends what was stored when it began; the live feed carries the rest.

Recording is best effort and bounded: the batch's acks wait on it for at most five seconds, on either broker, whatever `mq.nats.publish_timeout` is. Rows the history did not take are logged at `WARN`, timed in `wavehouse_mq_publish_duration_seconds{kind="history"}`, and acked all the same, since they are in ClickHouse and a row left unacked would be inserted again. Those rows are missing from later replays. A history outage therefore costs SSE replays and never holds up ingest.

On the embedded broker each tenant has a history stream of its own, `HISTORY_<tenant>`, capped at a tenth of the tenant's [`mq.max_bytes_gb`](/settings-directory#message-queue) on top of the budget, as the dead-letter stream is. Its `max_age` is the tenant's [`stream.gap_window_minutes`](/settings-directory#streaming): `internal/app` hands the window over at boot and after every reload (`mq.Broker.SetReplayWindow`), a shorter one expires the older rows at once, and a window of `0` keeps no history, so nothing is recorded. When the stream is full it drops its oldest rows, which are in ClickHouse. A tenant no longer served keeps the window and the budget it last had.

Under [`mq.backend: nats`](/deployment#external-nats) the history is one stream for every tenant, and its `max_age` and its size limit are the operator's. The API processes hand over each served tenant's gap window, at boot and after each reload, and warn once per tenant and window about one longer than that `max_age`.

## Scaling to multiple instances

The embedded broker is single-process by construction: it listens on no port, so its "connection" cannot blip independently of the process. [`mq.backend: nats`](/deployment#external-nats) is how several processes share one queue:

```mermaid
flowchart TD
    subgraph NATS["Operator's NATS JetStream"]
        P0[("ingest partition 0<br/>work queue")]
        P1[("ingest partition N-1")]
        H[("history stream<br/>limits, max_age")]
        D[("dead-letter stream")]
    end
    API["API processes"] -->|"publish: jump hash of tenant.table → (partition, shard)"| P0
    API --> P1
    P0 -->|"one pinned-client durable per shard"| W["ingest workers (one per shard at a time)"]
    P1 --> W
    P0 -. "republish to the live subject" .-> Hub["each API process's SSE hub"]
    P1 -. republish .-> Hub
    W --> CH[("ClickHouse")]
    W -->|"written rows, then ack"| H
    W --> D
    H -->|"written rows"| R["replay, one per connection"]
    P0 -. "waiting rows, by direct get" .-> R
```

- **Work distribution.** Each partition is split into V shards, and a table's rows all go to one shard. Each shard has its own durable with the `pinned_client` priority policy, so the server delivers a shard to one pulling process at a time: a table's rows are batched and written by one process at a time. The ingest processes share the shards out: each holds a membership lease (`ingest.m<j>`), and every process computes the same owner for every shard from the live members, by rendezvous hashing capped at an even share (`ClaimShards`). A shard given up stops fetching but keeps its pin until the rows it delivered are written, then releases it, so the next owner receives at once and only newer rows; a stopping process first halts every shard the same way (`mq.Halter`), writes what it holds, and only then releases them. A shard whose owner died is reset to its ack floor before its new owner pulls it, so the rows the dead owner held come back at once rather than after `ack_wait`; the broker refuses the reset while the shard is pinned or was active within its pinned TTL. The worker never blocks a shard's pulls: at the shard's share of the process's `mq.max_ack_pending` budget of unsettled rows (an even share over its shards, never under twice `mq.prefetch`, or `mq.max_ack_pending` if that is smaller: at the defaults a process with more than a hundred shards holds 1,000 per shard), the shard fetches only what keeps its pin (a row every 5 seconds, at most one `ack_wait` of them past its share, then pulls that take none), so a stuck table neither loses its shard nor stalls the process's other shards.
- **The dedupe stage.** One more work-queue stream every tenant shares, the dedupe stream, holds the records waiting for the dedupe worker, on `<prefix>.dedupe.<shard>.<tenant>.<table>`. It is not republished to the live subject. Each dedupe shard has a pinned-client durable of its own, and the processes running the `dedupe` role share the dedupe shards out as the ingest processes share the ingest shards, under membership leases of their own (`dedupe.m<j>`, `ClaimUnits`), so a dedupe shard's records are checked by one process at a time. A dedupe shard a process gives up, because a dedupe process joined or left, is not released until its worker has settled the records it holds (`ingest.DedupeHandover`, 24 hours, against `mq.ack_wait` for an ingest shard), and its consumer keeps the shard's pin for as long (`mq.ConsumerConfig.HoldUntilReleased`), so a second process does not work a shard whose window is still held unless that wait runs out: the shard is then released with its records unsettled (`handover_timeout` in `wavehouse_dedupe_shard_events_total`). A record held past the durable's `ack_wait` is delivered again by the server, to the same process while it keeps the pin, and the worker drops that copy as a duplicate once the window has gone through. A dedupe worker that stops hands back, with no delay, the window each lane holds and the records queued behind it, releases the claims of the records it had not yet published, and only then releases its shards (a hand-back or a release that fails does not hold the stop up: that record is delivered again after `mq.ack_wait`, and that id stays in flight until its lease ends), so the records come back to the next owner ahead of anything newer; a record published and not yet committed keeps its claim, which lapses, and the ingest queue drops it by its idempotency key when it is published again inside the duplicate window.
- **Idempotent inserts matter more.** At-least-once delivery plus redelivery after a crash means another process can re-insert a batch the dead one had written but not acked. Use `ReplacingMergeTree` (or a dedup key). A single process already re-inserts after a crash, or after an insert whose outcome it could not see ([When ClickHouse cannot take an insert](#when-clickhouse-cannot-take-an-insert)); several make it routine.
- **NATS resilience.** The external broker reconnects on its own, with backoff; while it is disconnected a publish answers `503` with `Retry-After: 5`, and consumption resumes after the reconnect. A consumer whose delivery ends for good (one of its configured shard durables deleted, or its stream, even while no pull of it is waiting, which the next pull finds; a durable that no longer fits the worker's config; or the connection closed) ends the worker and the process, as the embedded one does.
- **Retention.** Work-queue retention deletes each row once it is acked, one row at a time, so one tenant's unwritten rows never hold back another's reclaim, and it keeps a row no consumer covers rather than dropping it. The live events and SSE replay are [the same design as on the embedded broker](#the-replay-history): the partitions republish to the live subject, the workers write the history, which expires by its `max_age`, and a replay reads the history and the partition.

## Deferred / not yet implemented

Tracked under [#191](https://github.com/Wave-RF/WaveHouse/issues/191):

- **Pipelining beyond coalescing** — more than one insert in flight per tenant table (with a documented bound), once benchmarks justify the added concurrency.
- **`tableLoop` reaping** — loops are spawned per distinct tenant table and never reaped; safe while tenants and table names are bounded (a settings folder per tenant, schema-validated tables, only WaveHouse publishing). Needs idle-reaping before untrusted publishers can create unbounded cardinality. Under `mq.backend: nats`, keep publish rights on `<prefix>.ingest.>` to the `wavehouse` user alone: any other publisher bypasses schema validation. Tracked in [#263](https://github.com/Wave-RF/WaveHouse/issues/263).
- **A hot table**: a table lives in one shard, so one process writes it. Spreading one table's rows over several shards, which gives up its order and single writer, waits for a measured need. The embedded broker keeps one ingest stream per tenant.
- **Parallel e2e test files.** The e2e suite now isolates tables **per file** (`tests/e2e/sdk/tables.ts` — each file gets its own `clicks_<suite>`/`events_<suite>`/`users_<suite>`), so cross-file *data* contamination is structurally impossible. Running the files in parallel (dropping `maxWorkers: 1` in `vitest.config.ts`) is still deferred: several files do read-modify-write on the **single global policy document** and `streaming.test.ts` flips the global `default_role`, so concurrent files would race those writes. Parallelism needs per-table policy storage with atomic per-table updates first — tracked in [#214](https://github.com/Wave-RF/WaveHouse/issues/214).
