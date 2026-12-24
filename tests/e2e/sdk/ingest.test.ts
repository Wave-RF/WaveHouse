import { describe, expect, it } from "vitest";
import {
  adminClient,
  chQuery,
  dataClient,
  makeJWT,
  testId,
  viewerClient,
  WH_URL,
  waitForCondition,
} from "./helpers.js";
import { readPolicyFile, setPolicy } from "./settings.js";
import { suiteTables } from "./tables.js";

describe("Ingest", () => {
  const wh = dataClient();
  const T = suiteTables("ingest");

  it("inserts a valid row and verifies via query", async () => {
    const id = testId();
    const result = await wh.from(T.clicks).insert({
      event_id: id,
      page: "/test-ingest",
      user_id: "u1",
      session_id: "s1",
      country: "US",
      duration_ms: 42,
    });

    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // Poll ClickHouse — pipeline flush timing varies
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.${T.clicks} WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);

    const rows = await chQuery(`SELECT event_id FROM default.${T.clicks} WHERE event_id = '${id}'`);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toHaveProperty("event_id", id);
  });

  it("inserts a batch of rows", async () => {
    const ids = [testId(), testId(), testId()];
    const rows = ids.map((id) => ({
      event_id: id,
      page: "/batch",
      user_id: "u-batch",
      session_id: "s-batch",
    }));

    const result = await wh.from(T.clicks).insert(rows);
    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // Poll ClickHouse — pipeline flush timing varies
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.${T.clicks} WHERE event_id IN ('${ids.join("','")}')`,
        signal,
      );
      return r.length === 3;
    }, 10_000);

    const inCH = await chQuery(
      `SELECT event_id FROM default.${T.clicks} WHERE event_id IN ('${ids.join("','")}')`,
    );
    expect(inCH).toHaveLength(3);
  });

  // The unknown field is refused by ClickHouse's own parser (code 117): the
  // compile profile pins input_format_skip_unknown_fields=0 precisely so this
  // stays a verdict the caller hears rather than silent data loss.
  it("rejects unknown fields with a validation error", async () => {
    const result = await wh.from(T.clicks).insert({
      event_id: testId(),
      page: "/bad",
      user_id: "u1",
      session_id: "s1",
      totally_fake_field: "nope",
    } as any);

    expect(result.error).not.toBeNull();
    expect(result.error!.status).toBe(400);
    expect((result.error!.details as { exception_code?: number }).exception_code).toBe(117);
  });

  it("rejects ingest to a non-existent table", async () => {
    const result = await wh.from("this_table_does_not_exist").insert({
      some_field: "value",
    });

    expect(result.error).not.toBeNull();
    expect(result.error!.status).toBe(404);
  });

  it("inserts with viewer role", async () => {
    const viewer = viewerClient();
    const id = testId();

    const result = await viewer.from(T.events).insert({
      event_id: id,
      type: "page_view",
      user_id: "viewer-1",
      source: "web",
    });

    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // Poll ClickHouse — on cold-start the pipeline may take longer than 4s
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.${T.events} WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);

    const rows = await chQuery(`SELECT event_id FROM default.${T.events} WHERE event_id = '${id}'`);
    expect(rows).toHaveLength(1);
  });

  it("refuses a record without a dedupe id and keeps the rest of its batch", async () => {
    const id = testId();
    const user = `no-id-${id}`;
    const result = await viewerClient()
      .from(T.events)
      .insert([
        { event_id: id, type: "page_view", user_id: user, source: "web" },
        { type: "page_view", user_id: user, source: "web" },
        { event_id: null, type: "page_view", user_id: user, source: "web" },
      ]);
    // event_id is a String, which cannot store "no id".
    expect(result.data).toMatchObject({ total: 3, succeeded: 1, failed: 2 });
    expect(JSON.stringify(result.data)).toContain("missing dedupe id field");

    const stored = `SELECT event_id FROM default.${T.events} WHERE user_id = '${user}'`;
    await waitForCondition(async (signal) => (await chQuery(stored, signal)).length > 0, 10_000);
    expect(await chQuery(stored)).toEqual([{ event_id: id }]);
  });

  it("tests dedupe behavior by inserting the same event_id twice", async () => {
    const viewer = viewerClient();
    const id = testId();

    const result = await viewer.from(T.events).insert({
      event_id: id,
      type: "page_view",
      user_id: "dupe-test",
      source: "web",
    });
    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // Insert the same event_id again
    const result2 = await viewer.from(T.events).insert({
      event_id: id,
      type: "page_view",
      user_id: "dupe-test",
      source: "web",
    });
    // Accepted like the first: the id is checked after the request answers,
    // and the repeat is dropped then.
    expect(result2.error).toBeNull();
    expect(result2.data).toMatchObject({ ok: true });

    // A marker sent after the repeat, to the same table: one table's records
    // are deduped in the order they were sent, so once the marker is in
    // ClickHouse the repeat has been checked, not merely staged.
    const marker = testId();
    const result3 = await viewer.from(T.events).insert({
      event_id: marker,
      type: "page_view",
      user_id: "dupe-test",
      source: "web",
    });
    expect(result3.error).toBeNull();

    // Poll ClickHouse — on cold-start the pipeline may take longer than 4s
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.${T.events} WHERE event_id = '${marker}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);

    const rows = await chQuery(`SELECT event_id FROM default.${T.events} WHERE event_id = '${id}'`);
    expect(rows).toHaveLength(1);
  });

  it("allows ingestion into tables with special characters (hyphens/dots)", async () => {
    const weirdTableName = "events-2026.data";
    const id = testId();
    const admin = adminClient(); // Need admin to manage schema/policy

    // 1. Create the table in ClickHouse using backticks
    await chQuery(`
      CREATE TABLE IF NOT EXISTS \`${weirdTableName}\` (
        event_id String,
        value Int32
      ) ENGINE = MergeTree() ORDER BY event_id
    `);

    // 2. Force WaveHouse to refresh its schema cache to see the new table
    await admin.schema.refresh();

    // 3. Update the policy to allow the viewer client to insert into this new table
    const currentPolicy = readPolicyFile();
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [weirdTableName]: {
          viewer: { insert: { allow_columns: ["*"] } },
        },
      },
    });

    // 4. Insert data using the standard SDK client (viewer)
    const result = await wh.from(weirdTableName).insert({
      event_id: id,
      value: 42,
    });

    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // 5. Verify it successfully made it through NATS, ingest worker, and into ClickHouse
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.\`${weirdTableName}\` WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);

    const rows = await chQuery(
      `SELECT event_id FROM default.\`${weirdTableName}\` WHERE event_id = '${id}'`,
    );
    expect(rows).toHaveLength(1);

    // Clean up
    await chQuery(`DROP TABLE IF EXISTS \`${weirdTableName}\``);
  });

  it("safely parameterizes table names that look like SQL injection payloads", async () => {
    const maliciousName = "users; DROP TABLE clicks;";
    const id = testId();
    const admin = adminClient();

    // 1. Create the literal table in ClickHouse. We use backticks to safely create it.
    await chQuery(`
      CREATE TABLE IF NOT EXISTS \`${maliciousName}\` (
        event_id String,
        value Int32
      ) ENGINE = MergeTree() ORDER BY event_id
    `);

    // 2. Refresh schema
    await admin.schema.refresh();

    // 3. Update the policy to allow inserts into this weird table
    const currentPolicy = readPolicyFile();
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [maliciousName]: {
          viewer: { insert: { allow_columns: ["*"] } },
        },
      },
    });

    // 4. Push the malicious payload through the SDK
    const result = await wh.from(maliciousName).insert({
      event_id: id,
      value: 99,
    });

    expect(result.error).toBeNull();
    expect(result.data).toMatchObject({ ok: true });

    // 5. Verify it landed in the weirdly named table (proving it was treated as a literal string)
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.\`${maliciousName}\` WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);

    // 6. ULTIMATE ASSERTION: Verify a real table was NOT dropped!
    // In ClickHouse, EXISTS returns a row with { result: 1 } if it exists.
    const clicksExists = await chQuery(`EXISTS TABLE default.${T.clicks}`);
    expect(clicksExists[0]).toHaveProperty("result", 1);

    // Clean up
    await chQuery(`DROP TABLE IF EXISTS \`${maliciousName}\``);
  });

  it("accepts an explicit received_timestamp and stores the caller's instant", async () => {
    // This case used to assert a 400 and pass for the wrong reason: the payload
    // omitted three columns that are neither nullable nor defaulted, and
    // WaveHouse's own validator called that "missing required column".
    // ClickHouse does not — an omitted JSONEachRow field takes the type's
    // default — and the gateway now gives the server's answer. Nothing is
    // reserved about received_timestamp on the way in: it is an ordinary column
    // with a DEFAULT, and a caller that supplies one keeps it.
    const id = testId();
    const result = await wh.from(T.clicks).insert({
      event_id: id,
      received_timestamp: "2026-01-01T00:00:00.000",
    } as any);
    expect(result.error).toBeNull();

    await waitForCondition(async () => {
      const rows = await chQuery(
        `SELECT page, toString(received_timestamp) AS ts FROM default.${T.clicks} WHERE event_id = '${id}'`,
      );
      if (rows.length !== 1) return false;
      expect(rows[0].ts).toBe("2026-01-01 00:00:00.000");
      expect(rows[0].page).toBe("");
      return true;
    }, 15_000);
  });

  it("rejects a value ClickHouse cannot parse, with ClickHouse's own code", async () => {
    // The replacement for the "reserved field" case above: ClickHouse's own
    // refusal, carrying the server's error code rather than a gateway guess.
    const result = await wh.from(T.clicks).insert({
      event_id: testId(),
      page: "/bad-duration",
      user_id: "u1",
      session_id: "s1",
      duration_ms: "not-a-number",
    } as any);

    expect(result.error).not.toBeNull();
    expect(result.error!.status).toBe(400);
    // ClickHouse's number rides as exception_code, the failure class as the
    // string `code`, and the message names the record.
    expect((result.error!.details as { exception_code?: number }).exception_code).toBe(27);
    expect(result.error!.code).toBe("clickhouse.rejected");
    expect(result.error!.message).toMatch(/^record 1: /);
  });

  it("refuses a whole batch for one value ClickHouse cannot parse", async () => {
    // As a ClickHouse INSERT does: the good records are not inserted either.
    const ids = [testId(), testId(), testId()];
    const result = await wh.from(T.clicks).insert([
      { event_id: ids[0], page: "/ok", user_id: "u1", session_id: "s1" },
      {
        event_id: ids[1],
        page: "/bad",
        user_id: "u1",
        session_id: "s1",
        duration_ms: "not-a-number",
      } as any,
      { event_id: ids[2], page: "/ok", user_id: "u1", session_id: "s1" },
    ]);

    expect(result.error).not.toBeNull();
    expect(result.error!.status).toBe(400);
    expect(result.error!.code).toBe("clickhouse.rejected");
    expect((result.error!.details as { exception_code?: number }).exception_code).toBe(27);
    expect(result.error!.message).toMatch(/^record 2: /);

    // A record sent after it lands; none of the refused batch does.
    const after = testId();
    const ok = await wh
      .from(T.clicks)
      .insert({ event_id: after, page: "/after", user_id: "u1", session_id: "s1" });
    expect(ok.error).toBeNull();
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT event_id FROM default.${T.clicks} WHERE event_id = '${after}'`,
        signal,
      );
      return r.length === 1;
    }, 10_000);
    const refused = await chQuery(
      `SELECT event_id FROM default.${T.clicks} WHERE event_id IN ('${ids.join("','")}')`,
    );
    expect(refused).toHaveLength(0);
  });

  it("rejects invalid JSON payloads", async () => {
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        // Required since the format became the caller's declaration: without
        // it the request is refused as a 415 before the body is even read
        // (covered by the next case).
        "Content-Type": "application/json",
      },
      body: "{ bad json",
    });
    expect(res.status).toBe(400);
    // The refusal is ClickHouse's own parser now, so the body carries its
    // exception_code rather than a flat gateway "invalid json".
    const body = (await res.json()) as { error?: string; exception_code?: number };
    expect(typeof body.exception_code).toBe("number");
  });

  it("rejects an ingest that declares no readable Content-Type", async () => {
    const declarations: Record<string, string>[] = [
      // `fetch` supplies text/plain for a string body when none is set.
      { Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}` },
      {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        // text/csv USED to sit here; it is an accepted format now, so the
        // refusal case needs a type ingest genuinely does not read.
        "Content-Type": "application/xml",
      },
    ];
    for (const headers of declarations) {
      const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
        method: "POST",
        headers,
        body: JSON.stringify({ event_id: testId(), page: "/undeclared" }),
      });
      expect(res.status).toBe(415);
      // The message names every type ingest reads, in order, so a caller can fix
      // the request from the response alone. Asserted as one literal: checking
      // the entries individually is vacuous for two of them, since
      // `application/json` and `application/jsonl` are substrings of
      // `application/jsonlines`.
      const body = (await res.json()) as { error?: string };
      expect(body.error).toContain(
        "application/json, application/x-ndjson, application/ndjson, application/jsonl, application/jsonlines, text/csv, text/csv; header=present, text/csv; header=absent, text/tab-separated-values, text/tab-separated-values; header=present, text/tab-separated-values; header=absent",
      );
    }
  });

  it("enforces policy check clauses (reject and auto-inject)", async () => {
    const currentPolicy = readPolicyFile();
    // Restrict this suite's clicks inserts so the 'country' column MUST be 'US'
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [T.clicks]: {
          ...(currentPolicy.tables[T.clicks] || {}),
          // Override only viewer's INSERT side; its select grant rides through
          // the spread untouched. There is no `*` any-role wildcard, and setup
          // seeds only viewer and admin, so viewer is the whole story here.
          viewer: {
            ...(currentPolicy.tables[T.clicks]?.viewer || {}),
            insert: {
              allow_columns: ["*"],
              check: { country: { _eq: "US" } },
            },
          },
        },
      },
    });

    // Reject if we explicitly send country=GB
    const badRes = await wh.from(T.clicks).insert({
      page: "/policy-check",
      user_id: "u-policy",
      session_id: "s-policy",
      event_id: testId(),
      country: "GB",
    });
    expect(badRes.error).not.toBeNull();
    expect(badRes.error!.status).toBe(403);

    // 2. Should auto-inject country=US if we omit it entirely
    const autoId = testId();
    const goodRes = await wh.from(T.clicks).insert({
      event_id: autoId,
      page: "/auto-inject",
      user_id: "u-policy",
      session_id: "s-policy",
    });
    expect(goodRes.error).toBeNull();

    // Verify the auto-injected row in CH has country=US
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT country FROM default.${T.clicks} WHERE event_id = '${autoId}'`,
        signal,
      );
      return r.length === 1 && r[0].country === "US";
    }, 10_000);

    // Restore policy
    await setPolicy(currentPolicy);
  });

  // CONTRACT CHANGE: a column the caller's role may not write is no longer a
  // gateway 403 `column "x" not allowed for insert`. Column policy is enforced
  // by the role's own INSERT, which does not list a denied column, so naming
  // one is ClickHouse's own UNKNOWN_FIELD — a 400 with `exception_code: 117`,
  // whose message does not say whether the column exists.
  it("refuses a denied insert column with ClickHouse's code 117", async () => {
    const currentPolicy = readPolicyFile();
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [T.clicks]: {
          ...(currentPolicy.tables[T.clicks] || {}),
          viewer: {
            ...(currentPolicy.tables[T.clicks]?.viewer || {}),
            insert: { allow_columns: ["*"], deny_columns: ["country"] },
          },
        },
      },
    });

    try {
      const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          event_id: testId(),
          page: "/denied-column",
          user_id: "u1",
          session_id: "s1",
          country: "GB",
        }),
      });
      expect(res.status).toBe(400);
      const body = (await res.json()) as { error?: string; exception_code?: number };
      expect(body.exception_code).toBe(117);
      expect(body.error).toContain("country");

      // The same role writing only permitted columns still succeeds, and the
      // denied column takes the server's own default.
      const okId = testId();
      const okRes = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          event_id: okId,
          page: "/denied-column-ok",
          user_id: "u1",
          session_id: "s1",
        }),
      });
      expect(okRes.status).toBe(200);
      await waitForCondition(async (signal) => {
        const r = await chQuery(
          `SELECT country FROM default.${T.clicks} WHERE event_id = '${okId}'`,
          signal,
        );
        return r.length === 1 && r[0].country === "US";
      }, 10_000);
    } finally {
      await setPolicy(currentPolicy);
    }
  });

  // CSV and TSV are new accepted formats. They are positional
  // in the table's declaration order — every wire column, in that order, with
  // an empty CSV field meaning "take the DEFAULT". An end-to-end assertion is the
  // only one that catches a column-order bug: a mis-ordered body still answers
  // 200.
  it("ingests a complete positional CSV row end to end", async () => {
    const id = testId();
    // Every wire column, in declaration order. An empty field takes the
    // column's DEFAULT — which is how received_timestamp gets now64(3).
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        "Content-Type": "text/csv",
      },
      body: `"${id}","/csv-full","u-csv","s-csv","","GB",7,\n`,
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { succeeded: number; results?: unknown[] };
    expect(body.succeeded).toBe(1);

    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT page, country, duration_ms FROM default.${T.clicks} WHERE event_id = '${id}'`,
        signal,
      );
      if (r.length !== 1) return false;
      expect(r[0].page).toBe("/csv-full");
      expect(r[0].country).toBe("GB");
      expect(Number(r[0].duration_ms)).toBe(7);
      return true;
    }, 10_000);
  });

  // A bare text/csv is ClickHouse's default CSV: a first line that spells the
  // column names is auto-detected as a header, so only the data row counts.
  it("auto-detects a header line in bare CSV", async () => {
    const id = testId();
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        "Content-Type": "text/csv",
      },
      body:
        "event_id,page,user_id,session_id,referrer,country,duration_ms,received_timestamp\n" +
        `"${id}","/csv-detect","u-d","s-d","","GB",7,\n`,
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { total: number; succeeded: number };
    expect(body.total).toBe(1);
    expect(body.succeeded).toBe(1);
  });

  it("ingests a complete positional TSV row, and a short row refuses the body with code 27", async () => {
    const id = testId();
    // TSV spells "take the DEFAULT" as ClickHouse's own \\N (null, which
    // input_format_null_as_default turns into the default of a non-Nullable
    // column like received_timestamp; a Nullable one would store null). An
    // EMPTY TSV field is the empty string, which a DateTime64 cannot read —
    // unlike CSV, where an empty field IS the default.
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        "Content-Type": "text/tab-separated-values",
      },
      body: `${id}\t/tsv\tu-tsv\ts-tsv\t\tGB\t7\t\\N\n`,
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { total: number; succeeded: number };
    expect(body.total).toBe(1);
    expect(body.succeeded).toBe(1);

    // A short row is ClickHouse's code 27, which refuses the whole body.
    const short = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        "Content-Type": "text/tab-separated-values",
      },
      body: `${testId()}\t/tsv\tu-tsv\ts-tsv\t\tGB\t7\t\\N\nshort\t/tsv\n`,
    });
    expect(short.status).toBe(400);
    const refused = (await short.json()) as {
      error?: string;
      code?: string;
      exception_code?: number;
    };
    expect(refused.code).toBe("clickhouse.rejected");
    expect(refused.exception_code).toBe(27);
    expect(refused.error).toMatch(/^record 2: /);

    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT page, country FROM default.${T.clicks} WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1 && r[0].page === "/tsv" && r[0].country === "GB";
    }, 10_000);
  });

  // `header=present` (RFC 4180's parameter, mirrored for TSV) selects the
  // header formats: the first line names the columns in any order, it is not
  // a record, and a column it omits takes its DEFAULT.
  it("ingests CSV whose header names the columns in any order", async () => {
    const id = testId();
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}`,
        "Content-Type": "text/csv; header=present",
      },
      body: `page,event_id,user_id,session_id\n/csv-names,${id},u-n,s-n\n`,
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { total: number; succeeded: number };
    expect(body.total).toBe(1);
    expect(body.succeeded).toBe(1);

    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT page, user_id, country FROM default.${T.clicks} WHERE event_id = '${id}'`,
        signal,
      );
      return (
        r.length === 1 &&
        r[0].page === "/csv-names" &&
        r[0].user_id === "u-n" &&
        r[0].country === "US"
      );
    }, 10_000);
  });

  it("ingests TSV with a header, and refuses an unknown header column with code 117", async () => {
    const id = testId();
    const auth = { Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}` };
    const res = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: { ...auth, "Content-Type": "text/tab-separated-values; header=present" },
      body: `session_id\tevent_id\tpage\tuser_id\ns-t\t${id}\t/tsv-names\tu-t\n`,
    });
    expect(res.status).toBe(200);
    expect(((await res.json()) as { succeeded: number }).succeeded).toBe(1);
    await waitForCondition(async (signal) => {
      const r = await chQuery(
        `SELECT page FROM default.${T.clicks} WHERE event_id = '${id}'`,
        signal,
      );
      return r.length === 1 && r[0].page === "/tsv-names";
    }, 10_000);

    // A header ClickHouse refuses is a verdict on the body, not on a record: the
    // whole request fails with the clickhouse.rejected class and its code.
    const bad = await fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
      method: "POST",
      headers: { ...auth, "Content-Type": "text/csv; header=present" },
      body: `event_id,nosuch\n${testId()},1\n`,
    });
    expect(bad.status).toBe(400);
    const err = (await bad.json()) as { error?: string; code?: string; exception_code?: number };
    expect(err.code).toBe("clickhouse.rejected");
    expect(err.exception_code).toBe(117);
    expect(err.error).toContain("nosuch");
  });

  // CONTRACT CHANGE: an `_in` check has no single value to inject,
  // so a record omitting the column is judged on the TABLE's own default rather
  // than failing closed on absence. country DEFAULTs to 'US' here, so a token
  // whose allowed set contains 'US' admits the record and one without it does
  // not — the old behaviour refused both.
  it("tests the table default when an _in check column is absent", async () => {
    const currentPolicy = readPolicyFile();
    // `_in` takes a claim TEMPLATE, not a literal set: the allowed values come
    // from the token, which is the multi-tenant case the check exists for.
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [T.clicks]: {
          ...(currentPolicy.tables[T.clicks] || {}),
          viewer: {
            ...(currentPolicy.tables[T.clicks]?.viewer || {}),
            insert: { allow_columns: ["*"], check: { country: { _in: "{{ jwt.countries }}" } } },
          },
        },
      },
    });

    const post = async (id: string, countries: string[]) =>
      fetch(`${WH_URL}/v1/ingest?table=${T.clicks}`, {
        method: "POST",
        headers: {
          Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer", countries })}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          event_id: id,
          page: "/in-default",
          user_id: "u-in",
          session_id: "s-in",
        }),
      });

    try {
      // country DEFAULTs to 'US'; the token allows it, so the record is admitted
      // and stored with that default — the behaviour change.
      const okId = testId();
      const ok = await post(okId, ["US", "CA"]);
      expect(ok.status).toBe(200);
      await waitForCondition(async (signal) => {
        const r = await chQuery(
          `SELECT country FROM default.${T.clicks} WHERE event_id = '${okId}'`,
          signal,
        );
        return r.length === 1 && r[0].country === "US";
      }, 10_000);

      // The same absent column with a token that does NOT allow the default is
      // refused — the check is really being evaluated, not skipped.
      const badId = testId();
      const bad = await post(badId, ["CA", "MX"]);
      expect(bad.status).toBe(403);
      const body = (await bad.json()) as { error?: string };
      expect(body.error).toContain("check failed");
    } finally {
      await setPolicy(currentPolicy);
    }
  });

  it("rejects invalid JSON queries", async () => {
    const res = await fetch(`${WH_URL}/v1/query?table=${T.clicks}`, {
      method: "POST",
      headers: { Authorization: `Bearer ${makeJWT({ sub: "test", role: "viewer" })}` },
      body: "{ bad json",
    });
    expect(res.status).toBe(400);
  });

  it("enforces max_rows policy limit", async () => {
    const currentPolicy = readPolicyFile();
    // Restrict viewer to only return 2 rows max from this suite's clicks
    await setPolicy({
      tables: {
        ...currentPolicy.tables,
        [T.clicks]: {
          ...(currentPolicy.tables[T.clicks] || {}),
          viewer: {
            ...(currentPolicy.tables[T.clicks]?.viewer || {}),
            select: { allow_columns: ["*"], max_rows: 2 },
          },
        },
      },
    });

    // Even if we ask for 10 rows via the SDK, the policy should cap it at 2 at the backend
    const result = await wh.from(T.clicks).selectAll().limit(10).fetch();
    expect(result.error).toBeNull();
    expect(result.data).toHaveLength(2);

    // Restore policy
    await setPolicy(currentPolicy);
  });
});
