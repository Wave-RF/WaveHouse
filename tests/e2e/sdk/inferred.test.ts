import type { Policy } from "@wavehouse/sdk";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  adminClient,
  authClient,
  CH_URL,
  chQuery,
  dataClient,
  makeJWT,
  testId,
  WH_URL,
  waitForCondition,
} from "./helpers.js";
import { readPolicyFile, setPolicy } from "./settings.js";

/**
 * Columns whose values ClickHouse types by the text they are written in: `JSON`,
 * `Dynamic`, `Variant` and what holds them. A record sent to WaveHouse has to be
 * stored as an INSERT of the same bytes stores it, and the stream and `/v1/query`
 * have to show that.
 *
 * Bodies are written out here, since `JSON.stringify` would send `20.0` as `20`.
 * Each record is also inserted into a second table, straight into ClickHouse and on
 * its own, which says what its types and values are.
 */
const COLUMNS = `(
    event_id UInt64,
    d Dynamic,
    l Array(Dynamic),
    j JSON,
    jt JSON(at DateTime64(3), n UInt32, SKIP secret),
    v Variant(Array(Float64), DateTime, Float64, String),
    m Map(String, Dynamic),
    tu Map(String, Tuple(at DateTime, d Dynamic)),
    note String DEFAULT 'none'
  )`;

/** Every value with its types. */
const SHOWN = `SELECT toString(event_id) AS id,
    [dynamicType(d), toString(d)] AS d,
    [toString(arrayMap(x -> dynamicType(x), l)), toString(l)] AS l,
    [toString(JSONAllPathsWithTypes(j)), toString(j)] AS j,
    [toString(JSONAllPathsWithTypes(jt)), toString(jt)] AS jt,
    [toString(variantType(v)), toString(v)] AS v,
    [toString(mapApply((k, x) -> (k, dynamicType(x)), m)), toString(m)] AS m,
    [toString(mapApply((k, x) -> (k, dynamicType(x.2)), tu)), toString(tu)] AS tu,
    note`;

describe("Values typed by their text", () => {
  const run = testId().replace(/-/g, "_");
  const table = `inferred_${run}`;
  const direct = `inferred_${run}_direct`;
  const admin = adminClient();
  const wh = dataClient();
  let baseline: Policy | undefined;
  let lastId = Date.now() * 1000;
  const nextId = () => ++lastId;

  const auth = (role: string) => ({
    Authorization: `Bearer ${makeJWT({ sub: `test-${role}`, role, tenant_id: "acme" })}`,
  });

  /** Sends a body as it is, and returns the answer. */
  async function send(contentType: string, body: string, role = "viewer") {
    const res = await fetch(`${WH_URL}/v1/ingest?table=${table}`, {
      method: "POST",
      headers: { "Content-Type": contentType, ...auth(role) },
      body,
    });
    return { status: res.status, body: (await res.json()) as Record<string, unknown> };
  }

  /** Inserts one record straight into ClickHouse, as the ingest worker's settings read it. */
  async function insertDirect(format: string, body: string): Promise<void> {
    const params = new URLSearchParams({
      query: `INSERT INTO default.${direct} FORMAT ${format}`,
      async_insert: "0",
      date_time_input_format: "best_effort",
    });
    const res = await fetch(`${CH_URL}/?${params}`, { method: "POST", body });
    expect(res.status, `${body}: ${await res.text()}`).toBe(200);
  }

  /** The rows of ids, with their types, once all of them are in name. */
  async function rowsOf(name: string, ids: number[]): Promise<Record<string, unknown>[]> {
    const sql = `${SHOWN} FROM default.${name} WHERE event_id IN (${ids.join(",")}) ORDER BY event_id`;
    let rows: Record<string, unknown>[] = [];
    await waitForCondition(async (signal) => {
      rows = await chQuery(sql, signal);
      return rows.length >= ids.length;
    }, 20_000);
    return rows;
  }

  /**
   * Runs ingest with a stream open, then checks the rows of ids at three places: stored
   * as the direct INSERT stored them, and shown by /v1/query and by the stream alike.
   */
  async function sameEverywhere(ids: number[], ingest: () => Promise<void>): Promise<void> {
    const events = new Map<number, Record<string, unknown>>();
    const stream = wh.from(table).stream();
    const unsubscribe = stream.subscribe({
      next: (event) => {
        const row = event.data as Record<string, unknown>;
        events.set(Number(row.event_id), row);
      },
      error: (err) => console.error("SSE error:", err),
    });
    try {
      await stream.connected(5_000);
      await ingest();
      await waitForCondition(() => ids.every((id) => events.has(id)), 10_000);
    } finally {
      unsubscribe();
      stream.close();
    }

    const stored = await rowsOf(table, ids);
    expect(stored).toEqual(await rowsOf(direct, ids));

    const queried = await wh
      .from(table)
      .select("event_id", "d", "l", "j", "jt", "v", "m", "tu", "note")
      .where("event_id", ">=", Math.min(...ids))
      .where("event_id", "<=", Math.max(...ids))
      .orderBy("event_id", "asc")
      .fetch();
    expect(queried.error).toBeNull();
    expect(ids.map((id) => events.get(id))).toEqual(queried.data);
  }

  beforeAll(async () => {
    for (const name of [table, direct]) {
      await chQuery(`CREATE TABLE default.${name} ${COLUMNS} ENGINE = MergeTree ORDER BY event_id`);
    }
    await admin.schema.refresh();
    baseline = structuredClone(readPolicyFile());
    const all = { allow_columns: ["*"] };
    await setPolicy({
      ...baseline,
      tables: {
        ...baseline.tables,
        [table]: {
          viewer: { select: all, insert: all },
          writer: { insert: { ...all, check: { d: { _eq: "sensor" } } } },
          sensor: { select: { ...all, filter: { d: { _eq: "sensor" } } } },
        },
      },
    } as Policy);
  });

  afterAll(async () => {
    if (baseline) await setPolicy(baseline);
    await chQuery(`DROP TABLE IF EXISTS default.${table}`);
    await chQuery(`DROP TABLE IF EXISTS default.${direct}`);
  });

  // Each JSON path is one record's own, since ClickHouse types a path from every row
  // that an INSERT has.
  const RECORDS = [
    `"d":20.0`,
    `"d":20`,
    `"d":"20.0"`,
    `"d":1e3`,
    `"d":-0.0`,
    `"d":true`,
    `"d":"2026-12-25"`,
    `"d":"2026-12-25T10:20:30Z"`,
    `"d":{"a":1.0,"b":[1,2.0]}`,
    `"d":[1,"x",2.0]`,
    `"d":[{"a":1.0},{"a":2}]`,
    `"l":[2.0,"x",[1.0],{"a":3.0}]`,
    `"l":["2026-12-25",1]`,
    `"l":[18446744073709551615,1.5]`,
    `"j":{"p1":{"a":20.0,"b":[1.0,"x"]},"p2":"2026-12-25 10:20:30"}`,
    `"j":{"p3":[{"a":1.0},{"a":2}],"p4.q":5.0,"p5":"a\\/b\\u00e9"}`,
    `"jt":{"at":"2026-12-25T10:20:30+02:00","n":7,"p6":1.0,"secret":2.0}`,
    `"jt":{"at":1700000000,"p7":[2.0,"2026-12-25"]}`,
    `"v":20.0`,
    `"v":"20.0"`,
    `"v":"2026-12-25 10:20:30"`,
    `"v":[1,2.0]`,
    `"m":{"a":1.0,"b":[2.0,"x"],"c":"2026-12-25"}`,
    `"m":{"\\u00e9":1.0,"x\\u0022y":[2.0]},"j":{"p9\\u00e9":2.0}`,
    `"tu":{"x":{"at":"2026-12-25T10:20:30Z","d":20.0},"y":{"d":"z"}}`,
    `"d":2.0,"j":{"p8":3.0},"l":[4.0],"note":"all"`,
  ];

  it.each([
    ["an object each", "application/json"],
    ["one array", "application/json"],
    ["NDJSON", "application/x-ndjson"],
  ])("stores and shows JSON records as an INSERT of them does: %s", async (shape, contentType) => {
    const ids = RECORDS.map(nextId);
    // A path of its own for each shape of a body, too.
    const own = RECORDS.map((r) =>
      r.replace(/"p(\d)/g, `"p$1${contentType.length}${shape.length}`),
    );
    const records = own.map((r, i) => `{"event_id":${ids[i]},${r}}`);
    for (const record of records) await insertDirect("JSONEachRow", record);

    await sameEverywhere(ids, async () => {
      if (shape === "an object each") {
        for (const record of records) {
          expect(await send(contentType, record), record).toMatchObject({ status: 200 });
        }
        return;
      }
      const body = shape === "one array" ? `[${records.join(", ")}]` : `${records.join("\n")}\n`;
      expect(await send(contentType, body)).toMatchObject({
        status: 200,
        body: { total: records.length, succeeded: records.length },
      });
    });
  });

  /** A column and the fields sent for it, as TSV has them; CSV quotes each. */
  const FIELDS: [string, string[]][] = [
    ["d", ["20.0", "20", "x y", "2026-12-25 10:20:30", "[1,2]", `{"a":1.0}`, "true"]],
    ["l", ["[1,2]", "['x','y']", "[]"]],
    ["j", [`{"q1":20.0,"q2":"x"}`, `{"q3":[1,2.0]}`, "{}"]],
    ["v", ["20.0", "x", "2026-12-25 10:20:30", "[1,2.5]"]],
    ["m", [`{'a':'x','b':2}`, "{}"]],
  ];

  it.each([
    ["CSV", "text/csv; header=present", ","],
    ["TSV", "text/tab-separated-values; header=present", "\t"],
    ["CSV with a header it detects", "text/csv", ","],
  ])(
    "stores and shows fields as an INSERT of them does: %s",
    async (_, contentType, comma) => {
      const field = (text: string) => (comma === "," ? `"${text.replace(/"/g, '""')}"` : text);
      const format = comma === "," ? "CSVWithNames" : "TSVWithNames";
      for (const [column, values] of FIELDS) {
        const ids = values.map(nextId);
        const header = `event_id${comma}${column}${comma}note`;
        const mine = contentType.length + comma.charCodeAt(0);
        const lines = values.map((value, i) =>
          [ids[i], field(value.replace(/"q(\d)/g, `"q$1${mine}`)), field("a, b")].join(comma),
        );
        for (const line of lines) await insertDirect(format, `${header}\n${line}\n`);
        await sameEverywhere(ids, async () => {
          const sent = await send(contentType, `${header}\n${lines.join("\n")}\n`);
          expect(sent, column).toMatchObject({ status: 200, body: { succeeded: values.length } });
        });
      }
    },
    120_000,
  );

  it("reads CSV without a header by the table's columns", async () => {
    const id = nextId();
    const line = `${id},20.0,"[1,2]","{""r1"":2.0}","{""n"":1}",x,"{'a':1}","{}",note\n`;
    await insertDirect("CSV", line);
    await sameEverywhere([id], async () => {
      expect(await send("text/csv; header=absent", line)).toMatchObject({ status: 200 });
    });
  });

  it("types records that one INSERT writes together as it does alone", async () => {
    const values = Array.from(
      { length: 40 },
      (_, i) => [`${i}.0`, `${i}`, `"${i}"`, "[1.0,2]"][i % 4],
    );
    const ids = values.map(nextId);
    const records = values.map((v, i) => `{"event_id":${ids[i]},"d":${v},"v":${v}}`);
    for (const record of records) await insertDirect("JSONEachRow", record);
    await sameEverywhere(ids, async () => {
      expect(await send("application/x-ndjson", records.join("\n"))).toMatchObject({ status: 200 });
    });
  });

  it("refuses a CSV field that would be stored as another type", async () => {
    const [kept, refused] = [nextId(), nextId()];
    const sent = await send(
      "text/csv; header=present",
      `event_id,m\n${kept},{'a':1}\n${refused},{'a':20.0}\n`,
    );
    expect(sent.body).toMatchObject({ total: 2, succeeded: 1, failed: 1 });
    expect(await rowsOf(table, [kept])).toHaveLength(1);
  });

  it("answers for each record that cannot be stored as sent", async () => {
    const [first, twice, control, last] = [nextId(), nextId(), nextId(), nextId()];
    const sent = await send(
      "application/x-ndjson",
      [
        `{"event_id":${first},"d":1.0}`,
        `{"event_id":${twice},"tu":{"a":{"at":"2026-01-01 00:00:00","d":20.0},"a":{"d":1}}}`,
        `{"event_id":${control},"d":{"\\u0001":1}}`,
        `{"event_id":${last},"d":2.0}`,
      ].join("\n"),
    );
    expect(sent.status).toBe(200);
    expect(sent.body).toMatchObject({ total: 4, succeeded: 2, failed: 2 });
    await rowsOf(table, [first, last]);
    const stored = await chQuery(
      `SELECT event_id FROM default.${table} WHERE event_id IN (${twice}, ${control})`,
    );
    expect(stored).toEqual([]);

    const alone = await send(
      "application/json",
      `{"event_id":${nextId()},"tu":{"a":{"at":"2026-01-01 00:00:00","d":20.0},"a":{"d":1}}}`,
    );
    expect(alone.status).toBe(422);
  });

  it("refuses a record without its dedupe id, and takes one that sends 0", async () => {
    const missing = await send(
      "application/x-ndjson",
      `{"d":"no id"}\n{"event_id":0,"d":"zero"}\n`,
    );
    expect(missing.status).toBe(200);
    expect(missing.body).toMatchObject({ total: 2, succeeded: 1, failed: 1 });
    await waitForCondition(async (signal) => {
      const rows = await chQuery(
        `SELECT toString(d) AS d FROM default.${table} WHERE event_id = 0`,
        signal,
      );
      return rows.length > 0 && rows.every((r) => r.d === "zero");
    }, 20_000);
  });

  it("holds a role's insert check and row filter to the value that is stored", async () => {
    const [kept, refused] = [nextId(), nextId()];
    const reader = authClient("sensor");
    const seen: number[] = [];
    const stream = reader.from(table).stream();
    const unsubscribe = stream.subscribe({
      next: (event) => seen.push(Number((event.data as { event_id: number }).event_id)),
      error: (err) => console.error("SSE error:", err),
    });
    try {
      await stream.connected(5_000);
      const sent = await send(
        "application/x-ndjson",
        `{"event_id":${refused},"d":"else","l":[1.0]}\n{"event_id":${kept},"d":"sensor","l":[1.0]}\n`,
        "writer",
      );
      expect(sent.body).toMatchObject({ total: 2, succeeded: 1, failed: 1 });
      // One that the reader may not see, sent before one that it may.
      const [hidden, shown] = [nextId(), nextId()];
      expect(await send("application/json", `{"event_id":${hidden},"d":20.0}`)).toMatchObject({
        status: 200,
      });
      expect(await send("application/json", `{"event_id":${shown},"d":"sensor"}`)).toMatchObject({
        status: 200,
      });
      await waitForCondition(() => seen.includes(shown), 10_000);
      expect(seen).toEqual([kept, shown]);
    } finally {
      unsubscribe();
      stream.close();
    }
  });

  it("stores a large record as sent, or refuses it", async () => {
    const record = (id: number, bytes: number) =>
      `{"event_id":${id},"d":{"a":20.0,"s":"${"x".repeat(bytes)}"}}`;
    const [large, larger] = [nextId(), nextId()];
    for (const [id, bytes] of [
      [large, 400_000],
      [larger, 850_000],
    ]) {
      await insertDirect("JSONEachRow", record(id, bytes));
      expect(await send("application/json", record(id, bytes))).toMatchObject({ status: 200 });
    }
    expect(await rowsOf(table, [large, larger])).toEqual(await rowsOf(direct, [large, larger]));

    expect(await send("application/json", record(nextId(), 1_030_000))).toMatchObject({
      status: 422,
    });
    const note = `{"event_id":${nextId()},"note":"${"x".repeat(1_100_000)}"}`;
    expect(await send("application/json", note)).toMatchObject({ status: 413 });
  });
});
