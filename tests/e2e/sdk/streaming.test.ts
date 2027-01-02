import { createClient, type Policy } from "@wavehouse/sdk";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  authClient,
  chQuery,
  dataClient,
  JWT_SECRET,
  makeExpiredJWT,
  makeJWT,
  publicClient,
  testId,
  WH_URL,
  waitForCondition,
} from "./helpers.js";
import { readPolicyFile, setPolicy } from "./settings.js";
import { suiteTables } from "./tables.js";

describe("Streaming", () => {
  const T = suiteTables("streaming");
  let baselinePolicy: Policy | undefined;

  beforeAll(async () => {
    // Snapshot the baseline policy (the adopted policies.json) to restore
    // after tests finish.
    baselinePolicy = structuredClone(readPolicyFile());

    // Configure the backend to assign the "anon" role to unauthenticated requests
    const publicPolicy = structuredClone(baselinePolicy);
    publicPolicy.default_role = "anon";

    // Explicitly allow the 'anon' role to SELECT (stream) from this suite's tables.
    // 'scoped' additionally carries a per-subscriber row filter — streamed rows are
    // limited to the caller's own country claim — so the SSE fan-out exercises the
    // row-level-security path (the type layer's compiled filters) end to end, not just
    // column projection.
    Object.assign(publicPolicy.tables[T.clicks], {
      anon: { select: { allow_columns: ["*"] } },
      scoped: {
        select: {
          allow_columns: ["*"],
          filter: { country: { _eq: "{{ jwt.country }}" } },
        },
      },
      // 'metered' carries a numeric literal bound, so the SSE fan-out exercises
      // the storage-domain numeric comparison (the strict integer cast on an
      // integer column) end to end, not just String equality scoping.
      metered: {
        select: {
          allow_columns: ["*"],
          filter: { duration_ms: { _gt: "100" } },
        },
      },
    });
    // `anon` deliberately cannot see `payload` here, which is what makes the
    // Authorization-header test below discriminating: `viewer` keeps the
    // baseline `["*"]`, so the two roles observe different frames. Role
    // matching is exact (pkg/policy: no "*" any-role wildcard), so this
    // entry is the only thing `anon` gets on this table.
    Object.assign(publicPolicy.tables[T.events], {
      anon: {
        select: {
          allow_columns: ["event_id", "type", "user_id", "source", "received_timestamp"],
        },
      },
    });

    await setPolicy(publicPolicy);
  });

  afterAll(async () => {
    // Clean up to ensure we don't bleed public access into other test files
    if (baselinePolicy) {
      await setPolicy(baselinePolicy);
    }
  });

  describe("SSE", () => {
    it("receives events after insert (public/anon)", async () => {
      const whPublic = publicClient();
      const whAuth = dataClient();
      const receivedEvents: any[] = [];
      const id = testId();

      const stream = whPublic.from(T.clicks).stream();
      let unsub: (() => void) | undefined;
      try {
        unsub = stream.subscribe({
          // initial: (result) => console.log("Initial SSE result:", result),
          next: (event) => receivedEvents.push(event),
          // status: (status) => console.log("SSE status:", status),
          error: (err) => console.error("SSE error:", err),
        });

        await stream.connected(5_000);

        const publicInsert = await whAuth.from(T.clicks).insert({
          event_id: id,
          page: "/sse-public-test",
          user_id: "public-user",
          session_id: "sse-sess",
          country: "US",
          duration_ms: 99,
        });
        expect(publicInsert.error).toBeNull();

        await waitForCondition(() => receivedEvents.some((e) => e.data?.event_id === id), 10_000);

        const matchedEvent = receivedEvents.find((e) => e.data?.event_id === id);
        expect(matchedEvent).toBeDefined();
        expect(matchedEvent?.data.user_id).toBe("public-user");
      } finally {
        if (unsub) unsub();
        stream.close();
      }
    });

    it("replays rows accepted before the stream opened, waiting or written (#1007)", async () => {
      const whPublic = publicClient();
      const whAuth = dataClient();
      const since = new Date(Date.now() - 1_000).toISOString();
      const id = testId();

      const insert = await whAuth.from(T.clicks).insert({
        event_id: id,
        page: "/sse-replay-test",
        user_id: "replay-user",
        session_id: "sse-sess",
        country: "US",
        duration_ms: 99,
      });
      expect(insert.error).toBeNull();

      // A stream opened after the row was accepted is sent it by replay.
      const replayed = async () => {
        const received: any[] = [];
        const stream = whPublic.from(T.clicks).stream({ since });
        const unsub = stream.subscribe({
          next: (event) => received.push(event),
          error: (err) => console.error("SSE error:", err),
        });
        try {
          await stream.connected(5_000);
          await waitForCondition(() => received.some((e) => e.data?.event_id === id), 10_000);
        } finally {
          unsub();
          stream.close();
        }
        return received.find((e) => e.data?.event_id === id);
      };

      // Right after the insert the row is still waiting for its batch.
      expect((await replayed())?.data.user_id).toBe("replay-user");

      // Once the worker has written it, the replay reads it from the history.
      await waitForCondition(async (signal) => {
        const r = await chQuery(
          `SELECT event_id FROM default.${T.clicks} WHERE event_id = '${id}'`,
          signal,
        );
        return r.length === 1;
      }, 15_000);
      expect((await replayed())?.data.user_id).toBe("replay-user");
    });

    it("row DateTime columns arrive canonicalized, matching /v1/query (#372)", async () => {
      // Ingest spells the row timestamp with an offset; the wire form everywhere
      // downstream is ClickHouse's OWN rendering of the stored instant, so the
      // SSE frame and the /v1/query rendering are byte-identical — the
      // query/stream clock drift #372 reported. Since the row is produced by the
      // server's writer at validation time, that identity now holds by
      // construction rather than by a canonicalizer agreeing with the server.
      const whPublic = publicClient();
      const whAuth = dataClient();
      const receivedEvents: any[] = [];
      const id = testId();

      const stream = whPublic.from(T.clicks).stream();
      let unsub: (() => void) | undefined;
      try {
        unsub = stream.subscribe({
          next: (event) => receivedEvents.push(event),
          error: (err) => console.error("SSE error:", err),
        });
        await stream.connected(5_000);

        const canonInsert = await whAuth.from(T.clicks).insert({
          event_id: id,
          page: "/canonical-ts",
          user_id: "canon-user",
          session_id: "canon-sess",
          received_timestamp: "2026-06-21T06:00:00.123+02:00",
        });
        expect(canonInsert.error).toBeNull();

        await waitForCondition(() => receivedEvents.some((e) => e.data?.event_id === id), 10_000);
        const frame = receivedEvents.find((e) => e.data?.event_id === id);
        // RFC 3339 in UTC at the column's scale (DateTime64(3) here), the
        // spelling /v1/query renders too.
        expect(frame?.data.received_timestamp).toBe("2026-06-21T04:00:00.123Z");

        // The ClickHouse insert is async behind the stream event — poll the query
        // path until the row lands, then compare the two renderings.
        let queried: any[] = [];
        await waitForCondition(async () => {
          const result = await whAuth
            .from(T.clicks)
            .select("event_id", "received_timestamp")
            .where("event_id", "=", id)
            .fetch();
          queried = result.data ?? [];
          return queried.length === 1;
        }, 15_000);
        expect(queried[0].received_timestamp).toBe(frame?.data.received_timestamp);
      } finally {
        if (unsub) unsub();
        stream.close();
      }
    });

    it("streams a column the public role cannot see (Authorization header)", async () => {
      // The end-to-end proof that the credential move works. It has to be a
      // column `anon` is denied: `/v1/stream` does not reject a missing
      // token, it answers with whatever `default_role` may see — so a test
      // against a table both roles can read fully would pass just as happily
      // with the header dropped, which is exactly what it is meant to catch.
      const whAuth = dataClient();
      const whPublic = publicClient();
      const id = testId();

      const authEvents: any[] = [];
      const anonEvents: any[] = [];

      const authStream = whAuth.from(T.events).stream();
      const anonStream = whPublic.from(T.events).stream();
      let unsubAuth: (() => void) | undefined;
      let unsubAnon: (() => void) | undefined;

      try {
        unsubAuth = authStream.subscribe({
          next: (event) => authEvents.push(event),
          error: (err) => console.error("authed SSE error:", err),
        });
        unsubAnon = anonStream.subscribe({
          next: (event) => anonEvents.push(event),
          error: (err) => console.error("anon SSE error:", err),
        });

        await authStream.connected(20_000);
        await anonStream.connected(20_000);

        const inserted = await whAuth.from(T.events).insert({
          event_id: id,
          type: "sse-auth-test",
          user_id: "auth-user",
          payload: '{"secret":"viewer-only"}',
          source: "web",
        });
        // Without this, a failed write shows up as two 10s timeouts blaming
        // the stream for an event that was never published.
        expect(inserted.error).toBeNull();

        await waitForCondition(() => authEvents.some((e) => e.data?.event_id === id), 10_000);
        await waitForCondition(() => anonEvents.some((e) => e.data?.event_id === id), 10_000);

        const authed = authEvents.find((e) => e.data?.event_id === id);
        const anon = anonEvents.find((e) => e.data?.event_id === id);

        // Authenticated as `viewer` via the header: the restricted column is present.
        expect(authed?.data.payload).toBe('{"secret":"viewer-only"}');
        // Same table, same event, no credential: the server projected it away.
        // If the SDK stopped sending Authorization, the first assertion would
        // see this frame instead.
        expect(anon).toBeDefined();
        expect(anon?.data.payload).toBeUndefined();
        expect(anon?.data.event_id).toBe(id);
      } finally {
        if (unsubAuth) unsubAuth();
        if (unsubAnon) unsubAnon();
        authStream.close();
        anonStream.close();
      }
    });

    it("ends when its token expires, and goes on under the next one (#239)", async () => {
      // The first token lasts a few seconds, the rest an hour. The stream has
      // to come back by itself, as `viewer`: `payload` is a column `anon` is
      // denied, so a row carrying it proves the new token authenticated.
      let connects = 0;
      const wh = createClient({
        baseURL: WH_URL,
        auth: () => {
          connects += 1;
          const claims = { sub: "test-viewer", role: "viewer", tenant_id: "acme" };
          return makeJWT(claims, JWT_SECRET, connects === 1 ? 3 : 3600);
        },
      });
      const id = testId();
      const events: any[] = [];
      const errors: any[] = [];
      const stream = wh.from(T.events).stream();
      let unsub: (() => void) | undefined;
      try {
        unsub = stream.subscribe({
          next: (event) => events.push(event),
          error: (err) => errors.push(err),
        });
        await stream.connected(5_000);
        await waitForCondition(() => connects >= 2, 10_000);

        // Sent while the stream may still be reconnecting: the resume covers it.
        const inserted = await dataClient().from(T.events).insert({
          event_id: id,
          type: "sse-expiry-test",
          user_id: "u",
          payload: '{"secret":"viewer-only"}',
          source: "web",
        });
        expect(inserted.error).toBeNull();
        await waitForCondition(() => events.some((e) => e.data?.event_id === id), 10_000);
        expect(events.find((e) => e.data?.event_id === id)?.data.payload).toBe(
          '{"secret":"viewer-only"}',
        );
        expect(connects).toBe(2);
        expect(errors).toEqual([]);
      } finally {
        if (unsub) unsub();
        stream.close();
      }
    });

    it("refuses a token that has expired, rather than stream as the default role (#239)", async () => {
      // `anon`, the default role here, may stream this table.
      const url = `${WH_URL}/v1/stream?table=${T.clicks}`;
      const expired = makeExpiredJWT({ sub: "expired-user", role: "viewer", tenant_id: "acme" });
      const res = await fetch(url, { headers: { Authorization: `Bearer ${expired}` } });
      expect(res.status).toBe(401);
      expect(await res.json()).toEqual({ error: "token expired" });
    });

    it("applies the role's row filter per subscriber (row-level scoping)", async () => {
      // Two subscribers, same 'scoped' role but different country claims. The role's
      // filter (country = {{ jwt.country }}) must be evaluated per subscriber against
      // the full event, so each sees only its own country's rows over the live stream —
      // the #319 row-level-security guarantee, exercised end to end on SSE.
      const inserter = dataClient(); // viewer may insert into this suite's tables
      const usClient = authClient("scoped", { country: "US" });
      const caClient = authClient("scoped", { country: "CA" });
      const usEvents: any[] = [];
      const caEvents: any[] = [];
      const usId = testId();
      const caId = testId();

      const usStream = usClient.from(T.clicks).stream();
      const caStream = caClient.from(T.clicks).stream();
      let unsubUs: (() => void) | undefined;
      let unsubCa: (() => void) | undefined;
      try {
        unsubUs = usStream.subscribe({
          next: (e) => usEvents.push(e),
          error: (err) => console.error("US SSE error:", err),
        });
        unsubCa = caStream.subscribe({
          next: (e) => caEvents.push(e),
          error: (err) => console.error("CA SSE error:", err),
        });
        await usStream.connected(20_000);
        await caStream.connected(20_000);

        // One row per country; the filter must route each to only its matching subscriber.
        const base = { page: "/scoped", user_id: "u", session_id: "s", duration_ms: 1 };
        // A failed write would otherwise surface as a stream timeout below,
        // blaming the subscriber for a row that was never published.
        for (const row of [
          { ...base, event_id: usId, country: "US" },
          { ...base, event_id: caId, country: "CA" },
        ]) {
          expect((await inserter.from(T.clicks).insert(row)).error).toBeNull();
        }

        // Each subscriber receives its own country's row.
        await waitForCondition(() => usEvents.some((e) => e.data?.event_id === usId), 10_000);
        await waitForCondition(() => caEvents.some((e) => e.data?.event_id === caId), 10_000);

        // Barrier rows make the cross-absence checks deterministic: SSE frames on one
        // connection are strictly ordered behind the same subject, so a leaked
        // cross-country row published *before* a barrier must be parsed before the
        // barrier row is — once each stream has seen its barrier, absence is proven,
        // not just "not yet arrived".
        const usBarrierId = testId();
        const caBarrierId = testId();
        for (const row of [
          { ...base, event_id: usBarrierId, country: "US" },
          { ...base, event_id: caBarrierId, country: "CA" },
        ]) {
          expect((await inserter.from(T.clicks).insert(row)).error).toBeNull();
        }
        await waitForCondition(
          () => usEvents.some((e) => e.data?.event_id === usBarrierId),
          10_000,
        );
        await waitForCondition(
          () => caEvents.some((e) => e.data?.event_id === caBarrierId),
          10_000,
        );

        expect(usEvents.some((e) => e.data?.event_id === caId)).toBe(false);
        expect(caEvents.some((e) => e.data?.event_id === usId)).toBe(false);
        expect(usEvents.some((e) => e.data?.event_id === caBarrierId)).toBe(false);
        expect(caEvents.some((e) => e.data?.event_id === usBarrierId)).toBe(false);
      } finally {
        if (unsubUs) unsubUs();
        if (unsubCa) unsubCa();
        usStream.close();
        caStream.close();
      }
    });

    it("evaluates a numeric row filter in the column's storage domain (UInt32 threshold)", async () => {
      // 'metered' scopes delivery to duration_ms > 100 over a UInt32 column: the
      // constant is read through the strict integer cast for the column's type,
      // and both operands compare in the column's storage domain — the #381
      // storage-domain path, pinned end to end on SSE.
      const inserter = dataClient();
      const client = authClient("metered");
      const events: any[] = [];
      const lowId = testId();
      const highId = testId();

      const stream = client.from(T.clicks).stream();
      let unsub: (() => void) | undefined;
      try {
        unsub = stream.subscribe({
          next: (e) => events.push(e),
          error: (err) => console.error("metered SSE error:", err),
        });
        await stream.connected(20_000);

        const base = { page: "/metered", user_id: "u", session_id: "s" };
        // Below the bound first, above it second: frames on one connection are
        // strictly ordered behind the same subject, so receiving the high row
        // proves the low row was withheld, not merely late.
        for (const row of [
          { ...base, event_id: lowId, duration_ms: 100 },
          { ...base, event_id: highId, duration_ms: 250 },
        ]) {
          expect((await inserter.from(T.clicks).insert(row)).error).toBeNull();
        }

        await waitForCondition(() => events.some((e) => e.data?.event_id === highId), 10_000);
        expect(events.some((e) => e.data?.event_id === lowId)).toBe(false);
      } finally {
        if (unsub) unsub();
        stream.close();
      }
    });
  });
});
