import { test } from "node:test";
import assert from "node:assert/strict";
import { schedule } from "../src/schedule.ts";

test("catch up every missed local date after a long outage before returning to history", () => {
  const policy = {
    timeZone: "America/Phoenix",
    runAt: "02:00",
    lookbackDays: 2,
  };
  const now = Date.parse("2026-12-10T10:00Z");
  assert.deepEqual(schedule(policy, now, "2026-12-05"), {
    from: "2026-12-06",
    to: "2026-12-10",
  });
});

test("respect local nightly time, overlap on each new day and deduplicate same-day polls", () => {
  const p = { timeZone: "America/Phoenix", runAt: "02:00", lookbackDays: 3 };
  assert.equal(
    schedule(p, Date.parse("2026-12-10T08:59Z"), "2026-12-09"),
    null,
  );
  assert.equal(
    schedule(p, Date.parse("2026-12-10T09:01Z"), "2026-12-10"),
    null,
  );
  assert.deepEqual(schedule(p, Date.parse("2026-12-10T09:01Z"), "2026-12-09"), {
    from: "2026-12-08",
    to: "2026-12-10",
  });
});

import { readConfig } from "../src/config.ts";
test("reject unsafe startup without the site owner, exit pin or disclaimer approval", () => {
  const c = {
    nodeId: "studio",
    storage: { provider: "filesystem", root: "/tmp/test" },
    counties: {
      duval: {
        state: "FL",
        site: "acclaim",
        enabled: true,
        hosts: ["or.duvalclerk.com"],
        docTypes: ["MTG"],
        packagePath: "/tmp/duval.zip",
        sha256: "a".repeat(64),
        backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
      },
    },
  };
  assert.throws(() => readConfig(JSON.stringify(c)), /owner/);
  const base = {
    ...c.counties.duval,
    owner: "studio",
    requiresDisclaimer: true,
  };
  const load = (extras: object) =>
    readConfig(
      JSON.stringify({ ...c, counties: { duval: { ...base, ...extras } } }),
    );
  const cached = (options: object) =>
    load({
      exitIp: "192.0.2.1",
      params: { disclaimerApproved: true },
      backfill: {
        ...base.backfill,
        cachedIndex: "indexes/duval/old/",
        ...options,
      },
    });
  assert.ok(cached({}).counties.duval.backfill?.cachedIndex);
  assert.throws(
    () => cached({ cachedIndex: "indexes/other/old/" }),
    /backfill/,
  );
  assert.throws(
    () => cached({ importIndex: "indexes/duval/other/" }),
    /backfill/,
  );
  assert.throws(() => load({}), /exitIp/);
  assert.throws(() => load({ exitIp: "192.0.2.1" }), /disclaimer/);
  assert.equal(
    load({ exitIp: "192.0.2.1", params: { disclaimerApproved: true } }).counties
      .duval.enabled,
    true,
  );
});

import { permit, report } from "../src/pacer.ts";
test("a crashed request releases capacity on expiry and a stale release cannot free its successor", () => {
  const p = { minGapMs: 1000, dailyCap: 10, concurrency: 1, clearChallenge: 0 };
  const first = permit(undefined, p, 0, "first");
  assert.equal(first.id, "first");
  assert.ok(permit(first.state, p, 500, "second").wait);
  const next = permit(first.state, p, 600000, "second");
  assert.equal(next.id, "second");
  assert.ok(
    permit(report(next.state, "first", 200, 600001), p, 602000, "third").wait,
  );
});
test("site limits survive reports and retries across counties", () => {
  const p = { minGapMs: 1500, dailyCap: 2, concurrency: 2, clearChallenge: 0 };
  const { state } = permit(undefined, p, 0, "a");
  assert.equal(permit(state, p, 50, "b").wait, 1450);
  report(state, "a", 429, 100);
  assert.equal(permit(state, p, 2100, "b").wait, 898000);
  assert.equal(permit(state, p, 901000, "b").id, "b");
  assert.equal(state.next, 86400000);
  assert.equal(permit(state, p, 905000, "c").wait, 86400000 - 905000);
  assert.equal(permit(state, p, 86400000, "c").id, "c");
});
test("a challenged site remains stopped until an operator advances the clearance generation", () => {
  const p = { minGapMs: 100, dailyCap: 100, concurrency: 1, clearChallenge: 2 };
  const { state } = permit(undefined, p, 0, "x");
  report(state, "x", 200, 100);
  assert.ok(permit({ ...state, challengedAt: 2 }, p, 10000, "y").blocked);
  assert.equal(
    permit(
      { ...state, challengedAt: 2 },
      { ...p, clearChallenge: 3 },
      10000,
      "y",
    ).id,
    "y",
  );
});

import { requestGate } from "../src/pacer.ts";
import type { County } from "../src/config.ts";
test("a failed ownership or exit check does not consume the portal quota", async (t) => {
  const calls: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: string) => {
    calls.push(url);
    return url.startsWith("https:")
      ? new Response("192.0.2.2")
      : Response.json({ id: "lease" });
  });
  const cfg = { county: "demo", site: "demo", exitIp: "192.0.2.1" } as County;
  const gate = requestGate("http://localhost", cfg, async () => {});
  await assert.rejects(gate.acquire(), /Exit IP/);
  assert.ok(gate.blocked);
  const unassigned = requestGate(
    "http://localhost",
    { ...cfg, exitIp: "192.0.2.2" },
    async () => {
      throw Error("owner changed");
    },
  );
  await assert.rejects(unassigned.acquire(), /owner changed/);
  assert.deepEqual(calls, [
    "https://api64.ipify.org",
    "https://api64.ipify.org",
  ]);
});

import { ledger } from "../src/ledger.ts";
import { processBatch } from "../src/batch.ts";
import type { Row } from "../src/archive.ts";
const documents = (n: number): Row[] =>
  Array.from({ length: n }, (_, i) => ({
    state: "FL",
    county: "demo",
    recordDate: "2026-12-01",
    instrumentNumber: String(i),
    requestIdentifier: "demo:" + i,
  }));

test("start the first missing download in order while later metadata checks are in flight", async () => {
  const rows = documents(12);
  const seen: string[] = [];
  const fetched: string[] = [];
  const slow = Promise.withResolvers<boolean>();
  const started = Promise.withResolvers<void>();
  const work = processBatch(
    rows,
    async (row) => {
      seen.push(row.instrumentNumber);
      if (row === rows[3]) return slow.promise;
      return row !== rows[2] && row !== rows[4];
    },
    async (row) => {
      fetched.push(row.instrumentNumber);
      started.resolve();
      return "stored";
    },
  );
  await started.promise;
  assert.equal(seen.length, 8);
  assert.deepEqual(fetched, ["2"]);
  slow.resolve(true);
  assert.deepEqual(await work, { skipped: 2, result: "stored" });
});

test("a portal cooldown allows metadata checks and stops at the first missing receipt", async () => {
  const rows = documents(12);
  const has = async (row: Row) => row !== rows[9];
  assert.deepEqual(await processBatch(rows, has), { skipped: 9 });
  assert.deepEqual(await processBatch(rows.slice(9), has), { skipped: 0 });
  assert.deepEqual(await processBatch(rows, async () => true), { skipped: 12 });
});

test("a receipt error stops the acknowledged prefix and never becomes a portal request", async () => {
  const rows = documents(4);
  const has = async (row: Row) => {
    if (row === rows[1] || row === rows[3]) throw Error("unreadable");
    return row === rows[0];
  };
  assert.deepEqual(
    await processBatch(rows, has, async () => assert.fail("unexpected fetch")),
    { skipped: 1, result: "transient" },
  );
  assert.deepEqual(
    await processBatch(rows.slice(2), has, async () => "stored"),
    { skipped: 0, result: "stored" },
  );
});
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
function ledgerFixture() {
  const rows = new Map<string, unknown>();
  const ctx = {
    get: async (k: string) => structuredClone(rows.get(k) ?? null),
    set: (k: string, v: unknown) => rows.set(k, structuredClone(v)),
    clear: (k: string) => rows.delete(k),
  } as unknown as ObjectContext;
  const { object } = ledger as unknown as {
    object: VirtualObject<typeof ledger>;
  };
  return { rows, ctx, object };
}

test("a batch commits only its checked prefix and protects later entries from stale acknowledgements", async () => {
  const { ctx, object } = ledgerFixture();
  const rows = documents(67);
  const lane = "history";
  await object.enqueue(ctx, { lane, rows });
  const batch = await object.next(ctx, lane);
  assert.deepEqual(batch, { head: 0, rows: rows.slice(0, 64) });
  const update = {
    lane,
    head: 0,
    skipped: 15,
    result: "stored",
    retryMs: 1000,
  } as const;
  await object.finish(ctx, update);
  assert.deepEqual(await object.next(ctx, lane), {
    head: 16,
    rows: rows.slice(16),
  });
  assert.equal((await object.status(ctx)).skipped, 15);
  assert.equal((await object.status(ctx)).stored, 16);
  await assert.rejects(object.finish(ctx, update), /batch/i);
  assert.equal((await object.status(ctx)).history, 51);
  await object.finish(ctx, { lane, head: 16, skipped: 51, retryMs: 1000 });
  assert.equal((await object.status(ctx)).history, 0);
  assert.equal((await object.status(ctx)).stored, 67);
  assert.equal((await object.status(ctx)).skipped, 66);
  assert.equal(await object.lookup(ctx, rows[66].requestIdentifier), "stored");
});

test("audit flags survive a recovery batch without retrying existing documents", async () => {
  const { ctx, object } = ledgerFixture();
  const rows = documents(5);
  const lane = "recovery";
  await object.enqueue(ctx, { lane, rows });
  await object.finish(ctx, {
    lane,
    head: 0,
    skipped: 3,
    audit: [0, 2],
    result: "stored",
    retryMs: 1000,
  });
  const counts = await object.status(ctx);
  assert.equal(counts.audit, 2);
  assert.equal(counts.skipped, 3);
  assert.equal(counts.stored, 4);
  assert.equal(counts.delayed, 0);
  assert.equal(counts.review, 0);
  assert.equal(await object.lookup(ctx, rows[2].requestIdentifier), "audit");
  assert.equal(await object.lookup(ctx, rows[3].requestIdentifier), "stored");
  assert.equal(await object.retry(ctx, rows[0].requestIdentifier), false);
  await object.enqueue(ctx, { lane, rows });
  assert.deepEqual(await object.next(ctx, lane), {
    head: 4,
    rows: rows.slice(4),
  });
});

test("audit flags cannot claim a download or count the same skipped row twice", async () => {
  const { ctx, object } = ledgerFixture();
  const lane = "history";
  await object.enqueue(ctx, { lane, rows: documents(3) });
  for (const audit of [[1], [0, 0], [-1], [0.5]]) {
    await assert.rejects(
      object.finish(ctx, {
        lane,
        head: 0,
        skipped: 1,
        audit,
        result: "stored",
        retryMs: 1000,
      }),
      /batch/i,
    );
  }
  assert.equal((await object.status(ctx)).history, 3);
});

test("consecutive new downloads avoid repeating the same lookahead until an archive hit", async () => {
  const { ctx, object } = ledgerFixture();
  const rows = documents(12);
  const lane = "recent";
  await object.enqueue(ctx, { lane, rows });
  await object.finish(ctx, {
    lane,
    head: 0,
    skipped: 0,
    result: "stored",
    retryMs: 1000,
  });
  assert.deepEqual(await object.next(ctx, lane), { head: 1, rows: [rows[1]] });
  await object.finish(ctx, { lane, head: 1, skipped: 1, retryMs: 1000 });
  assert.deepEqual(await object.next(ctx, lane), {
    head: 2,
    rows: rows.slice(2),
  });
});

test("only a document in review can be manually retried and it re-enters recovery once", async () => {
  const { rows, ctx, object } = ledgerFixture();
  const id = "demo-or:1";
  assert.equal(await object.retry(ctx, id), false);
  const row = {
    requestIdentifier: id,
    county: "demo",
    state: "FL",
    recordDate: "2026-11-02",
    instrumentNumber: "1",
  };
  await object.enqueue(ctx, { lane: "history", rows: [row] });
  assert.equal(await object.retry(ctx, id), false);
  rows.set("row:" + id, { row, attempt: 7 });
  await object.finish(ctx, {
    lane: "history",
    head: 0,
    skipped: 0,
    result: "transient",
    retryMs: 1000,
  });
  assert.equal((await object.status(ctx)).review, 1);
  assert.equal(await object.retry(ctx, id), true);
  assert.equal(await object.retry(ctx, id), false);
  assert.deepEqual(await object.next(ctx, "recovery"), {
    head: 0,
    rows: [row],
  });
  assert.equal((await object.status(ctx)).review, 0);
  await object.finish(ctx, {
    lane: "recovery",
    head: 0,
    skipped: 0,
    result: "stored",
    retryMs: 1000,
  });
  assert.equal(await object.retry(ctx, id), false);
  assert.equal((await object.status(ctx)).recovery, 0);
  assert.equal((await object.status(ctx)).stored, 1);
  // Existing Restate counts predate the skip counter.
  const counts = rows.get("counts") as { skipped?: number };
  delete counts.skipped;
  const old = { ...row, requestIdentifier: "demo-or:2", instrumentNumber: "2" };
  await object.enqueue(ctx, { lane: "history", rows: [old] });
  await object.finish(ctx, {
    lane: "history",
    head: 1,
    skipped: 1,
    retryMs: 1000,
  });
  await object.enqueue(ctx, { lane: "history", rows: [old] });
  assert.equal((await object.status(ctx)).stored, 2);
  assert.equal((await object.status(ctx)).skipped, 1);
  assert.equal(await object.next(ctx, "history"), null);
});

test("PDF delivery configuration requires a dedicated browser and a specific directory", () => {
  const source = {
    state: "AZ",
    site: "county",
    owner: "studio",
    hosts: ["example.invalid"],
    docTypes: ["DT"],
    packagePath: "/tmp/fixture.zip",
    sha256: "a".repeat(64),
    browserPath: "/tmp/chrome",
    profileDir: "/tmp/profile",
  };
  const load = (extras: object) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/test" },
        counties: { county: { ...source, ...extras } },
      }),
    );
  const browserPdfRedirect = {
    from: "/recdocdata/unofficialpdfdocs.aspx",
    directory: "/UnOfficialDocs/pdf/",
  };
  assert.deepEqual(
    load({ browserPdfRedirect }).counties.county.browserPdfRedirect,
    browserPdfRedirect,
  );
  for (const directory of ["/", "/../", "/docs", "//example.invalid/"]) {
    assert.throws(() =>
      load({ browserPdfRedirect: { ...browserPdfRedirect, directory } }),
    );
  }
  assert.throws(() => load({ browserPdfRedirect, browserPath: undefined }));
});
