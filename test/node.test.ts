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
test("require the site owner and disclaimer approval on every network", () => {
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
  const operator = {
    params: { disclaimerApproved: true },
    operatorBrowser: true,
  };
  assert.throws(() => load(operator), /profile/);
  const visible = {
    ...operator,
    browserPath: "/chrome",
    profileDir: "/profile",
  };
  assert.ok(load(visible).counties.duval.operatorBrowser);
  const managed = { ...visible, interactiveBrowser: true };
  assert.ok(load(managed).counties.duval.interactiveBrowser);
  assert.throws(
    () => load({ ...managed, operatorBrowser: false }),
    /operator/i,
  );
  assert.throws(
    () => load({ ...managed, pacing: { concurrency: 2 } }),
    /serial/i,
  );
  const assigned = { ...base, ...managed };
  for (const other of [
    { ...assigned, site: "elsewhere" },
    { ...assigned, profileDir: "/other" },
  ])
    assert.throws(
      () =>
        readConfig(
          JSON.stringify({
            ...c,
            counties: { duval: assigned, second: other },
          }),
        ),
      /dedicated/i,
    );
  const browserSearchUrl = "https://or.duvalclerk.com/searchPost/form";
  const search = { ...visible, browserSearchUrl };
  assert.equal(load(search).counties.duval.browserSearchUrl, browserSearchUrl);
  assert.throws(() => load({ ...search, operatorBrowser: false }), /search/i);
  for (const url of [
    "http://or.duvalclerk.com/search",
    "https://other.invalid/search",
    "https://user@or.duvalclerk.com/search",
    browserSearchUrl + "?action=other",
    browserSearchUrl + "#other",
  ])
    assert.throws(() => load({ ...search, browserSearchUrl: url }));
  assert.throws(
    () =>
      load({
        ...visible,
        browserPdfRedirect: { from: "/viewer", directory: "/files/" },
      }),
    /redirect/i,
  );
  const form = {
    url: "https://or.duvalclerk.com/signin",
    deniedPath: "/Message.aspx",
    region: "us-east-2",
    username: "/fixture/user",
    password: "/fixture/pass",
  };
  const login = (options: object, concurrency = 1) =>
    load({
      enabled: false,
      login: { ...form, ...options },
      pacing: { concurrency },
    });
  assert.ok(login({}).counties.duval.login);
  assert.throws(() => login({ deniedPath: undefined }), /deniedPath/);
  assert.throws(
    () => login({ deniedPath: "/Message.aspx?key=1" }),
    /deniedPath/,
  );
  assert.throws(() => login({}, 2));
  assert.throws(
    () =>
      load({
        enabled: false,
        login: form,
        browserPath: "/chrome",
        profileDir: "/profile",
      }),
    /one session/,
  );
  assert.throws(() => login({ url: "https://example.invalid/signin" }));
  assert.throws(() => login({ url: "http://or.duvalclerk.com/signin" }));
  assert.throws(() => login({ url: form.url + "?data=secret" }));
  assert.throws(() => login({ password: form.username }));
  assert.throws(() => login({ password: "literal" }));
  const cached = (options: object) =>
    load({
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
  assert.throws(() => load({}), /disclaimer/);
  const approved = { params: { disclaimerApproved: true } };
  const current = load(approved);
  assert.ok(current.counties.duval.enabled);
  // Old configuration files must be safe to load and clean up during rollout.
  assert.deepEqual(load({ ...approved, exitIp: "192.0.2.1" }), current);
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
const demo = {
  county: "demo",
  site: "demo",
  pacing: { minGapMs: 100 },
} as County;
test(
  "an ownership failure unblocks the next county on that site without stalling another site",
  { timeout: 3000 },
  async (t) => {
    const starts = new Map<string, Promise<number>>();
    const owner = Promise.withResolvers<void>();
    const calls: string[] = [];
    t.mock.method(
      globalThis,
      "fetch",
      async (_url: string, init: RequestInit) => {
        const { county } = JSON.parse(String(init.body));
        calls.push(county);
        return Response.json({ id: county });
      },
    );
    const gate = (c: County, verify = async () => {}) =>
      requestGate("http://localhost", c, verify, starts);
    const first = assert.rejects(
      gate(demo, () => owner.promise).acquire(),
      /owner changed/,
    );
    const next = gate({ ...demo, county: "next" }).acquire();
    await gate({ ...demo, site: "other", county: "other" }).acquire();
    assert.deepEqual(calls, ["other"]);
    owner.reject(Error("owner changed"));
    await first;
    assert.equal(await next, "next");
    assert.deepEqual(calls, ["other", "next"]);
  },
);

test("a 429 stops slot refills without charging the document a retry", async (t) => {
  t.mock.method(globalThis, "fetch", async () => Response.json({ id: "held" }));
  const access = requestGate(
    "http://localhost",
    demo,
    async () => {},
    new Map(),
  );
  const id = await access.acquire();
  assert.equal(access.blocked, false);
  await access.release(id, 429);
  assert.equal(access.blocked, true);
});

test("a source waits for a slot on a site it shares instead of giving up", async (t) => {
  const pacing = { minGapMs: 0, concurrency: 1, clearChallenge: 0 };
  const { state } = permit(undefined, pacing, Date.now(), "other source");
  let refused = 0;
  t.mock.method(globalThis, "fetch", async () => {
    const decision = permit(state, pacing, Date.now(), "ours");
    if (!decision.id && ++refused === 2)
      report(state, "other source", 200, Date.now());
    return Response.json({ id: decision.id, wait: decision.wait });
  });
  const gate = requestGate(
    "http://localhost",
    { ...demo, pacing } as County,
    async () => {},
    new Map(),
  );
  assert.equal(await gate.acquire(), "ours");
  assert.equal(refused, 2);
});

test("each request checks ownership then contacts only the shared site pacer", async (t) => {
  const calls: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: string) => {
    calls.push(url);
    return Response.json({ id: "lease" });
  });
  let assigned = true;
  const gate = requestGate(
    "http://localhost",
    demo,
    async () => {
      calls.push("verify");
      if (!assigned) throw Error("owner changed");
    },
    new Map(),
  );
  const id = await gate.acquire();
  await gate.release(id, 200);
  assigned = false;
  await assert.rejects(gate.acquire(), /owner changed/);
  assert.ok(gate.blocked);
  assert.deepEqual(calls, [
    "verify",
    "http://localhost/SitePacer/demo/acquire",
    "http://localhost/SitePacer/demo/release",
    "verify",
  ]);
});

import { ledger } from "../src/ledger.ts";
import { planBatch } from "../src/batch.ts";
import type { Row } from "../src/archive.ts";
const documents = (n: number): Row[] =>
  Array.from({ length: n }, (_, i) => ({
    state: "FL",
    county: "demo",
    recordDate: "2026-12-01",
    instrumentNumber: String(i),
    requestIdentifier: "demo:" + i,
  }));

test("plan only the first new document by default and leave later years alone", async () => {
  const rows = documents(4);
  const checked: string[] = [];
  const results = await planBatch(rows, async (row) => {
    checked.push(row.instrumentNumber);
    return row !== rows[2];
  });
  assert.deepEqual(results, ["skipped", "skipped", "fetch"]);
  assert.deepEqual(checked, ["0", "1", "2"]);
});

test("plan a bounded run of misses among hits without starting another year", async () => {
  const rows = documents(8);
  const has = async (row: Row) => row === rows[1];
  assert.deepEqual(await planBatch(rows, has, 3), [
    "fetch",
    "skipped",
    "fetch",
    "fetch",
  ]);
  rows[3].recordDate = "2025-12-23";
  assert.deepEqual(await planBatch(rows, has, 3), [
    "fetch",
    "skipped",
    "fetch",
  ]);
});

test("never fetch the same normalized archive path in parallel", async () => {
  const rows = documents(3);
  rows[0].instrumentNumber = "123/4";
  rows[2].instrumentNumber = "123_4";
  assert.deepEqual(await planBatch(rows, async () => false, 4), [
    "fetch",
    "fetch",
  ]);
});

test("a portal cooldown allows skips and stops at the first missing document", async () => {
  const rows = documents(12);
  const has = async (row: Row) => row !== rows[9];
  assert.deepEqual(await planBatch(rows, has, 0), Array(9).fill("skipped"));
  assert.deepEqual(await planBatch(rows.slice(9), has, 0), []);
  assert.deepEqual(
    await planBatch(rows, async () => true),
    Array(12).fill("skipped"),
  );
});

test("an inventory error stops the plan without requesting the document", async () => {
  const rows = documents(4);
  const has = async (row: Row) => {
    if (row === rows[1] || row === rows[3]) throw Error("unreadable");
    return row === rows[0];
  };
  assert.deepEqual(await planBatch(rows, has, 2), ["skipped", "transient"]);
  assert.deepEqual(await planBatch(rows.slice(2), has), ["fetch"]);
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
  const batch = await object.next(ctx, { lane, limit: 1 });
  assert.deepEqual(batch, { head: 0, rows: rows.slice(0, 64) });
  const update = {
    lane,
    head: 0,
    outcomes: [...Array(15).fill("skipped"), "stored"],
    retryMs: 1000,
  } as const;
  await object.finish(ctx, update);
  assert.deepEqual(await object.next(ctx, { lane, limit: 1 }), {
    head: 16,
    rows: rows.slice(16),
  });
  assert.equal((await object.status(ctx)).skipped, 15);
  assert.equal((await object.status(ctx)).stored, 16);
  await assert.rejects(object.finish(ctx, update), /batch/i);
  assert.equal((await object.status(ctx)).history, 51);
  await object.finish(ctx, {
    lane,
    head: 16,
    outcomes: Array(51).fill("skipped"),
    retryMs: 1000,
  });
  assert.equal((await object.status(ctx)).history, 0);
  assert.equal((await object.status(ctx)).stored, 67);
  assert.equal((await object.status(ctx)).skipped, 66);
  assert.equal(await object.lookup(ctx, rows[66].requestIdentifier), "stored");
});

test("consecutive downloads read only a small queue window until an archive hit", async () => {
  const { ctx, object } = ledgerFixture();
  const rows = documents(12);
  const lane = "recent";
  await object.enqueue(ctx, { lane, rows });
  await object.finish(ctx, {
    lane,
    head: 0,
    outcomes: ["stored"],
    retryMs: 1000,
  });
  assert.deepEqual(await object.next(ctx, { lane, limit: 1 }), {
    head: 1,
    rows: [rows[1]],
  });
  await object.finish(ctx, {
    lane,
    head: 1,
    outcomes: ["skipped"],
    retryMs: 1000,
  });
  assert.deepEqual(await object.next(ctx, { lane, limit: 1 }), {
    head: 2,
    rows: rows.slice(2),
  });
});

test("mixed completions save successes and independently delay only failed rows", async () => {
  const { ctx, object } = ledgerFixture();
  const lane = "history";
  const rows = documents(9);
  const retries: string[] = [];
  Object.assign(ctx, {
    date: { now: async () => 0 },
    objectSendClient: () => ({ wake: (id: string) => retries.push(id) }),
  });
  await object.enqueue(ctx, { lane, rows });
  await object.finish(ctx, {
    lane,
    head: 0,
    retryMs: 1000,
    outcomes: [
      "transient",
      "stored",
      "skipped",
      "missing",
      "blocked",
      "stored",
    ],
  });
  assert.deepEqual(retries, ["row:demo:0", "row:demo:3", "row:demo:4"]);
  assert.deepEqual(await object.status(ctx), {
    recent: 0,
    recovery: 0,
    review: 0,
    history: 3,
    stored: 3,
    skipped: 1,
    delayed: 3,
  });
  for (const i of [1, 2, 5])
    assert.equal(await object.lookup(ctx, rows[i].requestIdentifier), "stored");
  for (const [i, attempt, due] of [
    [0, 1, 1000],
    [3, 1, 86400000],
    [4, 0, 1000],
  ]) {
    const record = await object.lookup(ctx, rows[i].requestIdentifier);
    assert.ok(record && typeof record !== "string");
    assert.equal(record.attempt, attempt);
    assert.equal(record.due, due);
  }
  assert.deepEqual(await object.next(ctx, { lane, limit: 2 }), {
    head: 6,
    rows: rows.slice(6),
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
    outcomes: ["transient"],
    retryMs: 1000,
  });
  assert.equal((await object.status(ctx)).review, 1);
  assert.equal(await object.retry(ctx, id), true);
  assert.equal(await object.retry(ctx, id), false);
  assert.deepEqual(await object.next(ctx, { lane: "recovery", limit: 1 }), {
    head: 0,
    rows: [row],
  });
  assert.equal((await object.status(ctx)).review, 0);
  await object.finish(ctx, {
    lane: "recovery",
    head: 0,
    outcomes: ["stored"],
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
    outcomes: ["skipped"],
    retryMs: 1000,
  });
  await object.enqueue(ctx, { lane: "history", rows: [old] });
  assert.equal((await object.status(ctx)).stored, 2);
  assert.equal((await object.status(ctx)).skipped, 1);
  assert.equal(await object.next(ctx, { lane: "history", limit: 1 }), null);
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
