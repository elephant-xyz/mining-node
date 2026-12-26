import { test, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import AdmZip from "adm-zip";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
import {
  isSharedInputCounty,
  readConfig,
  resolveSourceConfig,
  type PacingPolicy,
} from "../src/config.ts";
import { paced } from "../src/mining-worker.ts";
import {
  createLocalPacer,
  permit,
  providerPacer,
  report,
  sitePacer,
  type SiteState,
} from "../src/pacer.ts";
import { services } from "../src/services.ts";
import {
  createRuntimeHarness,
  sha256,
  tmpRoot,
  type ServiceDef,
} from "./shared-input-harness.ts";

const policy = {
  minGapMs: 100,
  dailyCap: 8,
  concurrency: 1,
  clearChallenge: 0,
};
test("a longer Retry-After survives later requests, malformed values cannot shorten a 429", () => {
  const now = Date.parse("2026-12-15T14:00:00Z");
  for (const [status, header, seconds] of [
    [429, "3600", 3600],
    [403, "Tue, 15 Dec 2026 15:00:00 GMT", 3600],
    [503, "60", 60],
    [429, "bad", 900],
    [429, "20", 900],
    [200, "3600", 0],
  ] as const) {
    const { state } = permit(undefined, policy, now - 1000, "a");
    report(state, "a", status, now, header);
    assert.equal(permit(state, policy, now, "b").wait ?? 0, 1000 * seconds);
  }
});

const county = {
  owner: "studio",
  enabled: true,
  state: "TX",
  hosts: ["example.org"],
  packagePath: "/tmp/example.zip",
  sha256: "b".repeat(64),
  docTypes: ["DT"],
  recent: { timeZone: "UTC" },
  pacing: policy,
};
test("two distinct sites may share a group gap while keeping independent challenge approvals", () => {
  const group = { name: "shared", minGapMs: 500 };
  const cfg = (gap: number) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/data" },
        counties: {
          a: { ...county, site: "a", pacing: { ...policy, group } },
          b: {
            ...county,
            site: "b",
            pacing: {
              ...policy,
              clearChallenge: 2,
              group: { ...group, minGapMs: gap },
            },
          },
        },
      }),
    );
  assert.deepEqual(cfg(500).counties.b.pacing.group, group);
  assert.throws(() => cfg(200), /group gap/);
});

function pacerFixture() {
  let now = 100000000;
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/data" },
      counties: { a: { ...county, site: "x" } },
    }),
  );
  const pacer = sitePacer(async () => cfg);
  const { object } = pacer as unknown as {
    object: VirtualObject<typeof pacer>;
  };
  const state = new Map<string, unknown>();
  const ctx = {
    key: "x",
    date: { now: async () => now },
    rand: { uuidv4: () => "permit" },
    get: async (key: string) => structuredClone(state.get(key) ?? null),
    set: (key: string, value: unknown) =>
      state.set(key, structuredClone(value)),
    run: async (_: string, fn: () => unknown) => fn(),
    console: { warn() {} },
  } as unknown as ObjectContext;
  return {
    ctx,
    object,
    source: cfg.counties.a,
    tick: (ms: number) => (now += ms),
  };
}

test("a hold before the first permit blocks the site without consuming quota", async () => {
  const { ctx, object, source } = pacerFixture();
  assert.equal(await object.challenge(ctx, { county: "a", clear: 0 }), true);
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
  assert.equal((await object.status(ctx))?.count, 0);
  source.pacing.clearChallenge++;
  assert.ok((await object.acquire(ctx, { county: "a" })).id);
});

test("a hold after clearance requires the current policy and preserves cooldown", async () => {
  const { ctx, object, source } = pacerFixture();
  const { id } = await object.acquire(ctx, { county: "a" });
  assert.ok(id);
  await object.release(ctx, { id, status: 429 });
  source.pacing.clearChallenge++;
  assert.equal(await object.challenge(ctx, { county: "a", clear: 0 }), false);
  assert.equal(await object.challenge(ctx, { county: "a", clear: 1 }), true);
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
  source.pacing.clearChallenge++;
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    wait: 900000,
  });
  assert.equal((await object.status(ctx))?.count, 1);
});

test("unknown or moved counties cannot put the site on hold", async () => {
  const { ctx, object, source } = pacerFixture();
  assert.equal(
    await object.challenge(ctx, { county: "unknown", clear: 0 }),
    false,
  );
  source.site = "other";
  assert.equal(await object.challenge(ctx, { county: "a", clear: 0 }), false);
  assert.equal(await object.status(ctx), null);
});

test("a late hold survives disabling and re-enabling the county after release", async () => {
  const { ctx, object, source } = pacerFixture();
  const { id } = await object.acquire(ctx, { county: "a" });
  assert.ok(id);
  await object.release(ctx, { id, status: 200 });
  source.enabled = false;
  assert.equal(await object.challenge(ctx, { county: "a", clear: 0 }), true);
  assert.equal((await object.status(ctx))?.challengedAt, 0);
  source.enabled = true;
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
});

test("an outstanding lease cannot lower a newer county hold", async () => {
  const { ctx, object, source } = pacerFixture();
  const { id } = await object.acquire(ctx, { county: "a" });
  assert.ok(id);
  source.pacing.clearChallenge++;
  assert.equal(await object.challenge(ctx, { county: "a", clear: 1 }), true);
  assert.equal(await object.challenge(ctx, { id }), true);
  await object.release(ctx, { id, status: 200 });
  assert.equal(await object.challenge(ctx, { id }), false);
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
});

test("a rolled-back county policy cannot lower an existing hold", async () => {
  const { ctx, object, source } = pacerFixture();
  source.pacing.clearChallenge = 2;
  assert.equal(await object.challenge(ctx, { county: "a", clear: 2 }), true);
  source.pacing.clearChallenge = 1;
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
  assert.equal(await object.challenge(ctx, { county: "a", clear: 1 }), false);
  source.pacing.clearChallenge = 2;
  assert.deepEqual(await object.acquire(ctx, { county: "a" }), {
    blocked: true,
  });
});

test("expired and released leases discard their provider assignments", () => {
  const { state } = permit(undefined, policy, 0, "old");
  const tracked = {
    ...state,
    groups: { old: "common" } as Record<string, string>,
  };
  permit(tracked, policy, 300001, "now");
  assert.deepEqual(tracked.groups, {});
  tracked.groups.now = "common";
  report(tracked, "now", 200, 300100);
  assert.deepEqual(tracked.groups, {});
});

test("CLI leases cover the configured timeout and late rate-limit reports", async () => {
  const { ctx, object, source, tick } = pacerFixture();
  source.prepare = {
    workflowZip: "/tmp/prepare.zip",
    sha256: county.sha256,
    timeoutMs: 600000,
    params: {},
  };
  const { id } = await object.acquire(ctx, { county: "a" });
  tick(655000);
  assert.ok((await object.acquire(ctx, { county: "a" })).wait);
  await object.release(ctx, { id: id!, status: 429 });
  assert.equal((await object.acquire(ctx, { county: "a" })).wait, 900000);
});

test("the gap adapts to the site: successes shorten it, rate limits double it, other failures leave it", () => {
  const start = { ...policy, minGapMs: 1000, dailyCap: 100000 };
  let now = Date.parse("2026-12-18T00:00:00Z");
  let state = permit(undefined, start, now, "a").state;
  assert.equal(state.gap, 1000);
  report(state, "a", 200, now);
  assert.equal(state.gap, 980);
  for (let i = 0; i < 500; i++) {
    now += 60000;
    state = permit(state, start, now, "s" + i).state;
    report(state, "s" + i, 200, now);
  }
  assert.equal(state.gap, 0);
  now += 60000;
  state = permit(state, start, now, "e").state;
  report(state, "e", 500, now);
  assert.equal(state.gap, 0);
  now += 60000;
  state = permit(state, start, now, "l").state;
  report(state, "l", 429, now);
  assert.equal(state.gap, 500);
  for (let i = 0; i < 20; i++) {
    now += 86400000;
    state = permit(state, start, now, "x" + i).state;
    report(state, "x" + i, 503, now);
  }
  assert.equal(state.gap, 60000);
  // The learned gap spaces the next permit, not the configured start.
  now += 86400000;
  const next = permit(state, start, now, "n");
  assert.equal(next.gap, 60000);
  assert.equal(permit(next.state, start, now + 1000, "m").wait, 59000);
});

test("a site resting at the former 250 ms minimum keeps shortening its gap to nothing", () => {
  const fast = { ...policy, dailyCap: 100000 };
  let state = { ...permit(undefined, fast, 0, "a").state, gap: 250 };
  report(state, "a", 200, 1000);
  assert.equal(state.gap, 245);
  for (let i = 0; i < 200; i++) {
    state = permit(state, fast, 2000 + i * 1000, "s" + i).state as typeof state;
    report(state, "s" + i, 200, 2000 + i * 1000);
  }
  assert.equal(state.gap, 0);
  // Nothing spaces the next requests, and an unspaced grant still says so.
  for (const id of ["x", "y"]) {
    const granted = permit(state, fast, 500000, id);
    assert.deepEqual([granted.id, granted.gap], [id, 0]);
    report(state, id, 200, 500000);
  }
});

test("a site without spacing gets a real gap back on every kind of push-back", () => {
  const open = { ...policy, minGapMs: 0, dailyCap: 100000 };
  for (const status of [403, 429, 503]) {
    let { state } = permit(undefined, open, 0, "a");
    report(state, "a", status, 0);
    assert.equal(state.gap, 500);
    state = permit(state, open, 3600000, "b").state;
    report(state, "b", status, 3600000);
    assert.equal(state.gap, 1000);
    state = permit(state, open, 7200000, "c").state;
    report(state, "c", 200, 7200000);
    assert.equal(state.gap, 980);
  }
});

test("a fixed gap never gets shorter than minGapMs, even when the site had learned a shorter one", () => {
  const fixed = { ...policy, minGapMs: 750, dailyCap: 100000, fixedGap: true };
  // What a node that ran without the setting has saved for the site.
  let state: SiteState = {
    ...permit(undefined, policy, 0, "old").state,
    gap: 0,
  };
  report(state, "old", 200, 0);
  let now = 60000;
  for (let i = 0; i < 100; i++) {
    const granted = permit(state, fixed, now, "s" + i);
    assert.deepEqual([granted.id, granted.gap], ["s" + i, 750]);
    state = granted.state;
    report(state, "s" + i, 200, now);
    assert.equal(permit(state, fixed, now + 749, "early").wait, 1);
    now += 750;
  }
  // A push-back still slows the site down, and it recovers to 750 ms.
  state = permit(state, fixed, now, "l").state;
  report(state, "l", 429, now);
  now += 900000;
  assert.equal(permit(state, fixed, now, "a").gap, 1500);
});

test("one source of a county can have a fixed gap", () => {
  const { riverside } = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/data" },
      counties: {
        riverside: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: ["assessor.example.org"],
          dataGroups: ["County"],
          sources: {
            assessor: { pacing: { minGapMs: 750, fixedGap: true } },
            permits: { site: "shared" },
            sales: { site: "shared", pacing: { fixedGap: false } },
          },
        },
      },
    }),
  ).counties;
  assert.ok(isSharedInputCounty(riverside));
  const gapAfterSuccess = (sourceId: string) => {
    const { pacing } = resolveSourceConfig(riverside, sourceId);
    const { state } = permit(undefined, pacing, 0, "a");
    report(state, "a", 200, 0);
    return permit(state, pacing, 60000, "b").gap;
  };
  assert.equal(gapAfterSuccess("assessor"), 750);
  assert.equal(gapAfterSuccess("permits"), 980);
});

test("a request that got no answer does not count as a success", () => {
  const { state } = permit(undefined, policy, 0, "a");
  // The gates report a timeout or a dropped connection as status 0.
  report(state, "a", 0, 10);
  assert.equal(state.gap, 100);
});

test("a 503 without Retry-After still holds the site for the former minimum", () => {
  const open = { ...policy, minGapMs: 0 };
  const { state } = permit(undefined, open, 0, "a");
  report(state, "a", 503, 10);
  assert.equal(permit(state, open, 10, "b").wait, 250);
  assert.equal(permit(state, open, 260, "b").gap, 500);
});

test("a site, a source and a provider group may start without spacing", () => {
  const load = (minGapMs: number) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: "/tmp/data" },
        counties: {
          a: {
            ...county,
            site: "x",
            pacing: { minGapMs, group: { name: "shared", minGapMs } },
          },
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.example.org"],
            dataGroups: ["County"],
            sources: { assessor: { pacing: { minGapMs } } },
          },
        },
      }),
    );
  const { a } = load(0).counties;
  assert.equal(a.pacing.group?.minGapMs, 0);
  assert.equal(permit(undefined, a.pacing, 0, "a").gap, 0);
  assert.throws(() => load(-1), /minGapMs/);
});

test("a provider group grants unspaced requests at once and still honours a hold", async () => {
  let next: number | null = null;
  const ctx = {
    date: { now: async () => 1000 },
    get: async () => next,
    set: (_: string, value: number) => (next = value),
  } as unknown as ObjectContext;
  const { object } = providerPacer as unknown as {
    object: VirtualObject<typeof providerPacer>;
  };
  assert.equal(await object.reserve(ctx, 0), 0);
  assert.equal(await object.reserve(ctx, 0), 0);
  await object.extend(ctx, 5000);
  assert.equal(await object.reserve(ctx, 0), 4000);
});

test("a site with no configured gap starts at one second", () => {
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/data" },
      counties: {
        a: {
          ...county,
          site: "x",
          pacing: { dailyCap: 8, concurrency: 1, clearChallenge: 0 },
        },
      },
    }),
  );
  assert.equal(permit(undefined, cfg.counties.a.pacing, 0, "a").gap, 1000);
});

test("admission waits the gap the site has learned, not the configured one", async (t) => {
  for (const [gap, least] of [
    [40, 35],
    [0, 0],
  ]) {
    const saved = { leases: {}, next: 0, day: 0, count: 0, gap };
    t.mock.method(globalThis, "fetch", async () => Response.json(saved));
    const gate = createLocalPacer("http://localhost").gate(
      {
        county: "a",
        site: "x",
        pacing: { minGapMs: 5000, concurrency: 2, clearChallenge: 0 },
      },
      async () => {},
    );
    const begun = performance.now();
    await gate.acquire();
    await gate.acquire();
    const spent = performance.now() - begun;
    assert.ok(spent >= least && spent < 2000, "waited " + spent);
  }
});

test("SitePacer.sync merges cooldown, daily count, gap, and provider group cooldown monotonically", async () => {
  const { ctx, object } = pacerFixture();
  const extended: Array<[string, number]> = [];
  (
    ctx as unknown as {
      objectClient: (
        def: unknown,
        key: string,
      ) => { extend: (until: number) => Promise<void> };
    }
  ).objectClient = (_def, key) => ({
    extend: async (until: number) => {
      extended.push([key, until]);
    },
  });
  const now = 100000000;
  const day = Math.floor(now / 86400000);
  await object.sync(ctx, {
    next: now + 60_000,
    gap: 500,
    day,
    count: 5,
    clear: 1,
    group: "shared-vendor",
    groupUntil: now + 60_000,
  });
  let st = await object.status(ctx);
  assert.equal(st?.next, now + 60_000);
  assert.equal(st?.gap, 500);
  assert.equal(st?.day, day);
  assert.equal(st?.count, 5);
  assert.deepEqual(extended, [["shared-vendor", now + 60_000]]);

  // Lower values on the same day never overwrite higher durable cooldown or count.
  await object.sync(ctx, {
    next: now + 10_000,
    day,
    count: 3,
    gap: 250,
  });
  st = await object.status(ctx);
  assert.equal(st?.next, now + 60_000);
  assert.equal(st?.count, 5);
  assert.equal(st?.gap, 250);

  // A newer day resets the count.
  await object.sync(ctx, { day: day + 1, count: 1 });
  st = await object.status(ctx);
  assert.equal(st?.day, day + 1);
  assert.equal(st?.count, 1);
});

test("createLocalPacer hydrates once, runs happy path in memory with zero per-request RPCs, and shares slots across sources and counties", async (t) => {
  const calls: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: string) => {
    calls.push(url);
    return Response.json(null);
  });
  const local = createLocalPacer("http://localhost", 60_000);
  const targetA = {
    county: "pinal",
    sourceId: "assessor",
    site: "portal",
    pacing: { minGapMs: 0, concurrency: 2, clearChallenge: 0 },
  };
  const targetB = { ...targetA, sourceId: "permits" };
  const gateA = local.gate(targetA, async () => {});
  const gateB = local.gate(targetB, async () => {});
  const countyGate = local.gate(
    { ...targetA, county: "other", sourceId: undefined },
    async () => {},
  );

  const id1 = await gateA.acquire();
  const id2 = await gateB.acquire();
  assert.notEqual(id1, id2);
  // Third concurrent permit waits until one releases.
  let thirdDone = false;
  const third = countyGate.acquire().then((id) => {
    thirdDone = true;
    return id;
  });
  await new Promise((r) => setTimeout(r, 25));
  assert.equal(thirdDone, false);
  await gateA.release(id1, 200);
  const id3 = await third;
  assert.equal(thirdDone, true);
  await gateB.release(id2, 200);
  await countyGate.release(id3, 200);

  for (let i = 0; i < 8; i++) {
    const id = await gateA.acquire();
    await gateA.release(id, 200);
  }
  assert.deepEqual(calls, ["http://localhost/SitePacer/portal/status"]);
});

test("createLocalPacer preserves hydrated crashed leases and writes through 429 cooldowns and challenges", async (t) => {
  const posts: Array<[string, unknown]> = [];
  const now = Date.now();
  const day = Math.floor(now / 86400000);
  let remoteSite: unknown = {
    leases: { crashed: now + 80 },
    next: 0,
    day,
    count: 1,
  };
  let remoteGroup: unknown = null;
  t.mock.method(
    globalThis,
    "fetch",
    async (url: string, init?: RequestInit) => {
      if (url.endsWith("/SitePacer/portal/status"))
        return Response.json(remoteSite);
      if (url.endsWith("/ProviderPacer/vendor/status"))
        return Response.json(remoteGroup);
      posts.push([
        url.replace("http://localhost", ""),
        init?.body ? JSON.parse(String(init.body)) : null,
      ]);
      return Response.json(true);
    },
  );
  const local = createLocalPacer("http://localhost", 60_000);
  const target = {
    county: "pinal",
    sourceId: "assessor",
    site: "portal",
    pacing: {
      minGapMs: 0,
      concurrency: 1,
      clearChallenge: 0,
      group: { name: "vendor", minGapMs: 0 },
    },
  };
  const gate = local.gate(target, async () => {});

  // Hydrated crashed lease delays acquisition until expiry.
  const begun = Date.now();
  const id = await gate.acquire();
  assert.ok(Date.now() - begun >= 60, "waited for crashed lease");
  assert.equal(posts.length, 0);

  // 429 triggers immediate durable write-through via SitePacer/sync (including groupUntil).
  await gate.release(id, 429, "1200");
  assert.equal(gate.blocked, true);
  assert.equal(posts.length, 1);
  assert.equal(posts[0][0], "/SitePacer/portal/sync");
  const syncBody = posts[0][1] as Record<string, unknown>;
  assert.equal(syncBody.group, "vendor");
  assert.ok((syncBody.groupUntil as number) >= now + 1_190_000);
  assert.ok((syncBody.next as number) >= now + 1_190_000);

  // Subsequent acquire immediately sees the local cooldown and throws Site paused.
  await assert.rejects(() => gate.acquire(), /Site paused/);

  // Challenge writes through to SitePacer/challenge.
  await gate.challenge();
  assert.equal(posts.at(-1)?.[0], "/SitePacer/portal/challenge");
  assert.deepEqual(posts.at(-1)?.[1], {
    county: "pinal",
    sourceId: "assessor",
    clear: 0,
  });
});

test("a site is held after five refusals in a row, then gets one request after each doubled hold until it answers", async (t) => {
  t.mock.method(console, "warn", () => {});
  let next = 0;
  t.mock.method(
    globalThis,
    "fetch",
    async (url: string, init?: RequestInit) => {
      if (url.endsWith("/sync")) ({ next } = JSON.parse(String(init?.body)));
      return Response.json(null);
    },
  );
  const real = Date.now;
  let skipped = 0;
  t.mock.method(Date, "now", () => real() + skipped);
  const held = () => Math.round((next - Date.now()) / 60_000);
  // Every county and source of the site shares the count.
  const local = createLocalPacer("http://localhost", 1e12);
  const target = {
    county: "a",
    site: "portal",
    pacing: {
      minGapMs: 0,
      concurrency: 3,
      clearChallenge: 0,
      fixedGap: true,
      group: { name: "vendor" },
    },
  };
  const a = local.gate(target, async () => {});
  const b = local.gate({ ...target, county: "b" }, async () => {});
  // As the CLI reports it, through the same wrapper as every CLI call.
  const ask = (http_status: number, gate = a) =>
    paced(
      async () => ({ ok: http_status === 200, report: { http_status } }),
      gate,
    )([], 0);

  for (const status of [403, 403, 403, 403, 200, 403, 403, 404, 403, 403])
    await ask(status);
  assert.equal(next, 0);

  const underWay = [await b.acquire(), await b.acquire()];
  await ask(403, b);
  assert.equal(held(), 15);
  await b.release(underWay[0], "refused");
  await assert.rejects(() => a.acquire(), /Site paused/);
  // Another site of the provider goes on.
  const sibling = local.gate({ ...target, site: "sibling" }, async () => {});
  await sibling.release(await sibling.acquire(), 200);

  skipped += next - Date.now();
  // An answer to a request from before the hold is no news after it either.
  await b.release(underWay[1], 200);
  const probe = await a.acquire();
  let second = false;
  const waiting = b.acquire().then((id) => {
    second = true;
    return id;
  });
  waiting.catch(() => {});
  // The hold taught the site a longer gap; that alone must not explain it.
  skipped += 60_000;
  await new Promise((done) => setTimeout(done, 700));
  assert.equal(second, false);
  await a.release(probe, "refused");
  assert.equal(held(), 30);
  await assert.rejects(waiting, /Site paused/);

  skipped += next - Date.now();
  await ask(200);
  await Promise.all([a.acquire(), b.acquire(), b.acquire()]);
});

test("a 403 that the node itself received holds the site and its provider at once, for as long as the server asks", async (t) => {
  t.mock.method(globalThis, "fetch", async () => Response.json(null));
  const local = createLocalPacer("http://localhost", 1e12);
  const gate = (site: string, clearChallenge = 0) =>
    local.gate(
      {
        county: site,
        site,
        pacing: {
          minGapMs: 0,
          concurrency: 1,
          clearChallenge,
          group: { name: "vendor" },
        },
      },
      async () => {},
    );
  const portal = gate("portal");
  const id = await portal.acquire();
  await portal.challenge();
  await portal.release(id, 403, "3600");
  // Also after the operator has cleared the challenge.
  await assert.rejects(gate("portal", 1).acquire(), /Site paused/);
  await assert.rejects(gate("sibling").acquire(), /Site paused/);
});

test("createLocalPacer picks up external Restate cooldowns after refreshMs and flushes the daily count on close", async (t) => {
  const posts: Array<[string, unknown]> = [];
  let remoteSite: unknown = null;
  let statusCalls = 0;
  t.mock.method(
    globalThis,
    "fetch",
    async (url: string, init?: RequestInit) => {
      if (url.endsWith("/status")) {
        statusCalls++;
        return Response.json(remoteSite);
      }
      posts.push([
        url.replace("http://localhost", ""),
        init?.body ? JSON.parse(String(init.body)) : null,
      ]);
      return Response.json(true);
    },
  );
  const local = createLocalPacer("http://localhost", 30);
  const target = {
    county: "pinal",
    sourceId: "assessor",
    site: "capped",
    pacing: { minGapMs: 0, concurrency: 1, clearChallenge: 0 },
  };
  const gate = local.gate(target, async () => {});
  const id = await gate.acquire();
  await gate.release(id, 200);
  assert.equal(statusCalls, 1);
  assert.equal(posts.length, 0);

  // External cooldown seeded in Restate is picked up after refreshMs.
  remoteSite = {
    leases: {},
    next: Date.now() + 900_000,
    day: Math.floor(Date.now() / 86400000),
    count: 1,
  };
  await new Promise((r) => setTimeout(r, 40));
  await assert.rejects(() => gate.acquire(), /Site paused/);
  assert.equal(statusCalls, 2);

  // close() flushes the daily count to SitePacer/sync.
  await local.close();
  assert.equal(posts.length, 1);
  assert.equal(posts[0][0], "/SitePacer/capped/sync");
  assert.equal((posts[0][1] as { count: number }).count, 1);
});

test("createLocalPacer fails closed when Restate status hydration is unavailable", async (t) => {
  t.mock.method(
    globalThis,
    "fetch",
    async () => new Response("down", { status: 503 }),
  );
  const local = createLocalPacer("http://localhost");
  const gate = local.gate(
    {
      county: "pinal",
      sourceId: "assessor",
      site: "down",
      pacing: { minGapMs: 0, concurrency: 1, clearChallenge: 0 },
    },
    async () => {},
  );
  await assert.rejects(() => gate.acquire(), /Pacer unavailable/);
});

/** Routes the pacer's calls to the real SitePacer and ProviderPacer handlers. */
function fakeRestate(t: TestContext) {
  const { invoke } = createRuntimeHarness([
    sitePacer(readTestConfig),
    providerPacer,
  ] as unknown as ServiceDef[]);
  const calls: string[] = [];
  const hooks: { before?: (call: string) => unknown } = {};
  // The clock runs on from midday: a wait must not reach the next day's quota.
  const clock = Date.now;
  const shift = 43200000 - (clock() % 86400000);
  t.mock.method(Date, "now", () => clock() + shift);
  t.mock.method(
    globalThis,
    "fetch",
    async (url: string | URL, init?: RequestInit) => {
      if (url instanceof URL) return new Response("a page of the county");
      const call = url.replace("http://localhost/", "");
      const [service, key, method] = call.split("/");
      calls.push(call);
      await hooks.before?.(call);
      const body = init?.body ? JSON.parse(String(init.body)) : undefined;
      return Response.json((await invoke(service, key, method, body)) ?? null);
    },
  );
  return {
    hooks,
    pacer: () => createLocalPacer("http://localhost"),
    writes: () => calls.filter((call) => !call.endsWith("/status")),
    site: (key: string) => invoke<SiteState | null>("SitePacer", key, "status"),
  };
}
const readTestConfig = async () =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/data" },
      counties: { a: { ...county, site: "x", pacing: { clearChallenge: 1 } } },
    }),
  );
const open = { minGapMs: 0, concurrency: 1, clearChallenge: 0 };
const ready = async () => {};

test("concurrent requests and crashes of counties and sources never exceed a configured dailyCap", async (t) => {
  const restate = fakeRestate(t);
  const target = {
    county: "a",
    site: "x",
    pacing: { ...open, concurrency: 9, dailyCap: 5 },
  };
  const source = { ...target, county: "b", sourceId: "s" };
  let granted = 0;
  // Each pacer is dropped without close(), as in a crash.
  for (const wanted of [1, 2, 9]) {
    const pacer = restate.pacer();
    await Promise.all(
      Array.from({ length: wanted }, async (_, i) => {
        const id = await pacer
          .gate(i % 2 ? source : target, ready)
          .acquire()
          .catch((e) => assert.match(String(e), /Site paused/));
        if (!id) return;
        granted++;
        const saved = (await restate.site("x"))?.count ?? 0;
        assert.ok(saved >= granted, `${granted} granted, ${saved} saved`);
      }),
    );
  }
  assert.equal(granted, 5);
  assert.equal((await restate.site("x"))?.count, 5);

  // The next day starts from zero, also for a pacer that saw the last one.
  const pacer = restate.pacer();
  await assert.rejects(pacer.gate(target, ready).acquire(), /Site paused/);
  const tomorrow = Date.now() + 86400000;
  t.mock.method(Date, "now", () => tomorrow);
  await pacer.gate(target, ready).acquire();
  const { day, count } = (await restate.site("x"))!;
  assert.deepEqual([day, count], [Math.floor(tomorrow / 86400000), 1]);
});

test("a request counted before midnight but granted after it counts for the new day", async (t) => {
  const restate = fakeRestate(t);
  const midnight = (Math.floor(Date.now() / 86400000) + 1) * 86400000;
  let now = midnight - 5;
  t.mock.method(Date, "now", () => now);
  restate.hooks.before = (call) => {
    if (call.endsWith("/sync")) now = midnight + 10;
  };
  const pacing = { ...open, concurrency: 2, dailyCap: 1 };
  const gate = restate.pacer().gate({ county: "a", site: "x", pacing }, ready);
  await gate.acquire();
  const { day, count } = (await restate.site("x"))!;
  assert.deepEqual([day, count], [midnight / 86400000, 1]);
  await assert.rejects(gate.acquire(), /Site paused/);
});

test("a hold from an earlier day pauses a site with a dailyCap", async (t) => {
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({ leases: {}, next: 0, day: 0, count: 0, challengedAt: 0 }),
  );
  let asked = 0;
  const gate = createLocalPacer("http://localhost").gate(
    { county: "a", site: "x", pacing: { ...open, dailyCap: 1 } },
    async () => assert.equal(++asked, 1),
  );
  await assert.rejects(gate.acquire(), /Site paused/);
});

test("requests on a site that joins a provider group are still counted one by one", async (t) => {
  const restate = fakeRestate(t);
  const pacer = restate.pacer();
  const pacing = { ...open, concurrency: 9, dailyCap: 2 };
  const target = { county: "a", site: "x", pacing };
  const grouped = { ...target, pacing: { ...pacing, group: { name: "g" } } };
  await Promise.all(
    [target, grouped].map((c) => pacer.gate(c, ready).acquire()),
  );
  assert.equal((await restate.site("x"))?.count, 2);
});

test("a slot taken through Restate is free again once Restate says so", async (t) => {
  let leases: Record<string, number> = { other: Date.now() + 60_000 };
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({ leases, next: 0, day: 0, count: 0 }),
  );
  const target = { county: "a", site: "x", pacing: open };
  const gate = createLocalPacer("http://localhost", 20).gate(target, ready);
  setTimeout(() => (leases = {}), 40);
  const begun = performance.now();
  await gate.acquire();
  assert.ok(performance.now() - begun >= 35);
});

test("the largest dailyCap means no cap, so no request waits to be counted", async (t) => {
  const restate = fakeRestate(t);
  const pacing = {
    ...open,
    concurrency: 6,
    dailyCap: Number.MAX_SAFE_INTEGER,
  };
  const pacer = restate.pacer();
  const gate = pacer.gate({ county: "a", site: "x", pacing }, ready);
  await Promise.all(Array.from({ length: 6 }, () => gate.acquire()));
  assert.deepEqual(restate.writes(), []);
  await pacer.close();
  assert.equal((await restate.site("x"))?.count, 6);
});

test("a request that cannot be counted is refused without using up a slot or the quota", async (t) => {
  const restate = fakeRestate(t);
  const pacing = { ...open, dailyCap: 1 };
  const gate = restate.pacer().gate({ county: "a", site: "x", pacing }, ready);
  restate.hooks.before = (call) => {
    if (call.endsWith("/sync")) throw Error("Restate is down");
  };
  await assert.rejects(gate.acquire(), /Restate is down/);
  assert.equal(gate.blocked, true);
  delete restate.hooks.before;
  assert.ok(await gate.acquire());
  // The last request of the day also tells the fleet to wait until tomorrow.
  const saved = (await restate.site("x"))!;
  assert.equal(saved.count, 1);
  assert.equal(saved.next, (saved.day + 1) * 86400000);
});

test("a hold that arrives while a request is being counted stops that request", async (t) => {
  for (const hold of ["cooldown", "group cooldown", "challenge"]) {
    const restate = fakeRestate(t);
    const pacer = restate.pacer();
    const pacing = {
      ...open,
      clearChallenge: 1, // As in readTestConfig.
      concurrency: 2,
      dailyCap: 9,
      group: { name: "g" },
    };
    const gate = (site: string) =>
      pacer.gate({ county: "a", site, pacing }, ready);
    const other = gate(hold === "group cooldown" ? "y" : "x");
    const id = await other.acquire();
    restate.hooks.before = async (call) => {
      if (call !== "SitePacer/x/sync") return;
      delete restate.hooks.before;
      if (hold === "challenge") await other.challenge();
      else await other.release(id, 429);
    };
    await assert.rejects(gate("x").acquire(), /Site paused/, hold);
    const saved = await restate.site("x");
    if (hold === "challenge") assert.equal(saved?.challengedAt, 1);
    if (hold === "cooldown") assert.equal(saved?.gap, 500);
  }
});

test("a county that searches by itself is paced in the process, like a source", async (t) => {
  const restate = fakeRestate(t);
  const root = await tmpRoot(t, "pacing-");
  const zip = new AdmZip();
  zip.addFile(
    "handler.js",
    Buffer.from(`
    export async function open() {}
    export async function list({ tools }) {
      await tools.http.request({ url: "https://example.org/list" });
      return { rows: [], truncated: false, portalTotal: 0 };
    }`),
  );
  const packagePath = join(root, "handler.zip");
  const bytes = zip.toBuffer();
  await writeFile(packagePath, bytes);
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        a: {
          ...county,
          site: "x",
          packagePath,
          sha256: sha256(bytes),
          pacing: open,
        },
      },
    }),
  );
  const runtime = services(cfg, "http://localhost", async () => cfg, { root });
  t.after(() => runtime.close());
  const { invoke } = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const c = { ...cfg.counties.a, county: "a" };
  const slice = { date: "2026-12-01" };
  const found = await invoke<{ verified: boolean }>(
    "DiscoveryWindow",
    "w",
    "run",
    { c, slice, lane: "recent" },
  );
  assert.equal(found.verified, true);
  assert.deepEqual(restate.writes(), []);
});

test("a county and a source on one site share its spacing and cooldown", async (t) => {
  const pair = (pacing: Partial<PacingPolicy>) => {
    const pacer = fakeRestate(t).pacer();
    const target = { county: "a", site: "x", pacing: { ...open, ...pacing } };
    return {
      county: pacer.gate(target, ready),
      source: pacer.gate({ ...target, county: "b", sourceId: "s" }, ready),
    };
  };

  const spaced = pair({ minGapMs: 60, concurrency: 2 });
  const begun = performance.now();
  await Promise.all([spaced.county.acquire(), spaced.source.acquire()]);
  assert.ok(performance.now() - begun >= 55);

  const limited = pair({});
  await limited.county.release(await limited.county.acquire(), 429);
  await assert.rejects(limited.source.acquire(), /Site paused/);
});

test("sites of one provider group take turns without asking Restate", async (t) => {
  const restate = fakeRestate(t);
  const pacer = restate.pacer();
  const pacing = { ...open, minGapMs: 40, group: { name: "g" } };
  const at: number[] = [];
  await Promise.all(
    ["x", "y", "z"].map(async (site) => {
      await pacer.gate({ county: "a", site, pacing }, ready).acquire();
      at.push(performance.now());
    }),
  );
  assert.ok(at[1] - at[0] >= 35 && at[2] - at[1] >= 35, at.join());
  assert.deepEqual(restate.writes(), []);
});

test("a challenge met by an admitted request is saved even if its county has changed since", async (t) => {
  // readTestConfig has the county on site x with clearance 1: once the county
  // was only cleared, once it also moved away.
  for (const site of ["x", "old"]) {
    const restate = fakeRestate(t);
    const pacer = restate.pacer();
    const gate = (clearChallenge: number, by = pacer) =>
      by.gate(
        {
          county: "a",
          site,
          pacing: { ...open, concurrency: 2, clearChallenge },
        },
        ready,
      );
    const old = gate(0);
    const id = await old.acquire();
    await old.release(await old.acquire(), 200);
    await gate(1).acquire();
    await old.challenge();
    await old.release(id, 200);
    assert.equal(old.blocked, true);
    // Still held after a restart.
    await assert.rejects(
      gate(1, restate.pacer()).acquire(),
      /Site paused/,
      site,
    );
  }
});

test("a late challenge without a permit is refused once the site was cleared", async (t) => {
  const restate = fakeRestate(t);
  const pacer = restate.pacer();
  const gate = (clearChallenge: number) =>
    pacer.gate(
      { county: "a", site: "x", pacing: { ...open, clearChallenge } },
      ready,
    );
  const old = gate(0);
  await old.release(await old.acquire(), 200);
  const cleared = gate(1);
  await cleared.release(await cleared.acquire(), 200);
  await assert.rejects(old.challenge(), /could not be recorded/);
  assert.ok(await cleared.acquire());
});

test("a challenge met before any permit provisionally holds the site immediately, retains the hold on transport failure, and lifts on stale rejection", async (t) => {
  const restate = fakeRestate(t);
  const pacer = restate.pacer();
  // As in readTestConfig.
  const pacing = { ...open, clearChallenge: 1 };
  const gate = (clearChallenge = 1) =>
    pacer.gate(
      { county: "a", site: "x", pacing: { ...pacing, clearChallenge } },
      ready,
    );

  // While /challenge is in flight, another gate is already blocked.
  const meanwhile = gate();
  let blockedInFlight = false;
  restate.hooks.before = async (call) => {
    if (!call.endsWith("/challenge")) return;
    delete restate.hooks.before;
    await assert.rejects(meanwhile.acquire(), /Site paused/);
    blockedInFlight = true;
    throw Error("Restate unreachable");
  };
  await assert.rejects(gate().challenge(), /Restate unreachable/);
  assert.equal(blockedInFlight, true);
  // Transport failure keeps the provisional local hold active.
  await assert.rejects(meanwhile.acquire(), /Site paused/);

  // Shutdown retries the pending post-release challenge once Restate recovers.
  await pacer.close();
  assert.equal((await restate.site("x"))?.challengedAt, 1);
  await assert.rejects(
    restate.pacer().gate({ county: "a", site: "x", pacing }, ready).acquire(),
    /Site paused/,
  );

  // Explicit stale rejection (clear 0 < config clear 1) lifts the provisional hold.
  const fresh = restate.pacer();
  await assert.rejects(
    fresh
      .gate(
        { county: "a", site: "x", pacing: { ...open, clearChallenge: 0 } },
        ready,
      )
      .challenge(),
    /could not be recorded/,
  );
  // Higher clearance (2 > 1) is unaffected by the rejected stale challenge.
  assert.ok(
    await fresh
      .gate(
        { county: "a", site: "x", pacing: { ...open, clearChallenge: 2 } },
        ready,
      )
      .acquire(),
  );
});

test("close() retries failed admitted challenges and provider group cooldowns, and surfaces flush failures", async (t) => {
  const restate = fakeRestate(t);
  const pacer = restate.pacer();
  const pacing = {
    ...open,
    clearChallenge: 1,
    concurrency: 2,
    group: { name: "g" },
  };
  const gate = (site: string, by = pacer) =>
    by.gate({ county: "a", site, pacing }, ready);

  // Site x hits a provider group 429 cooldown while Restate sync is down.
  const gX = gate("x");
  const idX = await gX.acquire();
  // Site y hits an admitted challenge while Restate sync is down.
  const gY = gate("y");
  await gY.acquire();

  restate.hooks.before = (call) => {
    if (call.endsWith("/sync")) throw Error("Restate unavailable");
  };
  await assert.rejects(gX.release(idX, 429), /Restate unavailable/);
  await assert.rejects(gY.challenge(), /Restate unavailable/);

  // While Restate is still down, close() surfaces the failed flush.
  await assert.rejects(pacer.close(), /Failed to flush pacer state/);

  // Once Restate recovers, close() persists both the group cooldown and challenge.
  delete restate.hooks.before;
  await pacer.close();

  const restarted = restate.pacer();
  // Site y's admitted challenge survived restart.
  assert.equal((await restate.site("y"))?.challengedAt, 1);
  await assert.rejects(gate("y", restarted).acquire(), /Site paused/);
  // Site z in the same provider group sees the extended provider cooldown after restart.
  await assert.rejects(gate("z", restarted).acquire(), /Site paused/);
});

test("a challenge met while a site is being read leaves its learned gap alone", async (t) => {
  const restate = fakeRestate(t);
  await fetch("http://localhost/SitePacer/x/sync", {
    method: "POST",
    body: JSON.stringify({ gap: 60 }),
  });
  const pacer = restate.pacer();
  const gate = (clearChallenge: number) => {
    const pacing = { ...open, concurrency: 2, clearChallenge };
    return pacer.gate({ county: "a", site: "x", pacing }, ready);
  };
  restate.hooks.before = async (call) => {
    if (!call.endsWith("/status")) return;
    delete restate.hooks.before;
    await gate(1).challenge(); // Clearance 1, as in readTestConfig.
  };
  await assert.rejects(gate(1).acquire(), /Site paused/);
  const begun = performance.now();
  await gate(2).acquire();
  await gate(2).acquire();
  assert.ok(performance.now() - begun >= 55);
});
