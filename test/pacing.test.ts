import { test } from "node:test";
import assert from "node:assert/strict";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
import { readConfig, type County } from "../src/config.ts";
import {
  createLocalPacer,
  permit,
  providerPacer,
  report,
  requestGate,
  sitePacer,
} from "../src/pacer.ts";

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

test("a challenge during release records the hold without relying on the retiring permit", async (t) => {
  const calls: unknown[] = [];
  t.mock.method(globalThis, "fetch", async (url: string, init: RequestInit) => {
    calls.push([url.split("/").at(-1), JSON.parse(String(init.body))]);
    return Response.json({ id: "last" });
  });
  const gate = requestGate(
    "http://localhost",
    { county: "a", site: "x", pacing: policy } as County,
    async () => {},
    new Map(),
  );
  const id = await gate.acquire();
  await Promise.all([gate.release(id, 200), gate.challenge()]);
  assert.deepEqual(calls.at(-1), ["challenge", { county: "a", clear: 0 }]);
  assert.equal(calls.length, 3);
  assert.equal(gate.blocked, true);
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

test("local admission waits the gap the pacer granted", async (t) => {
  const grants = [
    { id: "a", gap: 40 },
    { id: "b", gap: 40 },
  ];
  t.mock.method(globalThis, "fetch", async (url: string) =>
    Response.json(url.endsWith("/acquire") ? grants.shift() : true),
  );
  const gate = requestGate(
    "http://localhost",
    {
      county: "a",
      site: "x",
      pacing: { ...policy, minGapMs: 5000 },
    } as County,
    async () => {},
    new Map(),
  );
  const begun = performance.now();
  await gate.acquire();
  await gate.acquire();
  const spent = performance.now() - begun;
  assert.ok(spent >= 35 && spent < 2000, "waited " + spent);
});

test("local admission reads a zero gap and a zero wait as no delay", async (t) => {
  const answers = [{ id: "a", gap: 0 }, { wait: 0 }, { id: "b", gap: 0 }];
  t.mock.method(globalThis, "fetch", async () =>
    Response.json(answers.shift()),
  );
  const gate = requestGate(
    "http://localhost",
    {
      county: "a",
      site: "x",
      pacing: { ...policy, minGapMs: 5000 },
    } as County,
    async () => {},
    new Map(),
  );
  const begun = performance.now();
  assert.equal(await gate.acquire(), "a");
  assert.equal(await gate.acquire(), "b");
  assert.ok(performance.now() - begun < 2000);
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

test("createLocalPacer hydrates once, runs happy path in memory with zero per-request RPCs, and shares slots across sources", async (t) => {
  const calls: string[] = [];
  t.mock.method(globalThis, "fetch", async (url: string) => {
    calls.push(url);
    return Response.json(null);
  });
  const local = createLocalPacer("http://localhost", new Map(), 60_000);
  const targetA = {
    county: "pinal",
    sourceId: "assessor",
    site: "portal",
    pacing: { minGapMs: 0, concurrency: 2, clearChallenge: 0 },
  };
  const targetB = { ...targetA, sourceId: "permits" };
  const gateA = local.gate(targetA, async () => {});
  const gateB = local.gate(targetB, async () => {});

  const id1 = await gateA.acquire();
  const id2 = await gateB.acquire();
  assert.notEqual(id1, id2);
  // Third concurrent permit waits until one releases.
  let thirdDone = false;
  const third = gateA.acquire().then((id) => {
    thirdDone = true;
    return id;
  });
  await new Promise((r) => setTimeout(r, 25));
  assert.equal(thirdDone, false);
  await gateA.release(id1, 200);
  const id3 = await third;
  assert.equal(thirdDone, true);
  await gateB.release(id2, 200);
  await gateA.release(id3, 200);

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
  const local = createLocalPacer("http://localhost", new Map(), 60_000);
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

test("createLocalPacer picks up external Restate cooldowns after refreshMs and flushes dailyCap on close", async (t) => {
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
  const local = createLocalPacer("http://localhost", new Map(), 30);
  const target = {
    county: "pinal",
    sourceId: "assessor",
    site: "capped",
    pacing: { minGapMs: 0, concurrency: 1, dailyCap: 50, clearChallenge: 0 },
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

  // close() flushes dirty dailyCap count to SitePacer/sync.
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
  const local = createLocalPacer("http://localhost", new Map());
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

test("createLocalPacer writes through immediately on reaching dailyCap, tolerates checkpoint failures without leaking permits, checkpoints on timer, and clears released foreign leases", async (t) => {
  const posts: Array<[string, unknown]> = [];
  let failSync = true;
  const now = Date.now();
  const day = Math.floor(now / 86400000);
  let remoteSite: unknown = {
    leases: { foreign: now + 60_000 },
    next: 0,
    day,
    count: 0,
  };
  t.mock.method(
    globalThis,
    "fetch",
    async (url: string, init?: RequestInit) => {
      if (url.endsWith("/status")) return Response.json(remoteSite);
      if (failSync) return new Response("err", { status: 503 });
      posts.push([
        url.replace("http://localhost", ""),
        init?.body ? JSON.parse(String(init.body)) : null,
      ]);
      return Response.json(true);
    },
  );
  const local = createLocalPacer("http://localhost", new Map(), 20, 25);
  const target = {
    county: "pinal",
    sourceId: "assessor",
    site: "shared",
    pacing: { minGapMs: 0, concurrency: 2, dailyCap: 2, clearChallenge: 0 },
  };
  const gate = local.gate(target, async () => {});

  // Wait >25ms so the first grant triggers the timer-based daily checkpoint.
  await new Promise((r) => setTimeout(r, 30));
  // Sync fails (503) — permit must still be returned and NOT leaked.
  const id1 = await gate.acquire();
  assert.ok(id1);
  await gate.release(id1, 200);

  // Foreign lease is released remotely; after refreshMs it must not block our slots.
  remoteSite = { leases: {}, next: 0, day, count: 0 };
  failSync = false;
  await new Promise((r) => setTimeout(r, 30));

  // Second grant reaches dailyCap (2/2) and writes next=tomorrow through immediately.
  const id2 = await gate.acquire();
  assert.ok(id2);
  assert.equal(posts.length, 1);
  assert.equal(posts[0][0], "/SitePacer/shared/sync");
  const body = posts[0][1] as { count: number; next: number };
  assert.equal(body.count, 2);
  assert.ok(body.next >= (day + 1) * 86400000);
  await gate.release(id2, 200);
});
