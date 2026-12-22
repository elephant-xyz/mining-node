import { test } from "node:test";
import assert from "node:assert/strict";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
import { readConfig, type County } from "../src/config.ts";
import {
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
