import { test } from "node:test";
import assert from "node:assert/strict";
import type { ObjectContext, VirtualObject } from "@restatedev/restate-sdk";
import { readConfig, type County } from "../src/config.ts";
import { permit, report, requestGate, sitePacer } from "../src/pacer.ts";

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
