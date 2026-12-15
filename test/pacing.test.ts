import { test } from "node:test";
import assert from "node:assert/strict";
import { permit, report } from "../src/pacer.ts";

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
import { readConfig } from "../src/config.ts";
test("two distinct sites may share a group gap while keeping independent challenge approvals", () => {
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

import { requestGate } from "../src/pacer.ts";
import type { County } from "../src/config.ts";
test("a challenge after release records the hold with no new permit", async (t) => {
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
  await gate.release(id, 200);
  await gate.challenge();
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
