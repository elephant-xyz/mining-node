import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type * as r from "@restatedev/restate-sdk";
import { readConfig, settingsOf } from "../src/config.ts";
import { services } from "../src/services.ts";
import {
  platformCheckId,
  updatesSchema,
  verifiedPayload,
} from "../src/updates.ts";
import { tmpRoot } from "./shared-input-harness.ts";

type Handlers = Record<
  string,
  (ctx: unknown, input?: unknown) => Promise<unknown>
>;
const handlersOf = (definition: unknown) =>
  (definition as { object: Handlers }).object;

// The fleet's reconcile with a fake Restate context: sends are recorded and
// calls to other objects answer from `replies`.
function fakeFleet(key: string, replies: Record<string, unknown>) {
  const state = new Map<string, unknown>();
  const sent: { to: string; key: string; method: string; input: unknown }[] =
    [];
  let now = Date.parse("2026-12-16T04:00:00Z");
  const client =
    (record: boolean) => (definition: { name: string }, target: string) =>
      new Proxy(
        {},
        {
          get: (_t, method: string) => async (input: unknown) => {
            if (record)
              sent.push({ to: definition.name, key: target, method, input });
            const reply = replies[definition.name + "/" + method];
            return (typeof reply === "function" ? reply(input) : reply) ?? null;
          },
        },
      );
  return {
    key,
    state,
    sent,
    tick: (ms: number) => (now += ms),
    get: async (k: string) => state.get(k) ?? null,
    set: (k: string, v: unknown) => state.set(k, v),
    clear: (k: string) => state.delete(k),
    stateKeys: async () => [...state.keys()],
    date: { now: async () => now },
    run: async (_name: string, fn: () => Promise<unknown>) => fn(),
    request: () => ({ id: randomUUID(), headers: new Map<string, string>() }),
    objectClient: client(false),
    objectSendClient: client(true),
  };
}

test("a supervised fleet checks signed official releases with an unchanged county config", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "platform-fleet-"));
  const directory = join(root, "releases");
  const original = process.env.MINING_RELEASES;
  const send = process.send;
  t.after(async () => {
    if (original === undefined) delete process.env.MINING_RELEASES;
    else process.env.MINING_RELEASES = original;
    process.send = send;
    await rm(root, { recursive: true, force: true });
  });
  const config = (platform?: unknown) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {},
        platform,
      }),
    );
  let cfg = config();
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = handlersOf(
    runtime.definitions.find((d) => d.name === "HarvestFleet"),
  );
  async function check() {
    const ctx = fakeFleet("studio", {});
    await fleet.reconcile(ctx);
    return ctx.sent.find(
      (s) => s.to === "NodeUpdater" && s.method === "platform",
    )?.input;
  }

  process.env.MINING_RELEASES = directory;
  delete process.send;
  assert.equal(await check(), undefined);
  process.send = () => true;
  const feed = updatesSchema.parse(await check());
  assert.equal(feed.directory, directory);
  assert.equal(feed.repository, "elephant-xyz/mining-node");
  // The published platform.json for v0.1.144, verified offline with the built-in key.
  const signed = Buffer.from(
    JSON.stringify({
      payload:
        "eyJyZXBvc2l0b3J5IjoiZWxlcGhhbnQteHl6L21pbmluZy1ub2RlIiwidmVyc2lvbiI6IjAuMS4xNDQiLCJjb21wYXRpYmlsaXR5IjoxLCJzaGEyNTYiOiI2NWQ2ZTQzNTM0MGUwM2Q2YmRlMzhmOTNjY2FkMTBlZTY2NTYwNTYzZDA2YTNkYzE2YzA3ZWUyNTcwYmE3MmU3In0=",
      signature:
        "w7H/UXvHHOGKnHvGv13tzE5VayDCBALkTGpD/ObUIxhtFR7Tv1Zpmkz+MsCDaKBFjM8Z43ogdfDyBImQ+MraAg==",
    }),
  );
  assert.equal(
    JSON.parse(verifiedPayload(feed, signed).toString()).repository,
    feed.repository,
  );
  const stage = { result: "staged", version: "0.2.1", checkedAt: Date.now() };
  const stale = fakeFleet("studio", { "NodeUpdater/platformStatus": stage });
  assert.equal(await fleet.reconcile(stale), null);
  const ready = fakeFleet("studio", {
    "NodeUpdater/platformStatus": { ...stage, checkId: platformCheckId(feed) },
  });
  ready.set("busy:duval", true);
  assert.equal(await fleet.reconcile(ready), null);
  ready.clear("busy:duval");
  assert.equal(await fleet.reconcile(ready), stage.version);
  cfg = config(false);
  assert.equal(await check(), undefined);
  assert.equal(await fleet.reconcile(ready), null);
  cfg = config(true);
  assert.deepEqual(await check(), feed);
  const custom = { ...feed, repository: "operator/node" };
  cfg = config(custom);
  assert.deepEqual(await check(), custom);
  assert.equal(await fleet.reconcile(ready), null);
  process.env.MINING_RELEASES = join(root, "elsewhere");
  assert.equal(await check(), undefined);
  cfg = config();
  process.env.MINING_RELEASES = "relative";
  assert.equal(await check(), undefined);
  delete process.env.MINING_RELEASES;
  assert.equal(await check(), undefined);
});

test("the reconcile loop nudges an idle publisher once a minute and passes a finished backfill", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "fleet-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const yaml = JSON.stringify({
    nodeId: "studio",
    storage: { provider: "filesystem", root },
    counties: {
      duval: {
        owner: "studio",
        state: "FL",
        site: "acclaim",
        hosts: ["or.duvalclerk.com"],
        docTypes: ["MTG"],
        packagePath: "/tmp/duval.zip",
        sha256: "a".repeat(64),
        backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
        publish: { enabled: true, onBackfillEnd: true },
      },
      // Publishing off: never nudged.
      cobb: {
        owner: "studio",
        state: "GA",
        site: "cobb",
        hosts: ["cobb.example"],
        docTypes: ["MTG"],
        packagePath: "/tmp/cobb.zip",
        sha256: "b".repeat(64),
        publish: { enabled: false },
      },
    },
  });
  const cfg = readConfig(yaml);
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = runtime.definitions.find(
    (d) => (d as { name: string }).name === "HarvestFleet",
  );
  const handlers = handlersOf(fleet);
  // Each backfill pass keeps its own cursor in the county.
  const cursors: Record<string, string> = { initial: "2024-12-31" };
  const ctx = fakeFleet("studio", {
    "HarvestCounty/cursor": (pass: string) => cursors[pass],
    "DocumentLedger/status": {
      delayed: 0,
      recent: 0,
      history: 0,
      recovery: 0,
    },
  });
  const nudges = () =>
    ctx.sent.filter(
      (s) => s.to === "MortgagePublisher" && s.method === "nudge",
    );
  await handlers.reconcile(ctx);
  assert.equal(nudges().length, 1);
  const [first] = nudges();
  assert.equal(first.key, "duval");
  assert.deepEqual((first.input as { backfill?: string }).backfill, "initial");
  // Busy until the publisher reports back.
  ctx.tick(120000);
  await handlers.reconcile(ctx);
  assert.equal(nudges().length, 1);
  await handlers.publishDone(ctx, { name: "duval" });
  await handlers.reconcile(ctx);
  assert.equal(nudges().length, 2);
  // Not again within the minute.
  ctx.tick(30000);
  await handlers.publishDone(ctx, { name: "duval" });
  await handlers.reconcile(ctx);
  assert.equal(nudges().length, 2);
  // Only the configured pass's own cursor counts: one not started yet is not
  // finished, whatever another pass reached.
  cursors.older = cursors.initial;
  delete cursors.initial;
  ctx.tick(60000);
  await handlers.publishDone(ctx, { name: "duval" });
  await handlers.reconcile(ctx);
  assert.equal(nudges().length, 3);
  assert.equal(
    (nudges()[2].input as { backfill?: string }).backfill,
    undefined,
  );
  assert.ok(
    runtime.definitions.some(
      (d) => (d as { name: string }).name === "MortgagePublisher",
    ),
  );
});

test("CLI counties have independent workers and never enter either legacy pipeline", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "fleet-cli-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const sha256 = "a".repeat(64);
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        duval: {
          enabled: true,
          owner: "studio",
          state: "FL",
          site: "clerk",
          hosts: ["clerk.example"],
          backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
          prepare: {
            workflowZip: "/tmp/w.zip",
            sha256,
            transform: { packagePath: "/tmp/t.zip", sha256 },
          },
          publish: { enabled: true },
        },
      },
    }),
  );
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = handlersOf(
    runtime.definitions.find((d) => d.name === "HarvestFleet"),
  );
  const replies: Record<string, unknown> = {};
  const ctx = fakeFleet("studio", replies);
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => [s.to, s.key]),
    ["prepare", "transform", "publish"].map((stage) => [
      "MiningWorker",
      "duval-" + stage,
    ]),
  );
  ctx.sent.length = 0;
  ctx.tick(120000);
  await fleet.reconcile(ctx);
  assert.equal(ctx.sent.length, 0);
  // Even while publishing, another finished batch can wake both upstream workers.
  await fleet.miningDone(ctx, { name: "duval", stage: "transform" });
  await fleet.miningDone(ctx, {
    name: "duval",
    stage: "prepare",
    again: true,
    fetched: true,
  });
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["duval-prepare", "duval-transform"],
  );

  // A portal challenge stops new network work, not local processing.
  for (const stage of ["prepare", "transform", "publish"])
    await fleet.miningDone(ctx, { name: "duval", stage });
  replies["SitePacer/status"] = { challengedAt: 0 };
  ctx.sent.length = 0;
  ctx.tick(60000);
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["duval-transform", "duval-publish"],
  );
  // Lost acknowledgements must not disable a stage forever.
  ctx.sent.length = 0;
  ctx.tick(86400000);
  await fleet.reconcile(ctx);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["duval-transform", "duval-publish"],
  );
});

test("a reconcile asks every site pacer at once rather than one site after another", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "fleet-sites-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const sha256 = "a".repeat(64);
  const entry = (site: string) => ({
    enabled: true,
    owner: "studio",
    state: "FL",
    site,
    hosts: [site + ".example"],
    backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
    prepare: { workflowZip: "/tmp/w.zip", sha256 },
  });
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: { a: entry("one"), b: entry("two"), c: entry("three") },
    }),
  );
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = handlersOf(
    runtime.definitions.find((d) => d.name === "HarvestFleet"),
  );
  // Each status answers only once all three have been asked.
  const asked = Promise.withResolvers<void>();
  let calls = 0;
  const ctx = fakeFleet("studio", {
    "SitePacer/status": async () => {
      if (++calls === 3) asked.resolve();
      await asked.promise;
      return null;
    },
  });
  const timeout = new Promise((_, reject) =>
    setTimeout(() => reject(Error("pacers asked one at a time")), 2000).unref(),
  );
  await Promise.race([fleet.reconcile(ctx), timeout]);
  assert.deepEqual(
    ctx.sent.map((s) => s.key),
    ["a-prepare", "b-prepare", "c-prepare"],
  );
  // No ownership round trip to storage, and each county's settings are
  // recorded for workers to compare against.
  await assert.rejects(stat(join(root, "progress/owners/a.json")));
  const status = ctx.state.get("status") as {
    settings: Record<string, string>;
  };
  assert.equal(
    status.settings.a,
    settingsOf({ ...cfg.counties.a, county: "a" }),
  );
});

test("shared and legacy completions queue only one reconcile and release every worker", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "fleet-queue-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {},
    }),
  );
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = handlersOf(
    runtime.definitions.find((d) => d.name === "HarvestFleet"),
  );
  const ctx = fakeFleet("studio", {});
  for (const key of [
    "source:pinal~assessor",
    "publish:04021~tax",
    "duval-prepare",
  ]) {
    ctx.set("busy:cli:" + key, 1);
    ctx.set("after:" + key, 1);
  }
  const source = { name: "pinal", sourceId: "assessor", again: true };
  await fleet.sourceDone(ctx, source);
  await fleet.sharedPublishDone(ctx, { pubKey: "04021~tax", again: true });
  await fleet.miningDone(ctx, { name: "duval", stage: "prepare", again: true });
  await fleet.done(ctx, { name: "other", again: true });
  assert.deepEqual(
    ctx.sent.map((s) => s.method),
    ["reconcile"],
  );
  assert.deepEqual([...ctx.state.keys()], ["queued", "queued-id"]);
  await fleet.reconcile(ctx);
  await fleet.sourceDone(ctx, source);
  assert.equal(ctx.sent.length, 2);
});

test("passes that pile up shrink to one while work goes on being finished", async (t) => {
  const root = await tmpRoot(t, "fleet-backlog-");
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {},
    }),
  );
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg);
  t.after(() => runtime.close());
  const fleet = handlersOf(
    runtime.definitions.find((d) => d.name === "HarvestFleet"),
  );
  const ctx = fakeFleet("studio", {});
  type Headers = Record<string, string>;
  const waiting: Headers[] = [];
  const finishWork = async () => {
    await fleet.done(ctx, { name: "other", again: true });
    for (const { method, input } of ctx.sent.splice(0))
      if (method === "reconcile")
        waiting.push(
          (input as r.SendOpts<void> | undefined)?.getOpts().headers ?? {},
        );
    assert.ok(waiting.length, "nobody would see this work");
  };
  const pass = async () => {
    const headers = new Map(Object.entries(waiting.shift()!));
    ctx.request = () => ({ id: randomUUID(), headers });
    await fleet.reconcile(ctx);
  };
  /** Work ends during each pass, as it does on a busy node. */
  const passes = async (count: number) => {
    for (let i = 0; i < count; i++) {
      await pass();
      await finishWork();
    }
  };
  // What the release before left behind: its flag and passes without a header.
  ctx.set("queued", true);
  waiting.push({}, {}, {}, {}, {}, {});
  await passes(12);
  assert.equal(waiting.length, 1);

  // The poll and the commands ask for passes of their own.
  waiting.push({}, {}, {});
  await passes(7);
  assert.equal(waiting.length, 1);

  // A pass that is killed while it waits is replaced after the next poll.
  waiting.length = 0;
  waiting.push({});
  await passes(5);
  assert.equal(waiting.length, 1);
});
