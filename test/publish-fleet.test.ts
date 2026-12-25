import { test } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdir, mkdtemp, rm, stat, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type * as r from "@restatedev/restate-sdk";
import { readConfig, settingsOf } from "../src/config.ts";
import type { AtlasClient } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import {
  platformCheckId,
  platformFeed,
  runningVersion,
  updatesSchema,
  verifiedPayload,
} from "../src/updates.ts";
import {
  COMMIT_A,
  hillsboroughConfig,
  hillsboroughPlan,
  markCountyMigrated,
  openGate,
  pinalConfig,
  pinalPlan,
  tmpRoot,
  toCliPlanReport,
} from "./shared-input-harness.ts";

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
  const steps: string[] = [];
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
    steps,
    run: async (name: string, fn: () => Promise<unknown>) => {
      steps.push(name);
      return fn();
    },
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
  // A release that is rolled back in its first pass leaves the rest of that pass
  // to the release before, for which the staged version is not the running one.
  const own = fakeFleet("studio", {
    "NodeUpdater/platformStatus": {
      ...stage,
      version: runningVersion,
      checkId: platformCheckId(feed),
    },
  });
  assert.equal(await fleet.reconcile(own), null);
  for (const pass of [stale, own])
    assert.ok(pass.steps.includes("check-rejected"));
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

async function pendingRelease(
  t: import("node:test").TestContext,
  root: string,
) {
  const prev = process.env.MINING_RELEASES;
  t.after(() => {
    if (prev === undefined) delete process.env.MINING_RELEASES;
    else process.env.MINING_RELEASES = prev;
  });
  const releases = join(root, "releases");
  await mkdir(releases, { recursive: true });
  await writeFile(join(releases, "pending"), "0.1.999");
  process.env.MINING_RELEASES = releases;
  return releases;
}

async function publishCapSetup(
  t: import("node:test").TestContext,
  prefix: string,
  extraCounties: Record<string, unknown> = {},
  initialCap?: number | false,
  admin?: string,
) {
  const root = await tmpRoot(t, prefix);
  const list = join(root, "list.csv");
  await writeFile(list, "parcel_id\n100\n");
  const pPlan = pinalPlan(COMMIT_A);
  const hPlan = hillsboroughPlan(COMMIT_A);
  const makeCfg = (publishConcurrency?: number | false) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        ...(publishConcurrency !== undefined ? { publishConcurrency } : {}),
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            ...pinalConfig(list),
            publish: { enabled: true },
          },
          hillsborough: {
            enabled: true,
            owner: "studio",
            ...hillsboroughConfig(list, list),
            publish: { enabled: true },
          },
          ...extraCounties,
        },
      }),
    );
  let cfg = makeCfg(initialCap);
  const planCli = async (args: string[]) => {
    if (args[0] === "prepare" && args[1] === "--plan") {
      const countyArg = args[args.indexOf("--county") + 1];
      return {
        ok: true,
        report: toCliPlanReport(countyArg === "pinal" ? pPlan : hPlan),
      };
    }
    throw Error("Unexpected CLI call: " + args.join(" "));
  };
  const atlas = {} as AtlasClient;
  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli: planCli, version: "2.11.0-test" }),
    atlas,
    admin,
  });
  t.after(() => runtime.close());
  return {
    root,
    cfg,
    pPlan,
    hPlan,
    atlas,
    publisher: handlersOf(
      runtime.definitions.find((d) => d.name === "SharedPublisher"),
    ),
    fleet: handlersOf(
      runtime.definitions.find((d) => d.name === "HarvestFleet"),
    ),
    setCap: (next?: number | false) => {
      cfg = makeCfg(next);
    },
  };
}

const DUVAL_CLI = {
  enabled: true,
  owner: "studio",
  state: "FL",
  site: "clerk",
  hosts: ["clerk.example"],
  backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
  prepare: { source: "clerk.example" },
  publish: { enabled: true },
};

test("HarvestFleet starts 6 of 7 publishers by default, but replays a pass of the release before with its limit of 3", async (t) => {
  const { fleet } = await publishCapSetup(t, "fleet-pub-default-", {
    "duval-cli": DUVAL_CLI,
  });
  const started = (ctx: ReturnType<typeof fakeFleet>) =>
    ctx.sent.filter(
      (s) =>
        s.to === "SharedPublisher" ||
        (s.to === "MiningWorker" && s.key.endsWith("-publish")),
    ).length;
  const ctx = fakeFleet("studio", {});
  let journaled: Record<string, unknown> = {};
  ctx.run = async (name, fn) => {
    const result = await fn();
    if (name === "read-config") journaled = result as typeof journaled;
    return result;
  };
  await fleet.reconcile(ctx);
  assert.equal(started(ctx), 6);

  const replayed = fakeFleet("studio", {});
  const { _publishLimit, ...before } = journaled;
  assert.equal(_publishLimit, 6);
  replayed.run = async (name, fn) => (name === "read-config" ? before : fn());
  await fleet.reconcile(replayed);
  assert.equal(started(replayed), 3);
});

test("HarvestFleet caps concurrent publish dispatches, honors overrides and false opt-out, and wakes waiting groups on completion", async (t) => {
  const { root, fleet, setCap } = await publishCapSetup(
    t,
    "fleet-pub-cap-",
    {},
    3,
  );
  const ctx = fakeFleet("studio", {});
  const sentPubs = () =>
    ctx.sent
      .filter((s) => s.to === "SharedPublisher" && s.method === "nudge")
      .map((s) => s.key);

  // 1. publishConcurrency: 3 applies across all 6 publication groups.
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPubs(), [
    "04021~county",
    "04021~tax",
    "04021~sales_history",
  ]);

  // While 3 are busy, another reconcile dispatches nothing more.
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPubs(), []);

  // Completing one active publisher immediately queues a reconcile to pick up the 4th group.
  ctx.sent.length = 0;
  await fleet.sharedPublishDone(ctx, { pubKey: "04021~county", again: false });
  assert.deepEqual(
    ctx.sent.map((s) => s.method),
    ["reconcile"],
  );
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPubs(), ["12057~county"]);

  // Completing the remaining two dispatches the last two groups; once none are deferred,
  // a completion with again: false does not queue an extra reconcile.
  await fleet.sharedPublishDone(ctx, { pubKey: "04021~tax", again: false });
  await fleet.sharedPublishDone(ctx, {
    pubKey: "04021~sales_history",
    again: false,
  });
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPubs(), ["12057~tax", "12057~sales_history"]);

  ctx.sent.length = 0;
  await fleet.sharedPublishDone(ctx, { pubKey: "12057~county", again: false });
  assert.deepEqual(ctx.sent, []);

  // Finish remaining and test another override (publishConcurrency: 2).
  await fleet.sharedPublishDone(ctx, { pubKey: "12057~tax", again: false });
  await fleet.sharedPublishDone(ctx, {
    pubKey: "12057~sales_history",
    again: false,
  });
  setCap(2);
  ctx.tick(60000);
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.equal(sentPubs().length, 2);

  // Explicit opt-out (publishConcurrency: false) dispatches all remaining immediately.
  setCap(false);
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.equal(sentPubs().length, 4);

  // Uncommitted upgrade (`MINING_RELEASES/pending`) stays on the legacy replay path
  // so rollback never diverges; once `pending` clears, capped dispatch resumes.
  const releases = await pendingRelease(t, root);
  setCap(2);
  const pendingCtx = fakeFleet("studio", {});
  await fleet.reconcile(pendingCtx);
  assert.equal(
    pendingCtx.sent.filter(
      (s) => s.to === "SharedPublisher" && s.method === "nudge",
    ).length,
    6,
  );
  assert.equal(pendingCtx.state.has("publishCursor"), false);
  await rm(join(releases, "pending"));
  const settledCtx = fakeFleet("studio", {});
  await fleet.reconcile(settledCtx);
  assert.equal(
    settledCtx.sent.filter(
      (s) => s.to === "SharedPublisher" && s.method === "nudge",
    ).length,
    2,
  );
});

test("HarvestFleet rotates publish dispatch fairly so slow, failing, or multi-turn groups cannot starve waiting groups, and shares the cap with legacy publishers", async (t) => {
  const sha256 = "a".repeat(64);
  const { fleet } = await publishCapSetup(
    t,
    "fleet-pub-fair-",
    {
      "duval-cli": DUVAL_CLI,
      "duval-legacy": {
        owner: "studio",
        state: "FL",
        site: "acclaim",
        hosts: ["or.duvalclerk.com"],
        docTypes: ["MTG"],
        packagePath: "/tmp/duval.zip",
        sha256,
        backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
        publish: { enabled: true, onBackfillEnd: true },
      },
    },
    2,
  );
  const ctx = fakeFleet("studio", {});
  const sentPublishTargets = () =>
    ctx.sent
      .filter(
        (s) =>
          (s.to === "SharedPublisher" && s.method === "nudge") ||
          (s.to === "MortgagePublisher" && s.method === "nudge") ||
          (s.to === "MiningWorker" && s.key.endsWith("-publish")),
      )
      .map((s) => `${s.to}:${s.key}`);

  // Wave 1: dispatches first 2 targets.
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPublishTargets(), [
    "SharedPublisher:04021~county",
    "SharedPublisher:04021~tax",
  ]);

  // Simulate 04021~county taking 90s (> 60s throttle window) and finishing with again: true.
  // Round-robin must advance to 04021~sales_history rather than re-dispatching 04021~county.
  ctx.tick(90000);
  ctx.sent.length = 0;
  await fleet.sharedPublishDone(ctx, { pubKey: "04021~county", again: true });
  assert.ok(ctx.sent.some((s) => s.method === "reconcile"));
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentPublishTargets(), [
    "SharedPublisher:04021~sales_history",
  ]);

  // Drain remaining 5 targets across shared, CLI, and mortgage publishers before wrapping back to 04021~county.
  const order: string[] = [];
  const finish = async (target: string) => {
    const [svc, key] = target.split(":");
    ctx.sent.length = 0;
    if (svc === "SharedPublisher")
      await fleet.sharedPublishDone(ctx, { pubKey: key, again: false });
    else if (svc === "MiningWorker")
      await fleet.miningDone(ctx, {
        name: key.replace(/-publish$/, ""),
        stage: "publish",
        again: false,
      });
    else await fleet.publishDone(ctx, { name: key });
    assert.ok(
      ctx.sent.some((s) => s.method === "reconcile"),
      `${target} completion must wake deferred publishes`,
    );
    ctx.sent.length = 0;
    await fleet.reconcile(ctx);
    order.push(...sentPublishTargets());
  };

  await finish("SharedPublisher:04021~tax");
  await finish("SharedPublisher:04021~sales_history");
  await finish("SharedPublisher:12057~county");
  await finish("SharedPublisher:12057~tax");
  await finish("SharedPublisher:12057~sales_history");
  await finish("MiningWorker:duval-cli-publish");

  assert.deepEqual(order, [
    "SharedPublisher:12057~county",
    "SharedPublisher:12057~tax",
    "SharedPublisher:12057~sales_history",
    "MiningWorker:duval-cli-publish",
    "MortgagePublisher:duval-legacy",
    "SharedPublisher:04021~county",
  ]);

  // Expired (>24h) busy markers must not permanently occupy slots.
  ctx.tick(86400000 + 1000);
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.equal(sentPublishTargets().length, 2);
});

test("HarvestFleet dispatches SharedPublisher.compact independently of publishConcurrency, avoids slot overlap and starvation, validates leases, and respects pending releases", async (t) => {
  const { root, cfg, pPlan, hPlan, fleet } = await publishCapSetup(
    t,
    "fleet-compact-",
    {},
    2,
  );
  // 5 incremental groups total (3 on pinal, 2 on hillsborough); hillsborough's Tax has no identity.
  pPlan.publicationIdentities = {
    County: ["parcel_identifier"],
    Tax: ["parcel_identifier"],
    "Sales History": ["parcel_identifier"],
  };
  hPlan.publicationIdentities = {
    County: ["parcel_identifier"],
    "Sales History": ["parcel_identifier"],
  };
  for (const c of Object.values(cfg.counties)) c.publish!.dryRun = false;

  const ctx = fakeFleet("studio", {});
  const sent = (method: string) =>
    ctx.sent.filter((s) => s.to === "SharedPublisher" && s.method === method);
  const sentKeys = (method: string) => sent(method).map((s) => s.key);

  // Wave 1: compact runs first up to COMPACT_CONCURRENCY=4 (skipping non-incremental 12057~tax).
  // dispatchPublishes skips compacting keys so compact never occupies a publish slot behind an exclusive lock,
  // dispatching the 2 non-compacting groups instead.
  await fleet.reconcile(ctx);
  assert.deepEqual(sentKeys("compact"), [
    "04021~county",
    "04021~tax",
    "04021~sales_history",
    "12057~county",
  ]);
  assert.deepEqual(sentKeys("nudge"), ["12057~tax", "12057~sales_history"]);
  const leases = new Map(
    sent("compact").map((s) => {
      const input = s.input as { fromFleet?: boolean; lease?: number };
      assert.equal(input.fromFleet, true);
      assert.equal(typeof input.lease, "number");
      return [s.key, input.lease!];
    }),
  );

  // A stale or missing-lease completion must not clear an active compact lease or wake reconcile.
  ctx.sent.length = 0;
  await fleet.sharedCompactDone(ctx, {
    pubKey: "04021~county",
    lease: leases.get("04021~county")! - 1,
  });
  await fleet.sharedCompactDone(ctx, { pubKey: "04021~county" });
  assert.equal(ctx.sent.length, 0);

  // A matching completion frees the slot and wakes reconcile (for deferred publishes and compactions).
  await fleet.sharedCompactDone(ctx, {
    pubKey: "04021~county",
    lease: leases.get("04021~county"),
  });
  leases.delete("04021~county");
  assert.deepEqual(
    ctx.sent.map((s) => s.method),
    ["reconcile"],
  );

  // Freeing a publish slot lets 04021~county publish and lets deferred 12057~sales_history compact.
  await fleet.sharedPublishDone(ctx, {
    pubKey: "12057~sales_history",
    again: false,
  });
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentKeys("compact"), ["12057~sales_history"]);
  assert.deepEqual(sentKeys("nudge"), ["04021~county"]);
  leases.set(
    "12057~sales_history",
    (sent("compact")[0].input as { lease?: number }).lease!,
  );

  // Completing all work respects the 5m cooldown, then dryRun excludes pinal at 5m.
  for (const [pubKey, lease] of leases) {
    await fleet.sharedCompactDone(ctx, { pubKey, lease });
  }
  await fleet.sharedPublishDone(ctx, { pubKey: "12057~tax", again: false });
  await fleet.sharedPublishDone(ctx, { pubKey: "04021~county", again: false });
  ctx.tick(60_000);
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  assert.deepEqual(sentKeys("compact"), []);
  for (const pubKey of sentKeys("nudge")) {
    await fleet.sharedPublishDone(ctx, { pubKey, again: false });
  }

  cfg.counties.pinal.publish!.dryRun = true;
  ctx.tick(240_000);
  ctx.sent.length = 0;
  await fleet.reconcile(ctx);
  // Pinal is dryRun; 12057~sales_history compacts while deferred 12057~county takes its publish turn.
  assert.deepEqual(sentKeys("compact"), ["12057~sales_history"]);
  assert.ok(sentKeys("nudge").includes("12057~county"));
  cfg.counties.pinal.publish!.dryRun = false;

  // Uncommitted upgrade (MINING_RELEASES/pending) must never dispatch compact.
  const releases = await pendingRelease(t, root);
  const pendingCtx = fakeFleet("studio", {});
  await fleet.reconcile(pendingCtx);
  assert.deepEqual(
    pendingCtx.sent.filter((s) => s.method === "compact"),
    [],
  );

  // Replaying an earlier release (no _compact) preserves journal order and dispatches no compact.
  await rm(join(releases, "pending"));
  const replayCtx = fakeFleet("studio", {});
  replayCtx.run = async (name: string, fn: () => Promise<unknown>) =>
    name === "read-config"
      ? { ...cfg, _cappedPublish: true, _publishLimit: 2 }
      : fn();
  await fleet.reconcile(replayCtx);
  assert.deepEqual(
    replayCtx.sent.filter((s) => s.method === "compact"),
    [],
  );
});

test("HarvestFleet never starves compact or publish across default/uncapped/cap-1 fleets or slow (>5m) compactions", async (t) => {
  for (const cap of [undefined, false, 1] as const) {
    const { cfg, pPlan, fleet } = await publishCapSetup(
      t,
      `fleet-compact-nostarve-${String(cap)}-`,
      {},
      cap,
    );
    delete cfg.counties.hillsborough;
    pPlan.publicationIdentities = { County: ["parcel_identifier"] };
    cfg.counties.pinal.publish!.dryRun = false;

    const ctx = fakeFleet("studio", {});
    for (let poll = 0; poll < 3; poll++) {
      if (poll > 0) ctx.tick(300_000);
      ctx.sent.length = 0;
      await fleet.reconcile(ctx);
      const compactCall = ctx.sent.find((s) => s.method === "compact");
      assert.equal(compactCall?.key, "04021~county");
      const otherKeys = ctx.sent
        .filter((s) => s.method === "nudge")
        .map((s) => s.key);
      assert.ok(!otherKeys.includes("04021~county"));
      // On poll 1, simulate a slow compaction (>5m): cooldown starts at completion so publish still runs next.
      if (poll === 1) ctx.tick(360_000);
      ctx.sent.length = 0;
      await fleet.sharedCompactDone(ctx, {
        pubKey: "04021~county",
        lease: (compactCall!.input as { lease?: number }).lease,
      });
      assert.deepEqual(
        ctx.sent.map((s) => s.method),
        ["reconcile"],
      );
      if (cap === 1) {
        // Compacting County must not occupy the sole publish slot: Tax publishes immediately.
        assert.deepEqual(otherKeys, ["04021~tax"]);
        // Simulate 151s publish turns across multiple cycles (>5m total wait for County):
        // deferred County must get priority over its next compaction and receive publish turns.
        let countyTurns = 0;
        let activePub = "04021~tax";
        for (let turn = 0; turn < 11; turn++) {
          ctx.tick(151_000);
          await fleet.sharedPublishDone(ctx, {
            pubKey: activePub,
            again: false,
          });
          ctx.sent.length = 0;
          await fleet.reconcile(ctx);
          const nextCompact = ctx.sent.find((s) => s.method === "compact");
          if (nextCompact)
            await fleet.sharedCompactDone(ctx, {
              pubKey: nextCompact.key,
              lease: (nextCompact.input as { lease?: number }).lease,
            });
          activePub = ctx.sent.find((s) => s.method === "nudge")!.key;
          if (activePub === "04021~county") countyTurns++;
        }
        assert.ok(countyTurns >= 2);
        break;
      }
      for (const pubKey of otherKeys) {
        await fleet.sharedPublishDone(ctx, { pubKey, again: false });
      }
      ctx.sent.length = 0;
      await fleet.reconcile(ctx);
      assert.deepEqual(
        ctx.sent.filter((s) => s.method === "compact"),
        [],
      );
      const nudged = ctx.sent
        .filter((s) => s.method === "nudge")
        .map((s) => s.key);
      assert.ok(nudged.includes("04021~county"));
      for (const pubKey of nudged) {
        await fleet.sharedPublishDone(ctx, { pubKey, again: false });
      }
    }
  }
});

/** Answers as Restate's admin API: these publishers have a call. */
async function restateWith(
  t: import("node:test").TestContext,
  publishers: string[] | "broken" | "reporting",
) {
  const server = createServer((_req, res) => {
    if (publishers === "broken") res.statusCode = 500;
    const rows = Array.isArray(publishers)
      ? publishers.map((key) => ({ report: false, key }))
      : publishers === "reporting"
        ? [{ report: true, key: "studio" }]
        : [];
    res.end(JSON.stringify({ rows }));
  }).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => server.close());
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

const TAX = "04021~tax";
const HOUR = 3_600_000;
for (const { name, publishers, age, held } of [
  { name: "was killed", publishers: [], age: HOUR, held: false },
  { name: "still has a call", publishers: [TAX], age: HOUR, held: true },
  { name: "was started just now", publishers: [], age: 60_000, held: true },
  {
    name: "has a report on its way",
    publishers: "reporting" as const,
    age: HOUR,
    held: true,
  },
  {
    name: "Restate says nothing about",
    publishers: "broken" as const,
    age: HOUR,
    held: true,
  },
])
  test(`the place of a publisher that ${name} is ${held ? "kept" : "given to the next one"}`, async (t) => {
    const { root, cfg, fleet } = await publishCapSetup(
      t,
      "fleet-killed-",
      {},
      1,
      await restateWith(t, publishers),
    );
    delete cfg.counties.hillsborough;
    markCountyMigrated(root, "pinal", cfg);
    const ctx = fakeFleet("studio", {});
    const until = (await ctx.date.now()) - age + 24 * HOUR;
    ctx.set("busy:cli:publish:" + TAX, until);
    await fleet.reconcile(ctx);
    const nudged = ctx.sent.filter((s) => s.method === "nudge");
    assert.equal(nudged.length, held ? 0 : 1);
    if (held) assert.equal(ctx.state.get("busy:cli:publish:" + TAX), until);
  });

test("an update does not wait for a publisher that was killed", async (t) => {
  const { ctx, lease, fleet, draining } = await stagedUpdate(
    t,
    await restateWith(t, []),
  );
  ctx.set("busy:cli:publish:" + TAX, lease - HOUR);
  await fleet.reconcile(ctx);
  assert.equal(draining(), true);
});

/** A fleet whose next pass finds version 9.9.9 staged. */
async function stagedUpdate(
  t: import("node:test").TestContext,
  admin?: string,
) {
  const setup = await publishCapSetup(t, "fleet-update-", {}, undefined, admin);
  await rm(join(await pendingRelease(t, setup.root), "pending"));
  const { send } = process;
  t.after(() => void (process.send = send));
  process.send = () => true;
  for (const plan of [setup.pPlan, setup.hPlan])
    plan.publicationIdentities = { County: ["parcel_identifier"] };
  for (const c of Object.values(setup.cfg.counties)) c.publish!.dryRun = false;
  const ctx = fakeFleet("studio", {
    "NodeUpdater/platformStatus": {
      result: "staged",
      version: "9.9.9",
      checkedAt: Date.now(),
      checkId: platformCheckId(platformFeed()!),
    },
  });
  const lease = (await ctx.date.now()) + 86_400_000;
  const started = () => [
    ...new Set(ctx.sent.splice(0).map((s) => `${s.to}/${s.method}`)),
  ];
  const draining = () =>
    Boolean((ctx.state.get("status") as { draining?: boolean }).draining);
  const finishSources = () => {
    for (const key of ctx.state.keys())
      if (key.startsWith("busy:cli:source:")) ctx.clear(key);
  };
  return { ...setup, ctx, lease, started, draining, finishSources };
}

test("an update lets running publishers finish while the sources go on, and does not wait for queued compactions", async (t) => {
  const { fleet, ctx, lease, started, draining, finishSources } =
    await stagedUpdate(t);
  ctx.set("busy:cli:compact:04021~county", lease);
  ctx.set("busy:cli:publish:04021~tax", lease);

  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(draining(), false);
  const work = started();
  assert.ok(work.includes("SourceWorker/advanceBatched"));
  assert.ok(!work.some((s) => s.startsWith("SharedPublisher/")), String(work));

  await fleet.sharedPublishDone(ctx, { pubKey: "04021~tax", again: false });
  ctx.set("publishing:duval", await ctx.date.now());
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(draining(), false);

  await fleet.publishDone(ctx, { name: "duval" });
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(draining(), true);
  started();
  finishSources();
  assert.equal(await fleet.reconcile(ctx), "9.9.9");
  assert.ok(ctx.state.has("busy:cli:compact:04021~county"));
});

test("an update waits three hours at most for a publisher", async (t) => {
  const { fleet, ctx, lease, draining, finishSources } = await stagedUpdate(t);
  ctx.set("busy:cli:publish:04021~tax", lease);
  await fleet.reconcile(ctx);
  ctx.tick(3 * 3_600_000 - 1);
  await fleet.reconcile(ctx);
  assert.equal(draining(), false);
  ctx.tick(1);
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(draining(), true);
  finishSources();
  assert.equal(await fleet.reconcile(ctx), "9.9.9");
});

test("an update waits for a publisher that the fleet did not start, and none begins meanwhile", async (t) => {
  const setup = await stagedUpdate(t);
  const { root, cfg, fleet, publisher, atlas, ctx } = setup;
  // A pass before the release is staged plans the counties.
  const { send } = process;
  delete process.send;
  await fleet.reconcile(ctx);
  process.send = send;
  for (const key of ctx.state.keys())
    if (key.startsWith("busy:cli:publish:")) ctx.clear(key);
  markCountyMigrated(root, "pinal", cfg);
  const call = (key: string) => {
    const made = fakeFleet(key, {
      "HarvestFleet/pinnedPlan": ctx.state.get("plan:pinal"),
    });
    made.set("status", {
      stage: "failed",
      nextRetryAt: 1,
      pinCursor: 0,
      counts: {},
      pending: { pr: "https://github.com/elephant-xyz/atlas/pull/1" },
    });
    return made;
  };
  const asked = Promise.withResolvers<void>();
  const answer = Promise.withResolvers<"open">();
  let checks = 0;
  atlas.status = () => {
    checks++;
    asked.resolve();
    return answer.promise;
  };
  const running = publisher.compact(call("04021~county"), {});
  await asked.promise;
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(setup.draining(), false);
  for (const method of ["compact", "nudge"]) {
    const next = call("04021~tax");
    const before = structuredClone(next.state);
    await publisher[method](next, { fromFleet: true });
    assert.equal(checks, 1);
    assert.deepEqual(next.state, before);
  }
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(setup.draining(), false);
  answer.resolve("open");
  await running;
  assert.equal(await fleet.reconcile(ctx), null);
  assert.equal(setup.draining(), true);
  setup.finishSources();
  assert.equal(await fleet.reconcile(ctx), "9.9.9");
});
