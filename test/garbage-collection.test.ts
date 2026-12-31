import { test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  mkdir,
  mkdtemp,
  readdir,
  rm,
  writeFile,
  stat,
  utimes,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { SharedPublisherCatalog } from "../src/shared-publisher-catalog.ts";
import {
  garbageCollectionConfig,
  readConfig,
  settingsOf,
  type Config,
  type GarbageCollectionConfig,
} from "../src/config.ts";
import { DECIMAL_GB } from "../src/disk-pressure.ts";
import {
  garbageCollector,
  type GarbageCollectionResult,
  type GarbageCollectorStatus,
} from "../src/garbage-collector.ts";
import type { GarbageCollectionInput } from "../src/garbage-files.ts";
import { services } from "../src/services.ts";
import { start } from "../src/main.ts";
import { setTimeout as wait } from "node:timers/promises";
import {
  COMMIT_A,
  startRestate,
  createRuntimeHarness,
  markCountyMigrated,
  seedRecords,
  openGate,
  pinalConfig,
  pinalPlan,
  toCliPlanReport,
  type ServiceDef,
} from "./shared-input-harness.ts";

const baseConfig = (extras: Record<string, unknown> = {}) =>
  JSON.stringify({
    nodeId: "studio",
    storage: { provider: "filesystem", root: "/tmp/archive" },
    counties: {
      duval: {
        owner: "studio",
        state: "FL",
        site: "acclaim",
        hosts: ["or.duvalclerk.com"],
        docTypes: ["MTG"],
        packagePath: "/tmp/duval.zip",
        sha256: "a".repeat(64),
      },
    },
    ...extras,
  });

test("garbageCollection is optional on Config and resolves documented defaults with partial overrides", () => {
  const withoutGc = readConfig(baseConfig());
  assert.equal(withoutGc.garbageCollection, undefined);
  const resolved: GarbageCollectionConfig = garbageCollectionConfig(withoutGc);
  assert.deepEqual(resolved, {
    enabled: true,
    dryRun: false,
    packCars: true,
    dropPublishedYears: true,
    dropYearsWithRejected: false,
    schedule: "0 * * * *",
    retention: {
      abandonedScratchHours: 24,
      temporaryFilesHours: 24,
      adoptedLegacyHours: 24,
      previousCarDays: 0,
      logsDays: 7,
      cliVersions: 2,
      nodeVersions: 2,
      failedInputsDays: null,
    },
    diskPressure: {
      enabled: true,
      checkIntervalMinutes: 5,
      lowWatermarkGB: 100,
      criticalWatermarkGB: 10,
      resumeWatermarkGB: 30,
    },
    limits: {
      maxConcurrentDeletes: 4,
      batchSize: 1000,
    },
  });

  const withPartial = readConfig(
    baseConfig({
      garbageCollection: {
        dryRun: true,
        schedule: "15 */2 * * *",
        retention: {
          adoptedLegacyHours: 48,
          previousCarDays: 3,
          logsDays: 14,
          failedInputsDays: null,
        },
        diskPressure: { lowWatermarkGB: 120, resumeWatermarkGB: 40 },
        limits: { batchSize: 250 },
      },
    }),
  );
  assert.deepEqual(garbageCollectionConfig(withPartial), {
    enabled: true,
    dryRun: true,
    packCars: true,
    dropPublishedYears: true,
    dropYearsWithRejected: false,
    schedule: "15 */2 * * *",
    retention: {
      abandonedScratchHours: 24,
      temporaryFilesHours: 24,
      adoptedLegacyHours: 48,
      previousCarDays: 3,
      logsDays: 14,
      cliVersions: 2,
      nodeVersions: 2,
      failedInputsDays: null,
    },
    diskPressure: {
      enabled: true,
      checkIntervalMinutes: 5,
      lowWatermarkGB: 120,
      criticalWatermarkGB: 10,
      resumeWatermarkGB: 40,
    },
    limits: {
      maxConcurrentDeletes: 4,
      batchSize: 250,
    },
  });

  const withOptOut = readConfig(
    baseConfig({
      garbageCollection: {
        retention: { adoptedLegacyHours: null },
      },
    }),
  );
  assert.equal(
    garbageCollectionConfig(withOptOut).retention.adoptedLegacyHours,
    null,
  );

  // Adding garbageCollection at node level does not perturb county assignment digests.
  assert.equal(
    settingsOf({ ...withoutGc.counties.duval, county: "duval" }),
    settingsOf({ ...withPartial.counties.duval, county: "duval" }),
  );
});

test("rejects invalid garbageCollection schedules, watermarks, retention, limits, and unknown fields", () => {
  const invalidCases: Record<string, unknown>[] = [
    { schedule: "not a cron" },
    { schedule: "0 * * *" },
    { schedule: "60 * * * *" },
    { retention: { abandonedScratchHours: 0 } },
    { retention: { temporaryFilesHours: -1 } },
    { retention: { adoptedLegacyHours: 0 } },
    { retention: { adoptedLegacyHours: -1 } },
    { retention: { adoptedLegacyHours: 1.5 } },
    { retention: { previousCarDays: -1 } },
    { retention: { logsDays: 1.5 } },
    { retention: { cliVersions: 0 } },
    { retention: { nodeVersions: 0 } },
    { retention: { failedInputsDays: 0 } },
    { retention: { failedInputsDays: -5 } },
    { retention: { failedInputsDays: 30 } },
    { diskPressure: { checkIntervalMinutes: 0 } },
    { diskPressure: { lowWatermarkGB: 0 } },
    { diskPressure: { criticalWatermarkGB: 30, resumeWatermarkGB: 30 } },
    { diskPressure: { criticalWatermarkGB: 40, resumeWatermarkGB: 30 } },
    { diskPressure: { resumeWatermarkGB: 120, lowWatermarkGB: 100 } },
    { limits: { maxConcurrentDeletes: 0 } },
    { limits: { batchSize: 0 } },
    { extraUnknownKey: true },
  ];
  for (const garbageCollection of invalidCases)
    assert.throws(
      () => readConfig(baseConfig({ garbageCollection })),
      `Expected invalid garbageCollection to throw: ${JSON.stringify(garbageCollection)}`,
    );

  // Boundary: resumeWatermarkGB === lowWatermarkGB is allowed while critical < resume.
  const tight = readConfig(
    baseConfig({
      garbageCollection: {
        diskPressure: {
          criticalWatermarkGB: 10,
          resumeWatermarkGB: 30,
          lowWatermarkGB: 30,
        },
      },
    }),
  );
  assert.equal(garbageCollectionConfig(tight).diskPressure.lowWatermarkGB, 30);
});

test("shared publishers accept only a local CAR gateway and reject local record identity overrides", () => {
  const sharedCounty = (publish?: Record<string, unknown>) =>
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/archive" },
      counties: {
        pinal: {
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Sales History"],
          ...(publish ? { publish } : {}),
        },
      },
    });

  const gateway = "https://ipfs.example.org";
  const valid = readConfig(
    sharedCounty({ enabled: true, carBaseline: { gateway } }),
  );
  assert.deepEqual(valid.counties.pinal.publish?.carBaseline, { gateway });
  assert.equal(
    readConfig(sharedCounty({ enabled: true })).counties.pinal.publish
      ?.carBaseline,
    undefined,
  );
  for (const carBaseline of [
    { identity: { county: ["parcel_identifier"] } },
    { gateway, identity: { county: ["parcel_identifier"] } },
    { gateway: "http://ipfs.example.org" },
    { gateway: "https://user@ipfs.example.org" },
    { gateway: "https://ipfs.example.org?key=value" },
    { gateway: "https://ipfs.example.org#fragment" },
    { gateway, extra: true },
  ])
    assert.throws(
      () => readConfig(sharedCounty({ carBaseline })),
      /carBaseline/,
    );

  // Legacy counties cannot configure shared publish.carBaseline.
  assert.throws(
    () =>
      readConfig(
        JSON.stringify({
          nodeId: "studio",
          storage: { provider: "filesystem", root: "/tmp/archive" },
          counties: {
            duval: {
              owner: "studio",
              state: "FL",
              site: "acclaim",
              hosts: ["or.duvalclerk.com"],
              docTypes: ["MTG"],
              packagePath: "/tmp/duval.zip",
              sha256: "a".repeat(64),
              publish: {
                carBaseline: { gateway },
              },
            },
          },
        }),
      ),
    /dataGroups/,
  );
});

const emptyGcResult = (
  overrides: Partial<GarbageCollectionResult> = {},
): GarbageCollectionResult => ({
  scanned: 10,
  eligible: 2,
  deleted: 2,
  bytesEligible: 5000,
  bytesDeleted: 5000,
  skipped: 0,
  errors: [],
  ...overrides,
});

async function drainSent(h: ReturnType<typeof createRuntimeHarness>, max = 10) {
  for (let i = 0; i < max && h.sent.length; i++) {
    const msg = h.sent.shift()!;
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
  }
}

test("GarbageCollector schedules UTC hourly collection without runaway loops and respects disabled and dryRun", async () => {
  let activeCfg: Config = readConfig(baseConfig());
  const calls: GarbageCollectionInput[] = [];
  const gc = garbageCollector({
    nodeId: "studio",
    archiveRoot: "/tmp/archive",
    workRoot: "/tmp/work",
    load: async () => activeCfg,
    probe: async () => 500 * DECIMAL_GB,
    collect: async (input) => {
      calls.push(input);
      return input.config.dryRun
        ? emptyGcResult({ deleted: 0, bytesDeleted: 0 })
        : emptyGcResult();
    },
  });
  const h = createRuntimeHarness([
    gc.collector as unknown as ServiceDef,
    gc.sweep as unknown as ServiceDef,
  ]);

  // First check arms schedule at 10:00:00Z without firing immediately.
  const check = () =>
    h.invoke<boolean>(
      "GarbageCollector",
      "studio",
      "check",
      garbageCollectionConfig(activeCfg),
    );
  assert.equal(await check(), false);
  assert.equal(h.sent.length, 0);
  const armed = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(armed.enabled, true);
  assert.equal(armed.diskPressure?.level, "normal");
  assert.equal(armed.lastRun, undefined);

  // 30 minutes later (10:30:00Z): still before 11:00:00Z UTC hourly slot.
  h.advanceClock(30 * 60_000);
  await check();
  assert.equal(h.sent.length, 0);

  // At 11:00:00Z: fires exactly once for the 11:00 slot.
  h.advanceClock(30 * 60_000);
  await check();
  assert.equal(h.sent.length, 1);
  assert.equal(h.sent[0].to, "GarbageSweep");
  await drainSent(h);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].root, "/tmp/work");
  assert.equal(calls[0].config.dryRun, false);

  const afterHourly = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(afterHourly.running, undefined);
  assert.equal(afterHourly.lastRun?.reason, "schedule");
  assert.equal(afterHourly.lastRun?.dryRun, false);
  assert.equal(afterHourly.lastRun?.result?.deleted, 2);

  assert.ok(
    afterHourly.diskPressure?.checkedAt,
    "preserve the actual disk sample timestamp",
  );

  // Repeated checks inside the same hour do not re-trigger (no runaway loop).
  h.advanceClock(5 * 60_000);
  await check();
  h.advanceClock(5 * 60_000);
  await check();
  assert.equal(h.sent.length, 0);

  // Hot-reload dryRun: true -> next hourly slot reports eligible bytes with 0 deletions.
  activeCfg = readConfig(baseConfig({ garbageCollection: { dryRun: true } }));
  h.advanceClock(50 * 60_000);
  await check();
  await drainSent(h);
  assert.equal(calls.length, 2);
  assert.equal(calls[1].config.dryRun, true);
  const afterDryRun = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(afterDryRun.dryRun, true);
  assert.equal(afterDryRun.lastRun?.dryRun, true);
  assert.equal(afterDryRun.lastRun?.result?.eligible, 2);
  assert.equal(afterDryRun.lastRun?.result?.deleted, 0);
  assert.equal(afterDryRun.lastRun?.result?.bytesDeleted, 0);

  // Hot-reload enabled: false -> never runs collection on subsequent hourly slots.
  activeCfg = readConfig(baseConfig({ garbageCollection: { enabled: false } }));
  h.advanceClock(60 * 60_000);
  await check();
  assert.equal(h.sent.length, 0);
  assert.equal(calls.length, 2);
  const disabledStatus = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(disabledStatus.enabled, false);
  assert.equal(disabledStatus.diskPressure, undefined);
});

test("GarbageCollector checks disk every 5min, triggers immediate GC below 100 GB without idle thrashing, pauses below 10 GB across restarts until >= 30 GB", async () => {
  let activeCfg: Config = readConfig(baseConfig());
  let archiveFree = 200 * DECIMAL_GB;
  let workFree = 200 * DECIMAL_GB;
  let probeCalls = 0;
  let collectCalls = 0;
  let deleteBytes = 0;

  const makeGc = () =>
    garbageCollector({
      nodeId: "studio",
      archiveRoot: "/tmp/archive",
      workRoot: "/tmp/work",
      load: async () => activeCfg,
      probe: async (p) => {
        probeCalls++;
        return p === "/tmp/archive" ? archiveFree : workFree;
      },
      collect: async () => {
        collectCalls++;
        if (deleteBytes > 0) {
          archiveFree += deleteBytes;
          workFree += deleteBytes;
        }
        return emptyGcResult({
          deleted: deleteBytes > 0 ? 1 : 0,
          bytesDeleted: deleteBytes,
        });
      },
    });

  const gc1 = makeGc();
  const h = createRuntimeHarness([
    gc1.collector as unknown as ServiceDef,
    gc1.sweep as unknown as ServiceDef,
  ]);
  const check = (harness = h) =>
    harness.invoke<boolean>(
      "GarbageCollector",
      "studio",
      "check",
      garbageCollectionConfig(activeCfg),
    );

  // First check probes both archive and work (2 probe calls).
  assert.equal(await check(), false);
  assert.equal(probeCalls, 2);
  assert.equal(h.sent.length, 0);

  // Within 5 minutes (4m59s), does not re-probe disk.
  h.advanceClock(4 * 60_000 + 59_000);
  assert.equal(await check(), false);
  assert.equal(probeCalls, 2);

  // At 5 minutes, work drops to 80 GB (< 100 GB): triggers immediate GC, does not pause.
  workFree = 80 * DECIMAL_GB;
  h.advanceClock(1_000);
  assert.equal(await check(), false);
  assert.equal(probeCalls, 4);
  assert.equal(h.sent.length, 1);
  await drainSent(h);
  assert.equal(collectCalls, 1);

  // When a pressure sweep reclaims 0 bytes, subsequent 5min checks re-probe disk but do NOT thrash GC every 5min.
  h.advanceClock(5 * 60_000);
  assert.equal(await check(), false);
  assert.equal(probeCalls, 6);
  assert.equal(h.sent.length, 0);

  // Escalating from low -> critical (< 10 GB) pauses acquisitions AND immediately triggers GC despite idle backoff.
  archiveFree = 8 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  assert.equal(await check(), true);
  assert.equal(h.sent.length, 1);
  await drainSent(h);
  assert.equal(collectCalls, 2);

  // Simulate process restart with persisted Restate state while disk recovers to 20 GB (< 30 GB).
  archiveFree = 20 * DECIMAL_GB;
  workFree = 20 * DECIMAL_GB;
  const gc2 = makeGc();
  const hRestarted = createRuntimeHarness([
    gc2.collector as unknown as ServiceDef,
    gc2.sweep as unknown as ServiceDef,
  ]);
  for (const [storeKey, map] of h.stores)
    hRestarted.stores.set(storeKey, new Map(structuredClone([...map])));
  // Advance past the 1h idle backoff so GC runs again after restart.
  hRestarted.advanceClock(65 * 60_000);

  assert.equal(await check(hRestarted), true);
  assert.equal(hRestarted.sent.length, 1);

  // GC frees 10 GB -> both volumes reach 30 GB (>= resumeWatermarkGB) -> next check immediately re-probes and clears pause.
  deleteBytes = 10 * DECIMAL_GB;
  await drainSent(hRestarted);
  assert.equal(await check(hRestarted), false);
  const resumed = await hRestarted.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(resumed.diskPressure?.level, "low");

  // Hot-reloading diskPressure.enabled: false immediately clears pause even when disk is critical.
  archiveFree = 5 * DECIMAL_GB;
  hRestarted.advanceClock(5 * 60_000);
  assert.equal(await check(hRestarted), true);
  activeCfg = readConfig(
    baseConfig({ garbageCollection: { diskPressure: { enabled: false } } }),
  );
  assert.equal(await check(hRestarted), false);
});

test("GarbageCollector avoids concurrent sweeps, keeps check/status non-blocking during long GC, and recovers from sweep errors", async () => {
  let activeCfg: Config = readConfig(baseConfig());
  let freeBytes = 80 * DECIMAL_GB;
  let collectCalls = 0;
  let shouldThrow = false;
  const gc = garbageCollector({
    nodeId: "studio",
    archiveRoot: "/tmp/archive",
    workRoot: "/tmp/work",
    load: async () => activeCfg,
    probe: async () => freeBytes,
    collect: async () => {
      collectCalls++;
      if (shouldThrow) throw Error("disk read failure");
      return emptyGcResult();
    },
  });
  const h = createRuntimeHarness([
    gc.collector as unknown as ServiceDef,
    gc.sweep as unknown as ServiceDef,
  ]);
  const check = () =>
    h.invoke<boolean>(
      "GarbageCollector",
      "studio",
      "check",
      garbageCollectionConfig(activeCfg),
    );

  // First check dispatches one sweep (not yet executed, simulating an in-flight long GC).
  assert.equal(await check(), false);
  assert.equal(h.sent.length, 1);
  const firstSweep = h.sent.shift()!;

  // While first sweep is still running, disk drops to critical (< 10 GB) 5 minutes later:
  // check() completes immediately without waiting for sweep, updates pause state, and does NOT launch a second sweep.
  freeBytes = 5 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  assert.equal(await check(), true);
  assert.equal(h.sent.length, 0);
  const midStatus = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.ok(midStatus.running);

  // Stale completion with mismatched runId is ignored.
  await h.invoke("GarbageCollector", "studio", "complete", {
    runId: "studio-999",
    reason: "pressure",
    dryRun: false,
    startedAt: 0,
    finishedAt: 1,
  });
  assert.ok(
    (
      await h.invoke<GarbageCollectorStatus>(
        "GarbageCollector",
        "studio",
        "status",
      )
    ).running,
  );

  // First sweep fails -> error recorded and running lock released so later checks can retry after backoff.
  shouldThrow = true;
  await h.invoke(
    firstSweep.to,
    firstSweep.key,
    firstSweep.method,
    firstSweep.input,
  );
  await drainSent(h);
  const afterError = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(afterError.running, undefined);
  assert.match(afterError.lastRun?.error ?? "", /disk read failure/);
  assert.equal(collectCalls, 1);

  // If GC is hot-reloaded to disabled while a sweep is queued, GarbageSweep skips collectGarbage.
  shouldThrow = false;
  h.advanceClock(65 * 60_000);
  await check();
  assert.equal(h.sent.length, 1);
  activeCfg = readConfig(baseConfig({ garbageCollection: { enabled: false } }));
  await drainSent(h);
  assert.equal(collectCalls, 1);
  const afterSkip = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(afterSkip.running, undefined);
  assert.equal(afterSkip.lastRun?.skippedDisabled, true);
});

test("HarvestFleet pauses shared source, mining prepare, and legacy document acquisitions under disk pressure while continuing other progress and staying non-blocking during long GC", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "gc-fleet-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const archiveRoot = join(dir, "archive");
  const workRoot = join(dir, "work");
  await mkdir(archiveRoot, { recursive: true });
  await mkdir(workRoot, { recursive: true });
  const listPath = join(dir, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  const sha256 = "a".repeat(64);
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: archiveRoot },
      publishConcurrency: false,
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          ...pinalConfig(listPath),
          publish: { enabled: true },
        },
        "duval-cli": {
          enabled: true,
          owner: "studio",
          state: "FL",
          site: "clerk-cli",
          hosts: ["clerk-cli.example"],
          backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
          prepare: {
            workflowZip: "/tmp/w.zip",
            sha256,
            transform: { packagePath: "/tmp/t.zip", sha256 },
          },
          publish: { enabled: true },
        },
        "duval-legacy": {
          enabled: true,
          owner: "studio",
          state: "FL",
          site: "acclaim",
          hosts: ["or.duvalclerk.com"],
          docTypes: ["MTG"],
          packagePath: "/tmp/duval.zip",
          sha256,
          backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
          publish: {
            enabled: true,
            schedule: { cron: "0 * * * *", timeZone: "UTC" },
          },
        },
      },
    }),
  );

  let availableBytes = 500 * DECIMAL_GB;
  const plan = pinalPlan(COMMIT_A);
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root: workRoot,
    gate: openGate,
    resolve: async () => ({
      version: "2.11.0-test",
      cli: async (args) => {
        if (args[0] === "prepare" && args[1] === "--plan")
          return { ok: true, report: toCliPlanReport(plan) };
        throw Error("Unexpected CLI call: " + args.join(" "));
      },
    }),
    diskProbe: async () => availableBytes,
    collectGarbage: async () => emptyGcResult({ deleted: 0, bytesDeleted: 0 }),
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  // Initial healthy reconcile starts all three acquisition types + non-acquisition workers.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.ok(
    h.sent.some((m) => m.to === "SourceWorker" && m.key === "pinal~assessor"),
  );
  assert.ok(
    h.sent.some(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-prepare",
    ),
  );
  assert.ok(
    h.sent.some(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-transform",
    ),
  );
  assert.ok(
    h.sent.some(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-publish",
    ),
  );
  assert.ok(
    h.sent.some((m) => m.to === "HarvestCounty" && m.key === "duval-legacy"),
  );
  assert.ok(
    h.sent.some(
      (m) => m.to === "MortgagePublisher" && m.key === "duval-legacy",
    ),
  );
  assert.ok(h.sent.some((m) => m.to === "SharedPublisher"));
  assert.equal(h.sent.filter((m) => m.to === "GarbageSweep").length, 0);

  // Mark all workers done so the next reconcile sees idle counties.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  for (const stage of ["prepare", "transform", "publish"] as const)
    await h.invoke("HarvestFleet", "studio", "miningDone", {
      name: "duval-cli",
      stage,
    });
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "duval-legacy",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "duval-legacy",
  });
  for (const group of ["county", "tax", "sales_history"])
    await h.invoke("HarvestFleet", "studio", "sharedPublishDone", {
      pubKey: `04021~${group}`,
    });

  // Drop disk below 10 GB after 5min: triggers GC sweep, pauses ONLY new acquisitions,
  // while continuing transforms, shared publishers, and mortgage publishers.
  h.sent.length = 0;
  availableBytes = 8 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");

  const gcStatus = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(gcStatus.diskPressure?.level, "critical");
  assert.ok(gcStatus.running);
  assert.equal(h.sent.filter((m) => m.to === "GarbageSweep").length, 1);

  // Acquisitions MUST be paused:
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 0);
  assert.equal(
    h.sent.filter(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-prepare",
    ).length,
    0,
  );
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 0);

  // Non-acquisition progress MUST continue:
  assert.equal(
    h.sent.filter(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-transform",
    ).length,
    1,
  );
  assert.equal(
    h.sent.filter(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-publish",
    ).length,
    1,
  );
  assert.equal(h.sent.filter((m) => m.to === "MortgagePublisher").length, 1);
  assert.equal(h.sent.filter((m) => m.to === "SharedPublisher").length, 3);

  const fleetStatus = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  assert.equal(fleetStatus.counties.pinal, "disk-pressure");
  assert.equal(fleetStatus.counties["duval-cli"], "disk-pressure");
  assert.equal(fleetStatus.counties["duval-legacy"], "disk-pressure");

  // While GarbageSweep has NOT yet completed (simulating a long GC), another reconcile
  // does NOT block, does NOT launch a second sweep, and stays paused at 20 GB (< 30 GB).
  h.sent.length = 0;
  availableBytes = 20 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(h.sent.filter((m) => m.to === "GarbageSweep").length, 0);
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 0);
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 0);

  // Disk reaches 30 GB (>= resumeWatermarkGB): next 5min reconcile resumes all acquisitions.
  h.sent.length = 0;
  availableBytes = 30 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    (
      await h.invoke<GarbageCollectorStatus>(
        "GarbageCollector",
        "studio",
        "status",
      )
    ).diskPressure?.level,
    "low",
  );
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 1);
  assert.equal(
    h.sent.filter(
      (m) => m.to === "MiningWorker" && m.key === "duval-cli-prepare",
    ).length,
    1,
  );
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 1);
});

test("HarvestFleet preserves in-progress shared and legacy acquisitions under sudden disk pressure and keeps assembly/transform moving", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "gc-wip-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const archiveRoot = join(dir, "archive");
  const workRoot = join(dir, "work");
  await mkdir(archiveRoot, { recursive: true });
  await mkdir(workRoot, { recursive: true });
  const listPath = join(dir, "pinal.csv");
  await writeFile(listPath, "parcel_id\nP-1\n");

  const sha256 = "a".repeat(64);
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: archiveRoot },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          ...pinalConfig(listPath),
        },
        duval: {
          enabled: true,
          owner: "studio",
          state: "FL",
          site: "acclaim",
          hosts: ["or.duvalclerk.com"],
          docTypes: ["MTG"],
          packagePath: "/tmp/duval.zip",
          sha256,
          backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
        },
      },
    }),
  );

  let availableBytes = 500 * DECIMAL_GB;
  const plan = pinalPlan(COMMIT_A);
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root: workRoot,
    gate: openGate,
    resolve: async () => ({
      version: "2.11.0-test",
      cli: async (args) => {
        if (args[0] === "prepare" && args[1] === "--plan")
          return { ok: true, report: toCliPlanReport(plan) };
        throw Error("Unexpected CLI call: " + args.join(" "));
      },
    }),
    diskProbe: async () => availableBytes,
    collectGarbage: async () => emptyGcResult({ deleted: 0, bytesDeleted: 0 }),
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  // Start both acquisitions while disk is healthy.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 1);
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 1);

  // Disk drops below 10 GB WHILE both workers are still busy (work in progress).
  h.sent.length = 0;
  availableBytes = 5 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const midStatus = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  // In-progress workers keep "running" status and are not cancelled or duplicated.
  assert.equal(midStatus.counties.pinal, "running");
  assert.equal(midStatus.counties.duval, "running");
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 0);
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 0);

  // Once in-progress workers finish and request `again: true`, fleet does NOT start new batches while paused.
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: true,
  });
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "duval",
    again: true,
  });
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pausedStatus = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  assert.equal(pausedStatus.counties.pinal, "disk-pressure");
  assert.equal(pausedStatus.counties.duval, "disk-pressure");
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 0);
  assert.equal(h.sent.filter((m) => m.to === "HarvestCounty").length, 0);

  // Records that were already fetched are still processed.
  markCountyMigrated(workRoot, "pinal", cfg);
  const db = runtime.countyDbs.get("04021");
  await seedRecords(archiveRoot, db, plan, ["P-1"]);
  await h.invoke("HarvestFleet", "studio", "feed");
  assert.deepEqual(
    h.sent.map((m) => m.to),
    ["RecordFeeder"],
  );
});

test(
  "real Restate dispatches pressure GC, reclaims a rotated log, and resumes admission at 30 GB",
  { skip: !process.env.RESTATE_SERVER, timeout: 30000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "restate-gc-"));
    const { port, ingress, admin } = await startRestate(
      t,
      process.env.RESTATE_SERVER!,
      root,
    );
    const config = join(root, "config.yaml");
    await writeFile(
      config,
      baseConfig({ storage: { provider: "filesystem", root }, counties: {} }),
    );
    const log = join(root, "logs", "xyz.elephant.miner.node.log.2.gz");
    await mkdir(dirname(log), { recursive: true });
    await writeFile(log, "old");
    await utimes(log, 1, 1);
    const app = await start({
      config,
      ingress,
      admin,
      interval: 200,
      port: port + 3,
      serviceOptions: {
        root,
        diskProbe: async () =>
          await stat(log).then(
            () => 9 * DECIMAL_GB,
            () => 30 * DECIMAL_GB,
          ),
      },
    });
    t.after(() => app.close());
    let status: GarbageCollectorStatus | undefined;
    for (let i = 0; i < 100; i++) {
      const response = await fetch(
        ingress + "/GarbageCollector/studio/status",
        { method: "POST" },
      );
      assert.ok(response.ok);
      status = (await response.json()) as GarbageCollectorStatus;
      if (status?.lastRun && status.diskPressure?.level === "low") break;
      await wait(100);
    }
    assert.equal(status?.lastRun?.reason, "pressure");
    assert.equal(status?.lastRun?.result?.deleted, 1, status?.lastRun?.error);
    assert.equal(status?.diskPressure?.minAvailableBytes, 30 * DECIMAL_GB);
    assert.equal(status?.diskPressure?.level, "low");
    await assert.rejects(stat(log), { code: "ENOENT" });
  },
);

test("GarbageCollector passes active counties to default-enabled collectGarbage so adopted legacy dirs are swept while configured legacy counties stay protected", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "gc-adopted-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const archiveRoot = join(dir, "archive");
  const workRoot = join(dir, "work");
  await mkdir(archiveRoot, { recursive: true });
  await mkdir(workRoot, { recursive: true });

  const sha = (s: string) => createHash("sha256").update(s).digest("hex");
  const put = async (p: string, body: string, mtimeMs: number) => {
    await mkdir(dirname(p), { recursive: true });
    await writeFile(p, body);
    const when = new Date(mtimeMs);
    await utimes(p, when, when);
  };
  const setTree = async (rootDir: string, mtimeMs: number) => {
    const when = new Date(mtimeMs);
    for (const entry of await readdir(rootDir, { withFileTypes: true })) {
      const full = join(rootDir, entry.name);
      if (entry.isDirectory()) await setTree(full, mtimeMs);
      else if (entry.isFile()) await utimes(full, when, when);
    }
    await utimes(rootDir, when, when);
  };

  // Start harness first to align old mtimes with harness clock (~2026-03-01T10:00Z).
  let activeCfg: Config = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: archiveRoot },
      counties: {
        duval: {
          enabled: true,
          owner: "studio",
          state: "FL",
          fips: "12031",
          hosts: ["clerk.duval.example"],
          dataGroups: ["Mortgage"],
        },
        orange: {
          enabled: true,
          owner: "studio",
          state: "FL",
          fips: "12095",
          site: "clerk-orange",
          hosts: ["clerk.orange.example"],
          backfill: { startFrom: "2026-01-01", through: "2025-01-01" },
          prepare: { source: "clerk.orange.example" },
        },
      },
    }),
  );

  const gc = garbageCollector({
    nodeId: "studio",
    archiveRoot,
    workRoot,
    load: async () => activeCfg,
    probe: async () => 500 * DECIMAL_GB,
  });
  const h = createRuntimeHarness([
    gc.collector as unknown as ServiceDef,
    gc.sweep as unknown as ServiceDef,
  ]);
  const oldMtime = Date.parse("2026-12-17T10:00:00Z");

  const seedAdopted = async (
    fips: string,
    entry: string,
    group: string,
    recName: string,
    body: string,
  ) => {
    const runsDir = join(workRoot, "publish-runs", entry, group);
    const prepDir = join(workRoot, "prepare", entry, group);
    const sharedDir = join(workRoot, "publish-shared", fips, group);
    await put(
      join(runsDir, "state.json"),
      JSON.stringify({ cids: [] }),
      oldMtime,
    );
    await put(join(runsDir, "validated", recName), body, oldMtime);
    await put(join(sharedDir, "legacy-validated", recName), body, oldMtime);
    const [run, file] = recName.split(/-(?=\d+\.zip$)/);
    await put(join(prepDir, run, "prepared", file), "raw", oldMtime);
    await setTree(runsDir, oldMtime);
    await setTree(prepDir, oldMtime);
    const cat = (await SharedPublisherCatalog.open(sharedDir, {
      createIfMissing: true,
    }))!;
    try {
      await cat.saveLegacyAdoption({
        adoption: {
          checked: true,
          adopted: {
            sourceWorkDir: runsDir,
            recordCount: 1,
            adoptedAt: oldMtime,
          },
        },
        legacyRecords: {
          [recName]: { sha256: sha(body), bytes: Buffer.byteLength(body) },
        },
      });
    } finally {
      await cat.close();
    }
    return { runsDir, prepDir, sharedDir };
  };

  const duval = await seedAdopted(
    "12031",
    "duval",
    "mortgage",
    "2026-01-01-0001.zip",
    "duval-zip",
  );
  const orange = await seedAdopted(
    "12095",
    "orange",
    "mortgage",
    "2026-01-01-0001.zip",
    "orange-zip",
  );

  // Arm schedule at 10:00Z, then advance to 11:00Z to trigger default-enabled GC sweep.
  const check = () =>
    h.invoke<boolean>(
      "GarbageCollector",
      "studio",
      "check",
      garbageCollectionConfig(activeCfg),
    );
  await check();
  h.advanceClock(60 * 60_000);
  await check();
  await drainSent(h);

  const status = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(status.lastRun?.error, undefined);
  assert.equal(status.lastRun?.result?.deleted, 2);

  // Migrated duval legacy dirs are cleaned up while shared catalog + legacy-validated stay intact.
  await assert.rejects(stat(duval.runsDir), { code: "ENOENT" });
  await assert.rejects(stat(duval.prepDir), { code: "ENOENT" });
  assert.ok(await stat(join(duval.sharedDir, "catalog.sqlite")));
  assert.ok(
    await stat(
      join(duval.sharedDir, "legacy-validated", "2026-01-01-0001.zip"),
    ),
  );

  // Active legacy orange dirs remain completely protected!
  assert.ok(await stat(join(orange.runsDir, "state.json")));
  assert.ok(
    await stat(join(orange.prepDir, "2026-01-01", "prepared", "0001.zip")),
  );

  // Mid-sweep flip of adoptedLegacyHours to null aborts deletion of newly eligible adopted dirs.
  const lee = await seedAdopted(
    "12071",
    "lee",
    "mortgage",
    "2026-01-01-0001.zip",
    "lee-zip",
  );
  let loads = 0;
  const gcReload = garbageCollector({
    nodeId: "studio",
    archiveRoot,
    workRoot,
    load: async () => {
      if (++loads >= 3) {
        return readConfig(
          JSON.stringify({
            nodeId: "studio",
            storage: { provider: "filesystem", root: archiveRoot },
            garbageCollection: { retention: { adoptedLegacyHours: null } },
            counties: {},
          }),
        );
      }
      return activeCfg;
    },
    probe: async () => 500 * DECIMAL_GB,
  });
  const h2 = createRuntimeHarness([
    gcReload.collector as unknown as ServiceDef,
    gcReload.sweep as unknown as ServiceDef,
  ]);
  await h2.invoke<boolean>(
    "GarbageCollector",
    "studio",
    "check",
    garbageCollectionConfig(activeCfg),
  );
  h2.advanceClock(60 * 60_000);
  await h2.invoke<boolean>(
    "GarbageCollector",
    "studio",
    "check",
    garbageCollectionConfig(activeCfg),
  );
  await drainSent(h2);
  assert.ok(await stat(join(lee.runsDir, "state.json")));
  assert.ok(
    await stat(join(lee.prepDir, "2026-01-01", "prepared", "0001.zip")),
  );
});
