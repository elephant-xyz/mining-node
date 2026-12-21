import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdir, mkdtemp, rm, writeFile, stat, utimes } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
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
import { services } from "../src/services.ts";
import { start } from "../src/main.ts";
import { setTimeout as wait } from "node:timers/promises";
import {
  COMMIT_A,
  startRestate,
  createRuntimeHarness,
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
    schedule: "0 * * * *",
    retention: {
      abandonedScratchHours: 24,
      temporaryFilesHours: 24,
      previousCarDays: 3,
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
        retention: { logsDays: 14, failedInputsDays: null },
        diskPressure: { lowWatermarkGB: 120, resumeWatermarkGB: 40 },
        limits: { batchSize: 250 },
      },
    }),
  );
  assert.deepEqual(garbageCollectionConfig(withPartial), {
    enabled: true,
    dryRun: true,
    schedule: "15 */2 * * *",
    retention: {
      abandonedScratchHours: 24,
      temporaryFilesHours: 24,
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
    { retention: { previousCarDays: 0 } },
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

test("validates optional shared county publish.carBaseline and rejects invalid entries or legacy usage", () => {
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

  const valid = readConfig(
    sharedCounty({
      enabled: true,
      carBaseline: {
        identity: {
          county: ["parcel_id", "parcel_2026_key"],
          sales_history: ["parcel_id", "sale_date"],
        },
        gateway: "https://ipfs.example.org/ipfs",
      },
    }),
  );
  assert.deepEqual(valid.counties.pinal.publish?.carBaseline, {
    identity: {
      county: ["parcel_id", "parcel_2026_key"],
      sales_history: ["parcel_id", "sale_date"],
    },
    gateway: "https://ipfs.example.org/ipfs",
  });

  // Gateway is optional; existing shared publish without carBaseline stays clean.
  const withoutGateway = readConfig(
    sharedCounty({
      carBaseline: { identity: { county: ["parcel_id"] } },
    }),
  );
  assert.equal(
    withoutGateway.counties.pinal.publish?.carBaseline?.gateway,
    undefined,
  );

  const invalidBaselines: unknown[] = [
    { identity: {} },
    { identity: { County: ["parcel_id"] } },
    { identity: { "sales-history": ["parcel_id"] } },
    { identity: { "sales history": ["parcel_id"] } },
    { identity: { _county: ["parcel_id"] } },
    { identity: { unknown_group: ["parcel_id"] } },
    { identity: { county: [] } },
    { identity: { county: [""] } },
    { identity: { county: ["parcel_id", "parcel_id"] } },
    { identity: { county: ["parcel.id"] } },
    { identity: { county: ["parcel-id"] } },
    { identity: { county: ["../parcel"] } },
    { identity: { county: ["parcel_id"] }, gateway: "http://ipfs.example.org" },
    {
      identity: { county: ["parcel_id"] },
      gateway: "https://user:pass@ipfs.example.org",
    },
    {
      identity: { county: ["parcel_id"] },
      gateway: "https://ipfs.example.org/ipfs?token=1",
    },
    {
      identity: { county: ["parcel_id"] },
      gateway: "https://ipfs.example.org/ipfs#frag",
    },
    { identity: { county: ["parcel_id"] }, extra: true },
  ];
  for (const carBaseline of invalidBaselines)
    assert.throws(
      () => readConfig(sharedCounty({ carBaseline })),
      `Expected invalid carBaseline to throw: ${JSON.stringify(carBaseline)}`,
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
                carBaseline: { identity: { mortgage: ["doc_id"] } },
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
  const calls: {
    root: string;
    config: GarbageCollectionConfig;
    now: number;
  }[] = [];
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
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 0);
  const armed = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(armed.enabled, true);
  assert.equal(armed.acquisitionsPaused, false);
  assert.equal(armed.lastRun, undefined);

  // 30 minutes later (10:30:00Z): still before 11:00:00Z UTC hourly slot.
  h.advanceClock(30 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 0);

  // At 11:00:00Z: fires exactly once for the 11:00 slot.
  h.advanceClock(30 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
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

  // Repeated checks inside the same hour do not re-trigger (no runaway loop).
  h.advanceClock(5 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
  h.advanceClock(5 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 0);

  // Hot-reload dryRun: true -> next hourly slot reports eligible bytes with 0 deletions.
  activeCfg = readConfig(baseConfig({ garbageCollection: { dryRun: true } }));
  h.advanceClock(50 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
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
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 0);
  assert.equal(calls.length, 2);
  const disabledStatus = await h.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(disabledStatus.enabled, false);
  assert.equal(disabledStatus.acquisitionsPaused, false);
});

test("GarbageCollector checks disk every 5min, triggers immediate GC below 100 GB, pauses below 10 GB across restarts until >= 30 GB", async () => {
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

  // First check probes both archive and work (2 probe calls).
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(probeCalls, 2);
  assert.equal(h.sent.length, 0);

  // Within 5 minutes (4m59s), does not re-probe disk.
  h.advanceClock(4 * 60_000 + 59_000);
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(probeCalls, 2);

  // At 5 minutes, work drops to 80 GB (< 100 GB): triggers immediate GC, does not pause.
  workFree = 80 * DECIMAL_GB;
  h.advanceClock(1_000);
  const lowAdmission = await h.invoke<{ acquisitionsPaused: boolean }>(
    "GarbageCollector",
    "studio",
    "check",
  );
  assert.equal(probeCalls, 4);
  assert.equal(lowAdmission.acquisitionsPaused, false);
  assert.equal(h.sent.length, 1);
  await drainSent(h);
  assert.equal(collectCalls, 1);

  // Repeated checks before the next 5min interval do not trigger a runaway pressure GC loop.
  h.advanceClock(60_000);
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 0);

  // Next 5min check: archive drops to 8 GB (< 10 GB) -> pauses acquisitions + triggers GC.
  archiveFree = 8 * DECIMAL_GB;
  h.advanceClock(4 * 60_000);
  const critAdmission = await h.invoke<{ acquisitionsPaused: boolean }>(
    "GarbageCollector",
    "studio",
    "check",
  );
  assert.equal(critAdmission.acquisitionsPaused, true);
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
  hRestarted.advanceClock(15 * 60_000);

  const afterRestart = await hRestarted.invoke<{ acquisitionsPaused: boolean }>(
    "GarbageCollector",
    "studio",
    "check",
  );
  assert.equal(afterRestart.acquisitionsPaused, true);
  assert.equal(hRestarted.sent.length, 1);

  // GC frees 10 GB -> both volumes reach 30 GB (>= resumeWatermarkGB) -> pause clears after completion.
  deleteBytes = 10 * DECIMAL_GB;
  await drainSent(hRestarted);
  const resumed = await hRestarted.invoke<GarbageCollectorStatus>(
    "GarbageCollector",
    "studio",
    "status",
  );
  assert.equal(resumed.acquisitionsPaused, false);
  assert.equal(resumed.diskPressure?.level, "low");

  // Hot-reloading diskPressure.enabled: false immediately clears pause even when disk is critical.
  archiveFree = 5 * DECIMAL_GB;
  hRestarted.advanceClock(5 * 60_000);
  await hRestarted.invoke("GarbageCollector", "studio", "check");
  assert.equal(
    (
      await hRestarted.invoke<GarbageCollectorStatus>(
        "GarbageCollector",
        "studio",
        "status",
      )
    ).acquisitionsPaused,
    true,
  );
  activeCfg = readConfig(
    baseConfig({ garbageCollection: { diskPressure: { enabled: false } } }),
  );
  const unpaused = await hRestarted.invoke<{ acquisitionsPaused: boolean }>(
    "GarbageCollector",
    "studio",
    "check",
  );
  assert.equal(unpaused.acquisitionsPaused, false);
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

  // First check dispatches one sweep (not yet executed, simulating an in-flight long GC).
  await h.invoke("GarbageCollector", "studio", "check");
  assert.equal(h.sent.length, 1);
  const firstSweep = h.sent.shift()!;

  // While first sweep is still running, disk drops to critical (< 10 GB) 5 minutes later:
  // check() completes immediately without waiting for sweep, updates pause state, and does NOT launch a second sweep.
  freeBytes = 5 * DECIMAL_GB;
  h.advanceClock(5 * 60_000);
  const midSweepAdmission = await h.invoke<{ acquisitionsPaused: boolean }>(
    "GarbageCollector",
    "studio",
    "check",
  );
  assert.equal(midSweepAdmission.acquisitionsPaused, true);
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

  // First sweep fails -> error recorded and running lock released so next interval can retry.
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
  h.advanceClock(5 * 60_000);
  await h.invoke("GarbageCollector", "studio", "check");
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
  assert.equal(gcStatus.acquisitionsPaused, true);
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
    ).acquisitionsPaused,
    false,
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

  // Record ready transform work through DatasetTracker's public API and confirm HarvestFleet
  // still dispatches TransformWorker while source acquisitions remain paused.
  await h.invoke(
    "DatasetTracker",
    `04021~parcel_detail~${COMMIT_A}`,
    "recordPassThrough",
    {
      meta: {
        county: {
          state: "AZ",
          county: "Pinal",
          scriptCounty: "pinal",
          fips: "04021",
        },
        datasetId: "parcel_detail",
        configCommit: COMMIT_A,
        sources: ["assessor"],
        transforms: [
          { transformId: "county", publicationGroup: "County" },
          { transformId: "tax", publicationGroup: "Tax" },
          { transformId: "sales_history", publicationGroup: "Sales History" },
        ],
      },
      archiveId: "arc-1",
    },
  );
  h.advanceClock(60_000);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(h.sent.filter((m) => m.to === "SourceWorker").length, 0);
  assert.equal(h.sent.filter((m) => m.to === "TransformWorker").length, 3);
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
      if (status?.lastRun) break;
      await wait(100);
    }
    assert.equal(status?.lastRun?.reason, "pressure");
    assert.equal(status?.lastRun?.result?.deleted, 1, status?.lastRun?.error);
    assert.equal(status?.diskPressure?.minAvailableGB, 30);
    assert.equal(status?.acquisitionsPaused, false);
    await assert.rejects(stat(log), { code: "ENOENT" });
  },
);
