import assert from "node:assert/strict";
import { runningVersion } from "../src/updates.ts";
import { mkdtempSync } from "node:fs";
import {
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { eq } from "drizzle-orm";
import { after, test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import {
  isSharedInputCounty,
  checkConfig,
  readConfig,
  readYaml,
  resolveSourceConfig,
  type Config,
} from "../src/config.ts";
import { countyDbs, openCountyDb } from "../src/county-db.ts";
import {
  datasets,
  publications,
  records,
  sources,
  steps,
  county,
} from "../src/county-schema.ts";
import type { SourceWorkerStatus } from "../src/source-worker.ts";
import {
  HEARTBEAT_URL,
  heartbeats,
  V2_FIELDS,
  type Heartbeat,
  type Status,
} from "../src/heartbeat.ts";
import {
  planFingerprint,
  type CountyPlan,
  type PinnedCountyPlan,
} from "../src/county-plan.ts";
import {
  datasetTrackerKey,
  normalizeTransformCounts,
  transformConsumerId,
  type DatasetTrackerStatus,
  type TransformCounts,
} from "../src/input-state.ts";
import { countyCommand } from "../src/county-cli.ts";
import { start } from "../src/main.ts";
import type { AtlasClient, Cli, CountyPage } from "../src/mortgage-publish.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  transformWorkerKey,
  type AssemblyJobState,
  type TransformReprocessResult,
  type TransformWorkerStatus,
} from "../src/dataset-dispatch.ts";
import {
  moveRowsNext,
  appliedSettings,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  fakeAtlas,
  fakePublishCli,
  fakeTransformOutcomeReport,
  fakeTransformReport,
  handleFakeFetch,
  HOURLY_LIVE,
  markMigrated,
  openGate,
  PINAL,
  pinalCountyCfg,
  pinalPlan,
  pinalPlanReport,
  reprocessReq,
  seedValidatedOutput,
  setupSharedNode,
  startRestate,
  tmpRoot,
  writeOwner,
} from "./shared-input-harness.ts";

const IDLE_SITE = { leases: {}, next: 0, day: 1, count: 1 };

function countStage(stage: NonNullable<Heartbeat["stages"]>["transform"]) {
  assert.equal(stage?.progress_type, "COUNT");
  return stage;
}

const count = (status: Status, expected_count: number, done_count: number) => ({
  status,
  progress_type: "COUNT" as const,
  expected_count,
  done_count,
});

const ingressPoster =
  (ingress: string) =>
  async <T>(path: string, body?: unknown): Promise<T | null> => {
    const res = await fetch(ingress + path, {
      method: "POST",
      ...(body !== undefined && {
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      }),
    });
    assert.equal(
      res.ok,
      true,
      `Expected HTTP 200 on ${path}, got ${res.status}`,
    );
    return (await res.json()) as T | null;
  };

function fakeHbSink() {
  const sent: { raw: string; beat: Heartbeat }[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url === HEARTBEAT_URL) {
      const raw = String(init.body);
      sent.push({ raw, beat: JSON.parse(raw).input as Heartbeat });
      return Response.json({});
    }
    return fetch(url, init);
  }) as typeof fetch;
  return { sent, send };
}

function makeSharedConfig(counties: Record<string, unknown>): Config {
  return readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test-shared-hb" },
      heartbeat: { ipAddress: "203.0.113.7" },
      counties,
    }),
  );
}

const OLD_STORES = /^\/(DatasetTracker|DatasetAssembler|TransformWorker)\//;

/** A county database holding what the old stores' statuses describe. */
function databaseWith(
  root: string,
  plan: CountyPlan,
  status: (path: string) => unknown,
) {
  const db = openCountyDb(root, plan.fips);
  db.delete(steps).run();
  db.delete(datasets).run();
  for (const sourceId of Object.keys(plan.sources)) {
    const progress = status("/saved/" + sourceId) as SourceWorkerStatus | null;
    if (progress)
      db.insert(sources)
        .values({ sourceId, configCommit: plan.configCommit, progress })
        .run();
  }
  const addSteps = db.$client.prepare(`
    WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
    INSERT INTO steps (archive_id, config_commit, consumer_id, kind, dataset_id, status, attempts, next_retry_at, updated_at)
    SELECT ? || i, ?, ?, 'transform', ?, ?, 1, ?, 0 FROM n`);
  for (const [datasetId, dataset] of Object.entries(plan.datasets)) {
    const key = `${datasetTrackerKey(plan.fips, datasetId, plan.configCommit)}/status`;
    const tracker = status("/DatasetTracker/" + key) as
      | DatasetTrackerStatus
      | null
      | undefined;
    for (const [id, counts] of Object.entries(
      tracker?.counts.transforms ?? {},
    )) {
      const worker = status(
        `/TransformWorker/${transformWorkerKey(plan.fips, datasetId, id, plan.configCommit)}/status`,
      ) as TransformWorkerStatus | null | undefined;
      for (const [state, n] of Object.entries(counts))
        if (n)
          addSteps.run(
            n,
            `${id}-${state}-`,
            plan.configCommit,
            transformConsumerId(datasetId, id),
            datasetId,
            state,
            state === "failed" ? (worker?.nextRetryAt ?? null) : null,
          );
    }
    if (dataset.assemble && tracker)
      db.insert(datasets)
        .values({
          datasetId,
          configCommit: plan.configCommit,
          sources: dataset.sources,
          transforms: tracker.meta.transforms,
          completedSources: tracker.assemblyReady
            ? Object.fromEntries(dataset.sources.map((id) => [id, 1]))
            : {},
          status: tracker.assembly?.status,
          job: status("/DatasetAssembler/" + key) as AssemblyJobState | null,
        })
        .run();
  }
  return db;
}

const databases = mkdtempSync(join(tmpdir(), "shared-hb-dbs-"));
after(() => rm(databases, { recursive: true, force: true }));

/**
 * Answers the heartbeat's status calls. Tests describe a county's records the
 * way the old stores reported them; a migrated county gets the same numbers
 * from its database.
 */
function fakeIngress(
  resolve: (path: string, init: RequestInit) => unknown,
  onBeat?: (
    beat: Heartbeat,
    init: RequestInit,
  ) => Response | Promise<Response> | void,
  migrated = true,
) {
  const root = mkdtempSync(join(databases, "node-"));
  const plans = new Map<string, CountyPlan>();
  const countyDbs = {
    migrated: () => migrated,
    get: (fips: string) =>
      databaseWith(root, plans.get(fips)!, (path) => resolve(path, {})),
  };
  const paths: string[] = [];
  const sent: {
    headers: Record<string, string>;
    raw: string;
    beat: Heartbeat;
    // The beat with its heartbeat v2 fields, which `beat` leaves out.
    full: Heartbeat;
  }[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const path = new URL(url).pathname;
      paths.push(path);
      const value = resolve(path, init);
      if (path.endsWith("/pinnedPlan") && value) {
        const { plan } = value as PinnedCountyPlan;
        plans.set(plan.fips, plan);
      }
      return value === undefined
        ? new Response("not found", { status: 404 })
        : Response.json(value);
    }
    const raw = String(init.body);
    const full = JSON.parse(raw).input as Heartbeat;
    const beat = { ...full };
    for (const f of V2_FIELDS) delete beat[f];
    sent.push({
      headers: init.headers as Record<string, string>,
      raw,
      beat,
      full,
    });
    return (await onBeat?.(beat, init)) ?? Response.json({});
  }) as typeof fetch;
  return { send, paths, sent, countyDbs };
}

function pubStatus(
  group: string,
  groupKey: string,
  slots: number,
  overrides: Partial<SharedPublisherStatus> = {},
): SharedPublisherStatus {
  const commit = overrides.activePin ?? COMMIT_A;
  return {
    publicationGroup: group,
    groupKey,
    stage: "published",
    activePin: commit,
    pinCursor: slots,
    counts: {
      ingestedWorks: slots,
      activeSlots: slots,
      publishedSlots: 0,
      pendingSlots: slots,
      uploadedSlots: slots,
      legacyRecords: 0,
    },
    mined: {
      records: slots,
      published: slots,
      pinCursor: overrides.pinCursor ?? slots,
    },
    pending: {
      pr: `https://github.com/elephant-xyz/atlas/pull/1`,
      cid: `bafy-${groupKey}`,
      snapshotHash: `hash-${groupKey}`,
      configCommit: commit,
      slotCount: slots,
      changedCount: slots,
      proposedAt: Date.now(),
    },
    lastBuild: {
      snapshotHash: `hash-${groupKey}`,
      cid: `bafy-${groupKey}`,
      slots,
      at: Date.now(),
      configCommit: commit,
      pinCursor: overrides.pinCursor ?? slots,
    },
    ...overrides,
  };
}

function trackerFor(
  plan: CountyPlan,
  datasetId: string,
  readyRecords: number,
  transforms: Record<
    string,
    Partial<DatasetTrackerStatus["counts"]["transforms"][string]>
  >,
  extra: Partial<DatasetTrackerStatus> = {},
): DatasetTrackerStatus {
  const ds = plan.datasets[datasetId];
  const normalizedTransforms = Object.fromEntries(
    Object.entries(transforms).map(([id, tc]) => [
      id,
      normalizeTransformCounts(tc),
    ]),
  );
  return {
    meta: {
      county: {
        state: plan.state,
        county: plan.county.toLowerCase(),
        scriptCounty: plan.scriptCounty,
        fips: plan.fips,
      },
      datasetId,
      configCommit: plan.configCommit,
      sources: ds.sources,
      ...(ds.assemble && { assemble: ds.assemble }),
      transforms: Object.entries(plan.publications).flatMap(([group, tids]) =>
        tids
          .filter((tid) => plan.transforms[tid].dataset === datasetId)
          .map((transformId) => ({ transformId, publicationGroup: group })),
      ),
    },
    counts: { readyRecords, transforms: normalizedTransforms },
    assemblyReady: false,
    missingSources: [],
    ...extra,
  };
}

test("shared-mode Pinal sends one beat per publication group, reuses shared status, and isolates a failed Tax sibling", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: {
          list: "/tmp/pinal-parcels.csv",
          pacing: { minGapMs: 1500, concurrency: 1 },
        },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const c = cfg.counties.pinal;
  assert.ok(c.dataGroups);
  const plan = pinalPlan(COMMIT_A);
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("pinal", c),
  };
  const tracker = trackerFor(plan, "parcel_detail", 10, {
    county: { ready: 0, running: 0, failed: 0, completed: 10 },
    tax: { ready: 0, running: 0, failed: 2, completed: 8 },
    sales_history: { ready: 0, running: 0, failed: 0, completed: 10 },
  });

  const ingress = fakeIngress((path, init) => {
    if (path === "/HarvestFleet/studio/status")
      return { counties: { pinal: "assigned" } };
    if (path === "/HarvestFleet/studio/pinnedPlan") {
      assert.equal(JSON.parse(String(init.body)), "pinal");
      return pinned;
    }
    if (path === "/SourceWorker/pinal~assessor/status")
      return {
        sourceId: "assessor",
        mode: "direct",
        configCommit: COMMIT_A,
        expected: 10,
        prepared: 10,
        listDone: true,
      };
    if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
    if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
      return tracker;
    if (path === `/TransformWorker/04021~parcel_detail~tax~${COMMIT_A}/status`)
      return {
        pendingRetries: 2,
        nextRetryAt: Date.now() + 60000,
        lastError: "transform failed: tax parse error",
      };
    if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
    if (path === "/SharedPublisher/04021~county/status")
      return pubStatus("County", "county", 10);
    if (path === "/SharedPublisher/04021~tax/status")
      return pubStatus("Tax", "tax", 8);
    if (path === "/SharedPublisher/04021~sales_history/status")
      return pubStatus("Sales History", "sales_history", 10);
    return undefined;
  });

  const res = await heartbeats(
    "http://ingress",
    async () => cfg,
    ingress.countyDbs,
    ingress.send,
  )();
  assert.equal(res.length, 3);
  for (const item of ingress.sent) {
    assert.equal("x-api-key" in item.headers, false);
  }

  const byGroup = new Map(ingress.sent.map((s) => [s.beat.data_group, s.beat]));
  assert.deepEqual(byGroup.get("county"), {
    ip_address: "203.0.113.7",
    data_group: "county",
    source: "https://assessor.pinal.example.org/?fips=04021",
    county: "04021",
    status: "COMPLETED",
    node_version: runningVersion,
    stages: {
      prepare: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
      transform: count("COMPLETED", 10, 10),
      upload: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
      publish: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
    },
  });
  assert.deepEqual(byGroup.get("sales_history"), {
    ...byGroup.get("county")!,
    data_group: "sales_history",
  });
  assert.deepEqual(byGroup.get("tax"), {
    ip_address: "203.0.113.7",
    data_group: "tax",
    source: "https://assessor.pinal.example.org/?fips=04021",
    county: "04021",
    status: "BLOCKED",
    node_version: runningVersion,
    issue: "TRANSFORM_FAILED",
    issue_detail: "Failed transform records are waiting to retry",
    stages: {
      prepare: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
      transform: count("BLOCKED", 10, 8),
      upload: {
        status: "RUNNING",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 8,
      },
      publish: {
        status: "RUNNING",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 8,
      },
    },
  });

  // Heartbeat v2: the counts, pace and publication beside the stages.
  const full = new Map(ingress.sent.map((s) => [s.full.data_group, s.full]));
  const county = full.get("county")!;
  assert.equal(county.node_id, "studio");
  assert.equal(county.skipped_count, 0);
  assert.equal(county.rejected_count, 0);
  assert.equal(county.waiting_count, 0);
  assert.equal(county.retrying_count, 0);
  assert.equal(county.active_count, 0);
  assert.equal(county.upstream_count, 0);
  assert.equal(county.failed_dates_count, 0);
  assert.equal(county.concurrency, 1);
  assert.equal(county.publish_phase, "REVIEW");
  assert.equal(county.publish_dry_run, false);
  assert.equal(
    county.publish_pr_url,
    "https://github.com/elephant-xyz/atlas/pull/1",
  );
  assert.equal(county.publish_pr_number, 1);
  // A first beat has no earlier count to work out a pace from.
  assert.equal(county.per_minute, undefined);
  assert.equal(county.issue_severity, undefined);
  const tax = full.get("tax")!;
  assert.equal(tax.retrying_count, 2);
  assert.equal(tax.issue_severity, "STOP");
  assert.equal(tax.issue_count, 2);
  assert.ok(Date.parse(tax.issue_since!) <= Date.now());

  // Shared objects were read once and reused across all three publication groups.
  assert.equal(
    ingress.paths.filter((p) => p === "/SourceWorker/pinal~assessor/status")
      .length,
    1,
  );
  assert.equal(
    ingress.paths.filter((p) => p === "/SitePacer/pinal~assessor/status")
      .length,
    1,
  );
  assert.deepEqual(
    ingress.paths.filter((p) => OLD_STORES.test(p)),
    [],
  );
});

test("single publication for two Sacramento permit feeds aggregates dates and distinct counts, handles deduplicated slots, keeps recurring schedules active, and honors ProviderPacer cooldowns", async () => {
  const cfg = makeSharedConfig({
    sacramento: {
      enabled: true,
      owner: "studio",
      state: "CA",
      hosts: ["services1.arcgis.com", "services5.arcgis.com"],
      dataGroups: ["Property Improvement"],
      sources: {
        permits_services1: {
          hosts: ["services1.arcgis.com"],
          backfill: {
            pass: "initial",
            startFrom: "2026-12-01",
            through: "2026-01-01",
          },
          recent: {
            timeZone: "America/Los_Angeles",
            runAt: "02:00",
            lookbackDays: 7,
          },
          pacing: {
            minGapMs: 1500,
            concurrency: 1,
            group: { name: "arcgis", minGapMs: 2000 },
          },
        },
        permits_services5: {
          hosts: ["services5.arcgis.com"],
          backfill: {
            pass: "initial",
            startFrom: "2026-12-01",
            through: "2025-06-01",
          },
          recent: {
            timeZone: "America/Los_Angeles",
            runAt: "02:00",
            lookbackDays: 7,
          },
          pacing: {
            minGapMs: 1500,
            concurrency: 1,
            group: { name: "arcgis", minGapMs: 2000 },
          },
        },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const c = cfg.counties.sacramento;
  assert.ok(c.dataGroups);
  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: { mode: "list", host: "services1.arcgis.com" },
      permits_services5: { mode: "list", host: "services5.arcgis.com" },
    },
    datasets: {
      permits_services1: { sources: ["permits_services1"] },
      permits_services5: { sources: ["permits_services5"] },
    },
    transforms: {
      permits_services1: { dataset: "permits_services1" },
      permits_services5: { dataset: "permits_services5" },
    },
    publications: {
      "Property Improvement": ["permits_services1", "permits_services5"],
    },
  };
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("sacramento", c),
  };

  let sw1: Record<string, unknown> = {
    sourceId: "permits_services1",
    mode: "list",
    configCommit: COMMIT_A,
    pass: "initial",
    cursor: "2026-03-15",
    prepared: 30,
  };
  let sw5: Record<string, unknown> = {
    sourceId: "permits_services5",
    mode: "list",
    configCommit: COMMIT_A,
    pass: "initial",
    cursor: "2026-08-01",
    prepared: 20,
  };
  let completed5 = 15;
  let ready5 = 5;
  let pub = pubStatus("Property Improvement", "property_improvement", 40);
  let providerNext = 0;
  let fleetState = "assigned";

  const runOnce = async () => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status")
        return { counties: { sacramento: fleetState } };
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/sacramento~permits_services1/status")
        return sw1;
      if (path === "/SourceWorker/sacramento~permits_services5/status")
        return sw5;
      if (path.startsWith("/SitePacer/")) return IDLE_SITE;
      if (path === "/ProviderPacer/arcgis/status") return providerNext;
      if (path === `/DatasetTracker/06067~permits_services1~${COMMIT_A}/status`)
        return trackerFor(plan, "permits_services1", 30, {
          permits_services1: { ready: 0, running: 0, failed: 0, completed: 30 },
        });
      if (path === `/DatasetTracker/06067~permits_services5~${COMMIT_A}/status`)
        return trackerFor(plan, "permits_services5", 20, {
          permits_services5: {
            ready: ready5,
            running: 0,
            failed: 0,
            completed: completed5,
          },
        });
      if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
      if (path === "/SharedPublisher/06067~property_improvement/status")
        return pub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.equal(ingress.sent.length, 1);
    assert.equal(
      ingress.paths.filter((p) => p === "/ProviderPacer/arcgis/status").length,
      1,
    );
    return ingress.sent[0].beat;
  };

  // 1. Mid-backfill: lagging done_date (2026-08-01), earliest target_date (2025-06-01), summed counts.
  assert.deepEqual(await runOnce(), {
    ip_address: "203.0.113.7",
    data_group: "property_improvement",
    source: "https://services1.arcgis.com/?fips=06067",
    county: "06067",
    status: "RUNNING",
    node_version: runningVersion,
    stages: {
      prepare: {
        status: "RUNNING",
        progress_type: "DATE",
        target_date: "2025-06-01T00:00:00Z",
        done_date: "2026-08-01T00:00:00Z",
      },
      transform: count("RUNNING", 50, 45),
      upload: {
        status: "RUNNING",
        progress_type: "COUNT",
        expected_count: 45,
        done_count: 40,
      },
      publish: {
        status: "RUNNING",
        progress_type: "COUNT",
        expected_count: 45,
        done_count: 40,
      },
    },
  });

  // 2. Both backfills finished, 50 works deduplicated to 48 canonical slots, recurring recent keeps overall RUNNING.
  sw1 = { ...sw1, cursor: "2025-12-31", lastRecent: "2026-12-19" };
  sw5 = { ...sw5, cursor: "2025-05-31", lastRecent: "2026-12-19" };
  completed5 = 20;
  ready5 = 0;
  pub = pubStatus("Property Improvement", "property_improvement", 48, {
    pinCursor: 50,
    counts: {
      ingestedWorks: 50,
      activeSlots: 48,
      publishedSlots: 0,
      pendingSlots: 48,
      uploadedSlots: 48,
      legacyRecords: 0,
    },
  });
  const steady = await runOnce();
  assert.equal(steady.status, "RUNNING");
  assert.deepEqual(steady.stages?.prepare, {
    status: "COMPLETED",
    progress_type: "DATE",
    target_date: "2025-06-01T00:00:00Z",
    done_date: "2025-06-01T00:00:00Z",
  });
  assert.equal(steady.stages?.transform?.status, "COMPLETED");
  assert.equal(steady.stages?.upload?.status, "COMPLETED");
  assert.equal(steady.stages?.publish?.status, "COMPLETED");
  assert.equal(countStage(steady.stages?.publish).expected_count, 48);

  fleetState = "disk-pressure";
  const paused = await runOnce();
  assert.equal(paused.status, "BLOCKED");
  assert.equal(paused.stages?.prepare?.status, "BLOCKED");
  assert.equal(paused.stages?.transform?.status, "COMPLETED");
  fleetState = "assigned";

  // 3. ProviderPacer cooldown blocks prepare and overall status.
  providerNext = Date.now() + 120000;
  const cooled = await runOnce();
  assert.equal(cooled.status, "BLOCKED");
  assert.equal(cooled.stages?.prepare?.status, "BLOCKED");
});

test("bulk assembly prevents false completion while delayed or failing, scales to assembled record counts, and isolates unrelated groups", async () => {
  const cfg = makeSharedConfig({
    hillsborough: {
      enabled: true,
      owner: "studio",
      state: "FL",
      hosts: ["services.arcgis.com", "downloads.hcpafl.org"],
      dataGroups: ["County"],
      sources: {
        hcpa_parcels: { hosts: ["services.arcgis.com"] },
        hcpa_owners: { hosts: ["services.arcgis.com"] },
        hcpa_exemptions: { hosts: ["services.arcgis.com"] },
        hcpa_sales: { hosts: ["downloads.hcpafl.org"] },
      },
      assembly: {
        parcels: { params: { tax_year: 2026 }, timeoutMs: 3600000 },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const c = cfg.counties.hillsborough;
  assert.ok(c.dataGroups);
  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County"],
    sources: {
      hcpa_parcels: { mode: "bulk", host: "services.arcgis.com" },
      hcpa_owners: { mode: "bulk", host: "services.arcgis.com" },
      hcpa_exemptions: { mode: "bulk", host: "services.arcgis.com" },
      hcpa_sales: { mode: "bulk", host: "downloads.hcpafl.org" },
    },
    datasets: {
      parcels: {
        sources: [
          "hcpa_parcels",
          "hcpa_owners",
          "hcpa_exemptions",
          "hcpa_sales",
        ],
        assemble: "by_parcel",
      },
    },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  };
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("hillsborough", c),
  };

  let tracker = trackerFor(
    plan,
    "parcels",
    0,
    { county: { ready: 0, running: 0, failed: 0, completed: 0 } },
    {
      assembly: {
        assembler: "by_parcel",
        status: "ready",
        attempts: 0,
        updatedAt: Date.now(),
      },
      assemblyReady: true,
    },
  );
  let asmJob: Record<string, unknown> | null = null;
  let pub: SharedPublisherStatus | null = null;

  const runOnce = async () => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status")
        return { counties: { hillsborough: "assigned" } };
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path.startsWith("/SourceWorker/hillsborough~"))
        return {
          sourceId: path.split("~")[1].split("/")[0],
          mode: "bulk",
          configCommit: COMMIT_A,
          expected: 1,
          prepared: 1,
          bulkDone: true,
        };
      if (path.startsWith("/SitePacer/")) return IDLE_SITE;
      if (path === `/DatasetTracker/12057~parcels~${COMMIT_A}/status`)
        return tracker;
      if (path === `/DatasetAssembler/12057~parcels~${COMMIT_A}/status`)
        return asmJob;
      if (path === `/TransformWorker/12057~parcels~county~${COMMIT_A}/status`)
        return { pendingRetries: 0 };
      if (path === "/SharedPublisher/12057~county/status") return pub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.equal(ingress.sent.length, 1);
    return ingress.sent[0].beat;
  };

  // 1. All 4 bulk ZIPs downloaded, assembly ready but delayed -> NO false completion!
  const delayed = await runOnce();
  assert.equal(delayed.status, "RUNNING");
  assert.deepEqual(delayed.stages?.prepare, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 4,
    done_count: 4,
  });
  assert.equal(delayed.stages?.transform?.status, "RUNNING");
  assert.equal(delayed.stages?.upload?.status, "RUNNING");
  assert.equal(delayed.stages?.publish?.status, "RUNNING");

  // 2. Assembly failed and parked in backoff -> BLOCKED.
  tracker = {
    ...tracker,
    assembly: {
      assembler: "by_parcel",
      status: "failed",
      attempts: 1,
      lastError: "assemble failed: missing DBF",
      updatedAt: Date.now(),
    },
  };
  asmJob = {
    attempts: 1,
    phase: "assemble",
    blockedUntil: Date.now() + 60000,
    lastError: "assemble failed: missing DBF",
  };
  const failedAsm = await runOnce();
  assert.equal(failedAsm.status, "BLOCKED");
  assert.equal(failedAsm.stages?.prepare?.status, "BLOCKED");

  // 2b. The backoff ended and the rebuild is under way: its old error no longer blocks.
  tracker = {
    ...tracker,
    assembly: { ...tracker.assembly!, status: "running" },
  };
  asmJob = { ...asmJob, blockedUntil: Date.now() - 1 };
  const rebuilding = await runOnce();
  assert.equal(rebuilding.status, "RUNNING");
  assert.equal(rebuilding.stages?.prepare?.status, "RUNNING");

  // 3. Assembly finished producing 500 records from 4 bulk ZIPs; 200 transformed so far.
  tracker = {
    ...tracker,
    counts: {
      readyRecords: 500,
      transforms: {
        county: {
          ready: 300,
          running: 0,
          failed: 0,
          completed: 200,
          skipped: 0,
          rejected: 0,
          blocked: 0,
        },
      },
    },
    assembly: {
      assembler: "by_parcel",
      status: "completed",
      attempts: 2,
      updatedAt: Date.now(),
      completedAt: Date.now(),
    },
  };
  asmJob = {
    attempts: 2,
    phase: "done",
    declaredCount: 500,
    committedRecords: 500,
  };
  const midTransform = await runOnce();
  assert.equal(midTransform.status, "RUNNING");
  assert.deepEqual(midTransform.stages?.prepare, {
    status: "COMPLETED",
    progress_type: "COUNT",
    expected_count: 4,
    done_count: 4,
  });
  assert.deepEqual(midTransform.stages?.transform, count("RUNNING", 500, 200));
  assert.equal(countStage(midTransform.stages?.publish).expected_count, 500);
  assert.equal(countStage(midTransform.stages?.publish).done_count, 0);

  // 4. All 500 transformed and live published -> COMPLETED.
  tracker = {
    ...tracker,
    counts: {
      readyRecords: 500,
      transforms: {
        county: {
          ready: 0,
          running: 0,
          failed: 0,
          completed: 500,
          skipped: 0,
          rejected: 0,
          blocked: 0,
        },
      },
    },
  };
  pub = pubStatus("County", "county", 500);
  const done = await runOnce();
  assert.equal(done.status, "COMPLETED");
  assert.equal(countStage(done.stages?.transform).expected_count, 500);
  assert.equal(countStage(done.stages?.transform).done_count, 500);
  assert.equal(done.stages?.publish?.status, "COMPLETED");
  assert.equal(countStage(done.stages?.publish).done_count, 500);
});

test("mixed-source and mixed-topology counties isolate transitive failures and aggregate mixed modes as COUNT", async () => {
  const cfg = makeSharedConfig({
    hillsborough: {
      enabled: true,
      owner: "studio",
      state: "FL",
      hosts: [
        "assessor.hillsborough.example.org",
        "permits.hillsborough.example.org",
      ],
      dataGroups: ["County", "Tax"],
      sources: {
        assessor: {
          list: "/tmp/parcels.csv",
          hosts: ["assessor.hillsborough.example.org"],
        },
        permits: {
          hosts: ["permits.hillsborough.example.org"],
          backfill: {
            pass: "initial",
            startFrom: "2026-12-01",
            through: "2026-11-01",
          },
        },
      },
    },
  });
  const c = cfg.counties.hillsborough;
  assert.ok(c.dataGroups);
  const plan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County", "Tax"],
    sources: {
      assessor: { mode: "direct", host: "assessor.hillsborough.example.org" },
      permits: { mode: "list", host: "permits.hillsborough.example.org" },
    },
    datasets: {
      parcel_detail: { sources: ["assessor"] },
      parcel_enriched: {
        sources: ["assessor", "permits"],
        assemble: "by_parcel",
      },
    },
    transforms: {
      county: { dataset: "parcel_detail" },
      enriched_tax: { dataset: "parcel_enriched" },
    },
    publications: { County: ["county"], Tax: ["enriched_tax"] },
  };
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("hillsborough", c),
  };

  let permitsChallenged = true;
  const runOnce = async () => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status")
        return { counties: { hillsborough: "assigned" } };
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/hillsborough~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 10,
          prepared: 10,
          listDone: true,
        };
      if (path === "/SourceWorker/hillsborough~permits/status")
        return {
          sourceId: "permits",
          mode: "list",
          configCommit: COMMIT_A,
          pass: "initial",
          cursor: "2026-11-15",
          prepared: 4,
        };
      if (path === "/SitePacer/hillsborough~assessor/status") return IDLE_SITE;
      if (path === "/SitePacer/hillsborough~permits/status")
        return {
          ...IDLE_SITE,
          ...(permitsChallenged && { challengedAt: 0 }),
        };
      if (path === `/DatasetTracker/12057~parcel_detail~${COMMIT_A}/status`)
        return trackerFor(plan, "parcel_detail", 10, {
          county: { ready: 0, running: 0, failed: 0, completed: 10 },
        });
      if (path === `/DatasetTracker/12057~parcel_enriched~${COMMIT_A}/status`)
        return trackerFor(
          plan,
          "parcel_enriched",
          0,
          { enriched_tax: { ready: 0, running: 0, failed: 0, completed: 0 } },
          {
            assembly: {
              assembler: "by_parcel",
              status: "waiting",
              attempts: 0,
              updatedAt: Date.now(),
            },
            missingSources: ["permits"],
          },
        );
      if (path === `/DatasetAssembler/12057~parcel_enriched~${COMMIT_A}/status`)
        return null;
      if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    return new Map(ingress.sent.map((s) => [s.beat.data_group, s.beat]));
  };

  // County depends only on assessor -> COMPLETED even while permits is challenged!
  const first = await runOnce();
  assert.equal(first.get("county")?.status, "COMPLETED");
  assert.equal(first.get("county")?.stages?.upload, undefined);
  assert.equal(first.get("tax")?.status, "BLOCKED");
  assert.deepEqual(first.get("tax")?.stages?.prepare, {
    status: "BLOCKED",
    progress_type: "COUNT",
    expected_count: 14,
    done_count: 14,
  });

  // Once challenge clears, mixed direct+list still reports COUNT and RUNNING (not COMPLETED).
  permitsChallenged = false;
  const second = await runOnce();
  assert.equal(second.get("county")?.status, "COMPLETED");
  assert.equal(second.get("tax")?.status, "RUNNING");
  assert.deepEqual(second.get("tax")?.stages?.prepare, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 14,
    done_count: 14,
  });
});

test("stale pins, missing plan, plan errors, stale workers/publisher, and dry-run vs live transitions never falsely complete", async () => {
  let generation = 1;
  let dryRun = false;
  const makeCfg = () =>
    makeSharedConfig({
      pinal: {
        enabled: true,
        owner: "studio",
        generation,
        state: "AZ",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County"],
        sources: { assessor: { list: "/tmp/pinal.csv" } },
        publish: { enabled: true, dryRun, atlasRepo: "elephant-xyz/atlas" },
      },
    });
  const planB: CountyPlan = {
    ...pinalPlan(COMMIT_B),
    dataGroups: ["County"],
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  };
  let fleetStatus: Record<string, unknown> = {
    counties: { pinal: "assigned" },
  };
  let pinned: PinnedCountyPlan | null = null;
  let sw: Record<string, unknown> | null = null;
  let saved: Record<string, unknown> | null = null;
  let tracker: DatasetTrackerStatus | null = null;
  let pub: SharedPublisherStatus | null = null;

  const runOnce = async () => {
    const cfg = makeCfg();
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status") return fleetStatus;
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/pinal~assessor/status") return sw;
      if (path === "/saved/assessor") return saved;
      if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
      if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_B}/status`)
        return tracker;
      if (
        path ===
        `/TransformWorker/04021~parcel_detail~county~${COMMIT_B}/status`
      )
        return { pendingRetries: 0 };
      if (path === "/SharedPublisher/04021~county/status") return pub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.equal(ingress.sent.length, 1);
    return { beat: ingress.sent[0].beat, paths: ingress.paths };
  };

  // 1. Missing plan -> RUNNING, no stages, no worker scans.
  const missing = await runOnce();
  assert.equal(missing.beat.status, "RUNNING");
  assert.equal(missing.beat.stages, undefined);
  assert.ok(!missing.paths.some((p) => p.startsWith("/SourceWorker/")));

  // 2. Plan failure on HarvestFleet -> BLOCKED.
  fleetStatus = { counties: { pinal: "plan error: missing manifest" } };
  assert.equal((await runOnce()).beat.status, "BLOCKED");

  // 3. Stale fingerprint (generation 2 in config vs generation 1 in pinnedPlan) -> RUNNING, no stale counts.
  fleetStatus = { counties: { pinal: "draining" } };
  const cGen1 = makeCfg().counties.pinal;
  assert.ok(cGen1.dataGroups);
  pinned = { plan: planB, fingerprint: planFingerprint("pinal", cGen1) };
  generation = 2;
  const staleFp = await runOnce();
  assert.equal(staleFp.beat.status, "RUNNING");
  assert.equal(staleFp.beat.stages, undefined);

  // Match fingerprint on generation 2.
  const cGen2 = makeCfg().counties.pinal;
  assert.ok(cGen2.dataGroups);
  pinned = { plan: planB, fingerprint: planFingerprint("pinal", cGen2) };
  fleetStatus = { counties: { pinal: "assigned" } };

  // 4. Stale SourceWorker (COMMIT_A) while plan is COMMIT_B -> RUNNING, 0/0 never completes!
  sw = {
    sourceId: "assessor",
    mode: "direct",
    configCommit: COMMIT_A,
    expected: 10,
    prepared: 10,
    listDone: true,
  };
  const staleSw = await runOnce();
  assert.equal(staleSw.beat.status, "RUNNING");
  assert.deepEqual(staleSw.beat.stages?.prepare, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 0,
    done_count: 0,
  });
  assert.equal(staleSw.beat.stages?.transform?.status, "RUNNING");

  // 4b. What it saved moved to COMMIT_B with the county, so it counts at once.
  saved = { ...sw, configCommit: COMMIT_B };
  const movedSw = await runOnce();
  assert.deepEqual(movedSw.beat.stages?.prepare, count("COMPLETED", 10, 10));
  saved = null;

  // 5. Current SourceWorker & DatasetTracker done (10/10), but SharedPublisher is stale (COMMIT_A).
  sw = { ...sw, configCommit: COMMIT_B };
  tracker = trackerFor(planB, "parcel_detail", 10, {
    county: { ready: 0, running: 0, failed: 0, completed: 10 },
  });
  pub = pubStatus("County", "county", 10, {
    activePin: COMMIT_A,
    pending: undefined,
    last: {
      pr: "https://github.com/elephant-xyz/atlas/pull/1",
      cid: "bafy-old",
      snapshotHash: "hash-old",
      configCommit: COMMIT_A,
      slotCount: 10,
      publishedAt: Date.now(),
    },
  });
  const stalePub = await runOnce();
  assert.equal(stalePub.beat.status, "RUNNING");
  assert.deepEqual(stalePub.beat.stages?.upload, count("RUNNING", 10, 10));
  assert.deepEqual(stalePub.beat.stages?.publish, count("RUNNING", 10, 10));

  // 6. Publisher on COMMIT_B with pinCursor < validatedWorks (7 < 10) -> RUNNING.
  pub = pubStatus("County", "county", 7, { activePin: COMMIT_B });
  const catchingUp = await runOnce();
  assert.equal(catchingUp.beat.status, "RUNNING");
  assert.equal(countStage(catchingUp.beat.stages?.publish).expected_count, 10);
  assert.equal(countStage(catchingUp.beat.stages?.publish).done_count, 7);

  // 7a. Count-only uploadedSlots without lastUpload proof does NOT claim upload COMPLETED.
  pub = {
    ...pub,
    stage: "failed",
    error: "CAR upload failed",
    pinCursor: 10,
    mined: { records: 10, published: 7, pinCursor: 10 },
    counts: {
      ...pub.counts,
      ingestedWorks: 10,
      activeSlots: 10,
      uploadedSlots: 10,
    },
    lastBuild: {
      snapshotHash: "hash-county-10",
      cid: "bafy-county-10",
      slots: 10,
      at: Date.now(),
      configCommit: COMMIT_B,
      pinCursor: 10,
    },
  };
  const uploadFailedWithoutProof = await runOnce();
  assert.equal(uploadFailedWithoutProof.beat.status, "BLOCKED");
  assert.equal(uploadFailedWithoutProof.beat.stages?.upload?.status, "BLOCKED");
  assert.equal(
    uploadFailedWithoutProof.beat.stages?.publish?.status,
    "BLOCKED",
  );
  assert.equal(
    countStage(uploadFailedWithoutProof.beat.stages?.publish).done_count,
    7,
  );

  // 7b. Upload succeeded (10/10 with lastUpload proof) then propose-pr failed -> upload COMPLETED, publish BLOCKED, overall BLOCKED.
  pub = {
    ...pub,
    error: "Atlas API 500",
    lastUpload: {
      snapshotHash: "hash-county-10",
      cid: "bafy-county-10",
      slots: 10,
    },
  };
  const uploadDoneProposalFailed = await runOnce();
  assert.equal(uploadDoneProposalFailed.beat.status, "BLOCKED");
  assert.equal(
    uploadDoneProposalFailed.beat.stages?.upload?.status,
    "COMPLETED",
  );
  assert.equal(
    countStage(uploadDoneProposalFailed.beat.stages?.upload).done_count,
    10,
  );
  assert.equal(
    uploadDoneProposalFailed.beat.stages?.publish?.status,
    "BLOCKED",
  );
  assert.equal(
    countStage(uploadDoneProposalFailed.beat.stages?.publish).done_count,
    7,
  );

  // 8. Dry run: upload and publish are STOPPED; overall completes once prepare+transform complete.
  dryRun = true;
  const dryPub = pubStatus("County", "county", 10, {
    stage: "dry-run",
    activePin: COMMIT_B,
    pending: undefined,
    mined: { records: 10, published: 0, pinCursor: 10 },
    counts: {
      ingestedWorks: 10,
      activeSlots: 10,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
  });
  pub = dryPub;
  const dry = await runOnce();
  assert.equal(dry.beat.status, "COMPLETED");
  assert.equal(dry.beat.stages?.upload?.status, "STOPPED");
  assert.equal(dry.beat.stages?.publish?.status, "STOPPED");

  // 8b. Stale pin busy ("building") on dryRun is ignored and does not prevent dryRun COMPLETED.
  pub = pubStatus("County", "county", 10, {
    activePin: COMMIT_A,
    stage: "building",
  });
  const staleBusyDry = await runOnce();
  assert.equal(staleBusyDry.beat.status, "COMPLETED");
  assert.equal(staleBusyDry.beat.stages?.upload?.status, "STOPPED");
  assert.equal(staleBusyDry.beat.stages?.publish?.status, "STOPPED");

  // 9. Flipping to live after dry-run or dry-run unchanged (no pending/last) -> RUNNING, NEVER COMPLETED!
  dryRun = false;
  pub = dryPub;
  assert.equal((await runOnce()).beat.status, "RUNNING");
  pub = { ...pub, stage: "unchanged" };
  const afterDryUnchanged = await runOnce();
  assert.equal(afterDryUnchanged.beat.status, "RUNNING");
  assert.equal(countStage(afterDryUnchanged.beat.stages?.upload).done_count, 0);
  assert.equal(
    countStage(afterDryUnchanged.beat.stages?.publish).done_count,
    0,
  );

  // 10. Blocked publisher (e.g., foreign CID without allowReplace) -> BLOCKED.
  pub = { ...pub, stage: "blocked", error: "already publishes a county group" };
  const blockedPub = await runOnce();
  assert.equal(blockedPub.beat.status, "BLOCKED");
  assert.equal(blockedPub.beat.stages?.publish?.status, "BLOCKED");

  // 10b. A publisher that cannot read its catalog sends no made-up counts.
  pub = pubStatus("County", "county", 10, {
    activePin: COMMIT_B,
    mined: undefined,
  });
  const uncounted = await runOnce();
  assert.equal(uncounted.beat.status, "BLOCKED");
  assert.deepEqual(Object.keys(uncounted.beat.stages!), [
    "prepare",
    "transform",
  ]);

  // 11. Pre-first-pin publisher failure (activePin undefined) -> BLOCKED.
  pub = {
    groupKey: "county",
    stage: "blocked",
    pinCursor: 0,
    error: "Unreadable legacy state.json",
    counts: {
      ingestedWorks: 0,
      activeSlots: 0,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
  };
  assert.equal((await runOnce()).beat.status, "BLOCKED");

  // 12. Fence block on a stale pin (e.g., ambiguous concurrent ownership) -> BLOCKED.
  pub = pubStatus("County", "county", 10, {
    activePin: COMMIT_A,
    stage: "blocked",
    fenceBlocked: true,
    error: "Ambiguous concurrent ownership",
  });
  assert.equal((await runOnce()).beat.status, "BLOCKED");

  // 13. Genuine HarvestFleet owner/config/plan error remains BLOCKED even when publisher is stale.
  pub = pubStatus("County", "county", 10, {
    activePin: COMMIT_A,
    stage: "failed",
    error: "stale failure",
  });
  fleetStatus = { counties: { pinal: "owner mismatch" } };
  assert.equal((await runOnce()).beat.status, "BLOCKED");
});

test("a publisher that does not answer in time never turns its counts into zeros", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: { assessor: { list: "/tmp/pinal.csv" } },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const plan: CountyPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County"],
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  };
  const county = cfg.counties.pinal;
  assert.ok(county.dataGroups);
  // null: it never ran. undefined: no answer.
  let pub: SharedPublisherStatus | null | undefined;
  const ingress = fakeIngress((path) => {
    if (path === "/HarvestFleet/studio/status")
      return { counties: { pinal: "assigned" } };
    if (path === "/HarvestFleet/studio/pinnedPlan")
      return { plan, fingerprint: planFingerprint("pinal", county) };
    if (path === "/SourceWorker/pinal~assessor/status")
      return {
        sourceId: "assessor",
        mode: "direct",
        configCommit: COMMIT_A,
        expected: 10,
        prepared: 10,
        listDone: true,
      };
    if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
    if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
      return trackerFor(plan, "parcel_detail", 10, {
        county: { ready: 0, running: 0, failed: 0, completed: 10 },
      });
    if (path === "/SharedPublisher/04021~county/status") return pub;
    return undefined;
  });
  const beat = heartbeats(
    "http://ingress",
    async () => cfg,
    ingress.countyDbs,
    ingress.send,
  );
  const next = async () => {
    await beat();
    return ingress.sent.at(-1)!.beat;
  };

  // Nothing known yet: leave both stages out.
  pub = undefined;
  const unknown = await next();
  assert.equal(unknown.status, "RUNNING");
  assert.deepEqual(unknown.stages?.transform, count("COMPLETED", 10, 10));
  assert.equal(unknown.stages?.upload, undefined);
  assert.equal(unknown.stages?.publish, undefined);

  // It never published: that is a real zero.
  pub = null;
  const never = await next();
  assert.deepEqual(never.stages?.upload, count("RUNNING", 10, 0));
  assert.deepEqual(never.stages?.publish, count("RUNNING", 10, 0));

  pub = pubStatus("County", "county", 7, { activePin: COMMIT_A });
  const known = await next();
  assert.deepEqual(known.stages?.publish, count("RUNNING", 10, 7));

  // No answer again: repeat what it told last.
  pub = undefined;
  const repeated = await next();
  assert.equal(repeated.status, "RUNNING");
  assert.deepEqual(repeated.stages?.upload, known.stages?.upload);
  assert.deepEqual(repeated.stages?.publish, count("RUNNING", 10, 7));

  // Completion is only reported on an answer, never repeated.
  pub = pubStatus("County", "county", 10, { activePin: COMMIT_A });
  assert.equal((await next()).stages?.publish?.status, "COMPLETED");
  pub = undefined;
  const silent = await next();
  assert.equal(silent.status, "RUNNING");
  assert.deepEqual(silent.stages?.publish, count("RUNNING", 10, 10));
});

test("owner filtering, per-group STOPPED once-after-delivery, posting failure isolation, source consistency, and secret-free payloads", async () => {
  let enabled = false;
  const makeCfg = () =>
    makeSharedConfig({
      "other-pinal": {
        enabled: false,
        owner: "other-node",
        state: "AZ",
        fips: "04021",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County", "Tax"],
      },
      pinal: {
        enabled,
        owner: "studio",
        state: "AZ",
        hosts: ["fallback.pinal.example.org", "assessor.pinal.example.org"],
        dataGroups: ["County", "Tax", "Sales History"],
        sources: {
          assessor: {
            list: "/tmp/pinal.csv",
            hosts: ["assessor.pinal.example.org"],
          },
        },
      },
    });

  let mode: "fail-tax-and-sales" | "ok" = "fail-tax-and-sales";
  let pinned: PinnedCountyPlan | null = null;
  const ingress = fakeIngress(
    (path) => {
      if (path === "/HarvestFleet/studio/status")
        return {
          counties: {
            pinal: enabled ? "plan error: secret_token=abc" : "disabled",
          },
        };
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path.startsWith("/SourceWorker/")) return null;
      if (path.startsWith("/SitePacer/")) return IDLE_SITE;
      if (path.startsWith("/DatasetTracker/")) return null;
      if (path.startsWith("/TransformWorker/")) return null;
      return undefined;
    },
    (beat) => {
      if (mode === "fail-tax-and-sales") {
        if (beat.data_group === "tax")
          return new Response("err", { status: 500 });
        if (beat.data_group === "sales_history") throw Error("network reset");
      }
      return undefined;
    },
  );

  const beat = heartbeats(
    "http://ingress",
    async () => makeCfg(),
    ingress.countyDbs,
    ingress.send,
  );

  // Beat 1 (disabled): County 200, Tax 500, Sales History throws; other-node skipped entirely.
  const r1 = await beat();
  assert.deepEqual(
    r1.map((x) => [x.county, x.dataGroup, x.status, x.http]),
    [
      ["pinal", "County", "STOPPED", 200],
      ["pinal", "Tax", "STOPPED", 500],
    ],
  );
  assert.deepEqual(
    ingress.sent.map((p) => p.beat.data_group),
    ["county", "tax", "sales_history"],
  );

  // Beat 2 (still disabled): County suppressed; Tax & Sales History retry and succeed.
  ingress.sent.length = 0;
  mode = "ok";
  const r2 = await beat();
  assert.deepEqual(
    r2.map((x) => [x.county, x.dataGroup, x.status, x.http]),
    [
      ["pinal", "Tax", "STOPPED", 200],
      ["pinal", "Sales History", "STOPPED", 200],
    ],
  );

  // Beat 3 (still disabled): all 3 delivered STOPPED -> silent.
  ingress.sent.length = 0;
  assert.deepEqual(await beat(), []);
  assert.equal(ingress.sent.length, 0);

  // Beat 4 (re-enabled with active plan and plan error containing secret text):
  // all 3 send BLOCKED with the planned host, and NO secret leaked!
  enabled = true;
  const c = makeCfg().counties.pinal;
  assert.ok(c.dataGroups);
  pinned = {
    plan: pinalPlan(COMMIT_A),
    fingerprint: planFingerprint("pinal", c),
  };
  const r4 = await beat();
  assert.equal(r4.length, 3);
  for (const item of ingress.sent) {
    assert.equal(item.beat.status, "BLOCKED");
    assert.ok(!item.raw.includes("secret_token"));
    assert.equal(
      item.beat.source,
      "https://assessor.pinal.example.org/?fips=04021",
    );
  }

  // Beat 5 (disabled again): STOPPED sent once per group with the same planned source URL.
  enabled = false;
  ingress.sent.length = 0;
  const r5 = await beat();
  assert.equal(r5.length, 3);
  assert.ok(r5.every((x) => x.status === "STOPPED" && x.http === 200));
  assert.ok(
    ingress.sent.every(
      (x) => x.beat.source === "https://assessor.pinal.example.org/?fips=04021",
    ),
  );
  assert.deepEqual(await beat(), []);
});

const restateBinary = process.env.RESTATE_SERVER;

test(
  "real Restate end-to-end: shared-mode heartbeats work across failed sibling, open vs merged PR, cleanup, and disable",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "shared-hb-restate-"));
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      root,
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });
    markMigrated(root, PINAL);

    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\n100-01-001\n");

    let failTaxes = true;
    const baseCli = fakePublishCli({
      command: "prepare",
      operation: "plan",
      input: { state: "AZ", county: "pinal", data_groups: ["County", "Tax"] },
      version: 1,
      config_commit: COMMIT_A,
      sources: { assessor: { mode: "direct", host: "app1.pinal.gov" } },
      datasets: { parcels: { sources: ["assessor"] } },
      transforms: {
        property: { dataset: "parcels" },
        taxes: { dataset: "parcels" },
      },
      publications: { County: ["property"], Tax: ["taxes"] },
    });
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => `raw:${row}`);
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        if (tid === "taxes" && failTaxes)
          return { ok: false, report: { error: "taxes failed" } };
        await writeFile(cliFlag(args, "--output-zip"), `validated:${tid}`);
        return fakeTransformReport({
          transform: tid,
          dataset: "parcels",
          dataGroup: tid === "property" ? "County" : "Tax",
          state: "AZ",
          county: "pinal",
          commit: COMMIT_A,
        });
      }
      return baseCli.cli(args, timeout, env);
    };

    const pages = new Map<string, CountyPage>();
    const prStates = new Map<string, "open" | "closed" | "merged">();
    const prPages = new Map<string, { path: string; page: CountyPage }>();
    let prCounter = 0;
    const atlas: AtlasClient = {
      page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
      propose: async ({ path, content }) => {
        const pr = `https://github.com/elephant-xyz/atlas/pull/${++prCounter}`;
        prStates.set(pr, "open");
        prPages.set(pr, { path, page: JSON.parse(content) as CountyPage });
        return pr;
      },
      status: async (_repo, pr) => prStates.get(pr) ?? "open",
    };

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        heartbeat: {
          ipAddress: "203.0.113.7",
        },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["app1.pinal.gov"],
            dataGroups: ["County", "Tax"],
            retryMs: 3600000, // the failed record waits until the test makes it due
            sources: {
              assessor: {
                list: listPath,
                pacing: {
                  minGapMs: 100,
                  concurrency: 1,
                  group: { name: "pinal-portal", minGapMs: 100 },
                },
              },
            },
            publish: {
              enabled: true,
              dryRun: false,
              schedule: { cron: "0 0 1 1 *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 250,
      serviceOptions: {
        root,
        gate: openGate,
        resolve: async () => ({ cli, version: "2.11.0-restate" }),
        atlas,
      },
    });

    const inspect = ingressPoster(ingress);

    const db = openCountyDb(root, "04021");
    t.after(() => db.$client.close());
    const stepOf = (transformId: string) =>
      db.select().from(steps).where(eq(steps.transformId, transformId)).get();
    for (let i = 0; i < 80; i++) {
      if (
        stepOf("property")?.status === "completed" &&
        stepOf("taxes")?.status === "failed"
      )
        break;
      await wait(150);
    }

    const countyPubOpen = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/run",
      {},
    );
    assert.equal(countyPubOpen?.stage, "published");
    assert.ok(countyPubOpen?.pending?.pr);
    assert.equal(countyPubOpen?.last, undefined);

    const pinnedInspect = await inspect<PinnedCountyPlan>(
      "/HarvestFleet/studio/pinnedPlan",
      "pinal",
    );
    assert.equal(pinnedInspect?.plan.configCommit, COMMIT_A);
    assert.equal(
      await inspect<number | null>("/ProviderPacer/pinal-portal/status"),
      null,
    );
    const failed = stepOf("taxes")!;
    assert.match(failed.lastError ?? "", /taxes failed/);
    const recordOf = () =>
      db
        .select()
        .from(records)
        .where(eq(records.archiveId, failed.archiveId))
        .get();
    assert.equal(recordOf()?.cleanupPhase, null);

    const hbSink = fakeHbSink();
    const load = () => appliedSettings(configPath);
    const beat = heartbeats(ingress, load, countyDbs(root), hbSink.send);

    await beat();
    const byGroup1 = new Map(
      hbSink.sent.map((x) => [x.beat.data_group, x.beat]),
    );
    assert.equal(byGroup1.get("county")?.status, "COMPLETED");
    assert.equal(byGroup1.get("tax")?.status, "BLOCKED");
    assert.equal(byGroup1.get("tax")?.stages?.transform?.status, "BLOCKED");

    const openPr = countyPubOpen!.pending!.pr;
    prStates.set(openPr, "merged");
    const mergedEntry = prPages.get(openPr)!;
    pages.set(mergedEntry.path, mergedEntry.page);
    await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/run",
      {},
    );
    const countyPubMerged = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/status",
    );
    assert.equal(countyPubMerged?.pending, undefined);
    assert.equal(countyPubMerged?.last?.pr, openPr);
    assert.equal(countyPubMerged?.counts.publishedSlots, 1);

    failTaxes = false;
    db.update(steps)
      .set({ nextRetryAt: 0 })
      .where(eq(steps.status, "failed"))
      .run();
    for (let i = 0; i < 80; i++) {
      if (recordOf()?.cleanupPhase === "deleted") break;
      await wait(150);
    }
    assert.equal(recordOf()?.cleanupPhase, "deleted");

    await inspect<SharedPublisherStatus>("/SharedPublisher/04021~tax/run", {});
    hbSink.sent.length = 0;
    await beat();
    const byGroup2 = new Map(
      hbSink.sent.map((x) => [x.beat.data_group, x.beat]),
    );
    assert.equal(byGroup2.get("county")?.status, "COMPLETED");
    assert.equal(byGroup2.get("tax")?.status, "COMPLETED");

    await countyCommand(
      { config: configPath, ingress },
      "stop",
      ["pinal"],
      () => {},
    );
    hbSink.sent.length = 0;
    await beat();
    assert.deepEqual(
      hbSink.sent.map((x) => [x.beat.data_group, x.beat.status]).sort(),
      [
        ["county", "STOPPED"],
        ["tax", "STOPPED"],
      ],
    );
    hbSink.sent.length = 0;
    await beat();
    assert.equal(hbSink.sent.length, 0);
  },
);

async function setupRealPublisherHeartbeat(
  t: TestContext,
  options?: {
    wrapCli?: (cli: Cli) => Cli;
    wrapAtlas?: (atlas: AtlasClient) => AtlasClient;
  },
) {
  const root = await mkdtemp(join(tmpdir(), "shared-hb-pub-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  let dryRun = false;
  let stopAfter: RegExp | undefined;
  let generation = 1;
  let activeCommit = COMMIT_A;
  let extraCounties: Record<string, unknown> = {};

  const baseCli = fakePublishCli(pinalPlanReport(COMMIT_A));
  const defaultCli: Cli = async (args, timeout, env) =>
    args[0] === "prepare" && args.includes("--plan")
      ? { ok: true, report: pinalPlanReport(activeCommit) }
      : baseCli.cli(args, timeout, env);
  const cli: Cli = options?.wrapCli ? options.wrapCli(defaultCli) : defaultCli;
  const baseAtlas = fakeAtlas().atlas;
  const atlas: AtlasClient = options?.wrapAtlas
    ? options.wrapAtlas(baseAtlas)
    : baseAtlas;

  const countyCfg = () =>
    pinalCountyCfg(
      listPath,
      { ...HOURLY_LIVE, dryRun, atlasRepo: "elephant-xyz/atlas" },
      { generation, retryMs: 1000 },
    );
  const makeCfg = () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        heartbeat: { ipAddress: "203.0.113.7" },
        counties: {
          pinal: { enabled: true, owner: "studio", ...countyCfg() },
          ...extraCounties,
        },
      }),
    );

  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    countyCfg(),
    cli,
    {
      afterRun: (service, _key, name) => {
        if (service !== "SharedPublisher" || !stopAfter?.test(name)) return;
        stopAfter = undefined;
        throw Error("node stopped");
      },
    },
    atlas,
    async () => makeCfg(),
  );
  t.after(() => runtime.close());

  const pubKey = sharedPublisherKey("04021", "County");
  let expectedRecords = 1;
  let extraOutcomes: Partial<TransformCounts> = {};
  const completedByCommit = new Map<string, number>();

  async function seedOutput(opts: {
    runId: string;
    recordKey: string;
    recordIndex?: number;
    payload: string;
    redoRun?: number;
  }) {
    await seedValidatedOutput({
      root,
      configCommit: activeCommit,
      generation,
      ...opts,
    });
    if (opts.redoRun !== undefined) return;
    completedByCommit.set(
      activeCommit,
      (completedByCommit.get(activeCommit) ?? 0) + 1,
    );
  }

  const reconcile = () => h.invoke("HarvestFleet", "studio", "reconcile");
  const runPublisher = () =>
    h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "run", {});
  const nudgePublisher = async () => {
    await h.invoke("SharedPublisher", pubKey, "nudge", {});
    return h.invoke<SharedPublisherStatus | null>(
      "SharedPublisher",
      pubKey,
      "status",
    );
  };

  async function repin(commit: string, nextGen: number) {
    moveRowsNext(root, "04021");
    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    const completed = completedByCommit.get(activeCommit) ?? 0;
    completedByCommit.set(commit, completed);
    activeCommit = commit;
    generation = nextGen;
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      nextGen,
    );
    await reconcile();
  }

  async function beatOnce() {
    const cfg = makeCfg();
    const pinned = await h.invoke<PinnedCountyPlan | null>(
      "HarvestFleet",
      "studio",
      "pinnedPlan",
      "pinal",
    );
    const fleet = await h.invoke<unknown>("HarvestFleet", "studio", "status");
    const pub = await h.invoke<SharedPublisherStatus | null>(
      "SharedPublisher",
      pubKey,
      "status",
    );
    const commit = pinned?.plan.configCommit ?? activeCommit;
    const completed = completedByCommit.get(commit) ?? 0;
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status") return fleet;
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/pinal~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: commit,
          expected: expectedRecords,
          prepared: expectedRecords,
          listDone: true,
        };
      if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
      if (path === `/DatasetTracker/04021~parcels~${commit}/status`)
        return pinned
          ? trackerFor(
              pinned.plan,
              "parcels",
              Math.max(completed, expectedRecords),
              {
                property: {
                  ready: 0,
                  running: 0,
                  failed: 0,
                  completed,
                  ...extraOutcomes,
                },
              },
            )
          : null;
      if (path === `/TransformWorker/04021~parcels~property~${commit}/status`)
        return { pendingRetries: 0 };
      if (path === `/SharedPublisher/${pubKey}/status`) return pub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.equal(ingress.sent.length, 1);
    return ingress.sent[0].beat;
  }

  return {
    root,
    // The publisher stops after this step, with its state as it was then.
    async stopPublisherAfter(step: RegExp) {
      stopAfter = step;
      await assert.rejects(runPublisher, /node stopped/);
    },
    setDryRun(v: boolean) {
      dryRun = v;
    },
    setExpectedRecords(n: number) {
      expectedRecords = n;
    },
    setExtraOutcomes(v: Partial<TransformCounts>) {
      extraOutcomes = v;
    },
    setExtraCounties(extra: Record<string, unknown>) {
      extraCounties = extra;
    },
    seedOutput,
    reconcile,
    runPublisher,
    nudgePublisher,
    repin,
    beatOnce,
  };
}

test("real SharedPublisher + heartbeat: same-pin replacement through repeated dry runs then live never falsely completes, while legal cross-pin unchanged CID still completes", async (t) => {
  const env = await setupRealPublisherHeartbeat(t);
  await env.reconcile();

  // 1. Publish initial record v1 on COMMIT_A.
  await env.seedOutput({ runId: "r1", recordKey: "100", payload: "parcel-v1" });
  const pub1 = await env.runPublisher();
  assert.equal(pub1.stage, "published");
  assert.equal(pub1.pending?.slotCount, 1);
  const beat1 = await env.beatOnce();
  assert.equal(beat1.status, "COMPLETED");
  assert.equal(beat1.stages?.upload?.status, "COMPLETED");
  assert.equal(beat1.stages?.publish?.status, "COMPLETED");

  // 2. Replace the same slot on COMMIT_A without changing slot count (pinCursor 1 -> 2, activeSlots still 1).
  await env.seedOutput({ runId: "r2", recordKey: "100", payload: "parcel-v2" });

  // 3. Dry run #1 ("dry-run"), then repeated dry run #2 ("unchanged") with NEW lastBuild CID != OLD pending CID.
  env.setDryRun(true);
  const dry1 = await env.runPublisher();
  assert.equal(dry1.stage, "dry-run");
  const dry2 = await env.runPublisher();
  assert.equal(dry2.stage, "unchanged");
  assert.notEqual(dry2.lastBuild?.cid, dry2.pending?.cid);

  // 4. Toggle back to live BEFORE live publisher runs: MUST stay RUNNING, NEVER COMPLETED!
  env.setDryRun(false);
  const afterToggle = await env.beatOnce();
  assert.equal(afterToggle.status, "RUNNING");
  assert.equal(afterToggle.stages?.publish?.status, "RUNNING");
  assert.equal(afterToggle.stages?.upload?.status, "RUNNING");

  // 5. Run live publisher on COMMIT_A -> updates PR with NEW CID -> COMPLETED.
  const pub2 = await env.runPublisher();
  assert.equal(pub2.stage, "published");
  assert.equal(pub2.pending?.cid, dry2.lastBuild?.cid);
  const afterLive = await env.beatOnce();
  assert.equal(afterLive.status, "COMPLETED");
  assert.equal(afterLive.stages?.upload?.status, "COMPLETED");
  assert.equal(afterLive.stages?.publish?.status, "COMPLETED");

  // 6. Legal cross-pin unchanged CID coverage (COMMIT_A -> COMMIT_B with identical parcel-v2):
  //    uploads stay skipped (uploadedSlots === 0) and stage is "unchanged", yet CID/snapshot matches pending -> COMPLETED!
  await env.repin(COMMIT_B, 2);
  await env.seedOutput({
    runId: "r-b1",
    recordKey: "100",
    payload: "parcel-v2",
  });
  const crossPin = await env.runPublisher();
  assert.equal(crossPin.stage, "unchanged");
  assert.equal(crossPin.counts.uploadedSlots, 0);
  const crossPinBeat = await env.beatOnce();
  assert.equal(crossPinBeat.status, "COMPLETED");
  assert.equal(crossPinBeat.stages?.upload?.status, "COMPLETED");
  assert.equal(crossPinBeat.stages?.publish?.status, "COMPLETED");
});

test("real SharedPublisher + heartbeat: upload and publish count only records this node mined, each once", async (t) => {
  let mergedPage: CountyPage | undefined;
  let proposed = "";
  let failHash = false;
  let failPropose = false;
  const env = await setupRealPublisherHeartbeat(t, {
    wrapCli: (base) => async (args, timeout, envVars) =>
      args[0] === "hash" && failHash
        ? { ok: false, report: { error: "hash failed" } }
        : base(args, timeout, envVars),
    wrapAtlas: (base) => ({
      ...base,
      page: async (repo, path) => mergedPage ?? base.page(repo, path),
      propose: (p) => {
        if (failPropose) return Promise.reject(Error("Atlas API 500"));
        proposed = p.content;
        return base.propose!(p);
      },
      status: async (repo, pr) =>
        mergedPage ? "merged" : base.status!(repo, pr),
    }),
  });
  // Three records were published by the earlier mining system.
  const legacy = join(env.root, "publish-runs", "pinal", "county");
  await mkdir(join(legacy, "validated"), { recursive: true });
  const names = ["100", "300", "400"].map((id) => `run1-${id}.zip`);
  for (const name of names)
    await writeFile(join(legacy, "validated", name), "inherited " + name);
  await writeFile(
    join(legacy, "state.json"),
    JSON.stringify({
      cids: ["bagulegacy"],
      published: names,
      last: { pr: "https://github.com/x/atlas/pull/9", cid: "bagulegacy" },
    }),
  );
  await env.reconcile();
  env.setExpectedRecords(3);
  const expectDone = async (upload: number, publish = upload) => {
    const { stages } = await env.beatOnce();
    for (const [name, done] of [
      ["upload", upload],
      ["publish", publish],
    ] as const) {
      const stage = countStage(stages?.[name]);
      assert.deepEqual([stage.done_count, stage.expected_count], [done, 3]);
    }
  };

  const inheritedOnly = await env.runPublisher();
  assert.equal(inheritedOnly.last?.slotCount, 3);
  await expectDone(0);

  // An inherited record mined again counts once, as ours, also in a beat sent
  // while the publisher is still taking it in.
  await env.seedOutput({ runId: "r1", recordKey: "100", payload: "again" });
  await env.stopPublisherAfter(/^ingest-page:/);
  await expectDone(0);
  const first = await env.runPublisher();
  assert.equal(first.pending?.slotCount, 4);
  await expectDone(1);

  // An upload whose proposal failed keeps its count while another record waits.
  const seedNew = (recordIndex: number) =>
    env.seedOutput({
      runId: "r" + recordIndex,
      recordKey: `${recordIndex}00`,
      recordIndex,
      payload: "new",
    });
  await seedNew(5);
  await env.stopPublisherAfter(/^ingest-page:/);
  await expectDone(1);
  failPropose = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  await expectDone(2, 1);
  await seedNew(6);
  failHash = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  await expectDone(2, 1);
  failPropose = failHash = false;
  const second = await env.runPublisher();
  assert.equal(second.pending?.slotCount, 6);
  await expectDone(3);
  assert.equal((await env.beatOnce()).status, "COMPLETED");

  // An output that is made again lowers no count while it waits.
  await env.seedOutput({
    runId: "r5",
    recordKey: "500",
    recordIndex: 5,
    payload: "redone",
    redoRun: 1,
  });
  await env.stopPublisherAfter(/^ingest-page:/);
  await expectDone(3);
  failPropose = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  await expectDone(3);
  failPropose = false;
  assert.equal((await env.runPublisher()).pending?.slotCount, 6);
  await expectDone(3);
  mergedPage = JSON.parse(proposed) as CountyPage;
  assert.equal((await env.runPublisher()).last?.slotCount, 6);
  await expectDone(3);

  // A new config version goes on from there.
  await env.repin(COMMIT_B, 2);
  await expectDone(3);
  await env.seedOutput({ runId: "b1", recordKey: "100", payload: "again b" });
  // The publisher reads the list again from its start if one of its outputs was
  // not taken: half a count would look like lost work.
  const files = await readdir(env.root, { recursive: true });
  const catalog = join(
    env.root,
    files.find((f) => f.endsWith("catalog.sqlite"))!,
  );
  const db = new DatabaseSync(catalog);
  db.exec(`UPDATE slots SET staged_work_id = NULL WHERE slot_id =
    (SELECT slot_id FROM slots WHERE staged_work_id IS NOT NULL LIMIT 1)`);
  db.close();
  const stopWhileReading = async (step: RegExp) => {
    await env.stopPublisherAfter(step);
    const reading = await env.beatOnce();
    assert.equal(reading.status, "RUNNING");
    assert.deepEqual(Object.keys(reading.stages!), ["prepare", "transform"]);
  };
  await stopWhileReading(/^switch-pin$/);
  // The county leaves that version before the publisher knows that its catalog
  // has started again. It must not go on from the old position later.
  const setVersion = (configCommit: string) => {
    const db = openCountyDb(env.root, "04021");
    db.update(county).set({ configCommit }).run();
    db.$client.close();
  };
  setVersion(COMMIT_A);
  assert.equal((await env.runPublisher()).pinCursor, 0);
  setVersion(COMMIT_B);
  await stopWhileReading(/^ingest-page:/);
  // Another version with the same list keeps the position, but not all is read.
  await env.repin("c".repeat(40), 3);
  await stopWhileReading(/^count-outputs$/);
  const repinned = await env.runPublisher();
  assert.equal(repinned.pending?.slotCount, 6);
  await expectDone(3);

  // A damaged catalog still leaves the rest of the status readable.
  await rm(catalog + "-wal", { force: true });
  await writeFile(catalog, "damaged");
  const damaged = await env.beatOnce();
  assert.equal(damaged.status, "BLOCKED");
  assert.deepEqual(Object.keys(damaged.stages!), ["prepare", "transform"]);
});

test("real SharedPublisher + heartbeat: replacement upload/build failures never report upload COMPLETED, while upload-succeeded + proposal-failed distinguishes upload COMPLETED and preserves partial progress", async (t) => {
  let failHash = false;
  let failUpload = false;
  let failPropose = false;

  const env = await setupRealPublisherHeartbeat(t, {
    wrapCli: (base) => async (args, timeout, envVars) => {
      if (args[0] === "hash" && failHash)
        return { ok: false, report: { error: "hash failed" } };
      if (args[0] === "upload" && failUpload)
        return { ok: false, report: { error: "CAR upload failed" } };
      return base(args, timeout, envVars);
    },
    wrapAtlas: (base) => ({
      ...base,
      propose: (p) =>
        failPropose ? Promise.reject(Error("Atlas API 500")) : base.propose!(p),
    }),
  });
  await env.reconcile();

  // 1. Live publish of parcel 100 v1 -> COMPLETED 1/1.
  await env.seedOutput({ runId: "r1", recordKey: "100", payload: "parcel-v1" });
  assert.equal((await env.runPublisher()).stage, "published");
  assert.equal((await env.beatOnce()).status, "COMPLETED");

  // 2. Replace parcel 100 with v2 (same slot count = 1, pinCursor = 2) and fail at hash (before upload).
  await env.seedOutput({ runId: "r2", recordKey: "100", payload: "parcel-v2" });
  failHash = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  const hashFailedBeat = await env.beatOnce();
  assert.equal(hashFailedBeat.status, "BLOCKED");
  assert.equal(hashFailedBeat.stages?.upload?.status, "BLOCKED");
  assert.equal(hashFailedBeat.stages?.publish?.status, "BLOCKED");

  // 3. Hash succeeds, CAR upload fails -> prior uploadedSlots=1 MUST NOT mask upload failure!
  failHash = false;
  failUpload = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  const uploadFailedBeat = await env.beatOnce();
  assert.equal(uploadFailedBeat.status, "BLOCKED");
  assert.equal(uploadFailedBeat.stages?.upload?.status, "BLOCKED");
  assert.equal(countStage(uploadFailedBeat.stages?.upload).done_count, 0);
  assert.equal(uploadFailedBeat.stages?.publish?.status, "BLOCKED");

  // 4. Upload succeeds, then Atlas PR proposal fails -> upload COMPLETED (1/1), publish BLOCKED (0/1).
  failUpload = false;
  failPropose = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  const proposeFailedBeat = await env.beatOnce();
  assert.equal(proposeFailedBeat.status, "BLOCKED");
  assert.equal(proposeFailedBeat.stages?.upload?.status, "COMPLETED");
  assert.equal(countStage(proposeFailedBeat.stages?.upload).done_count, 1);
  assert.equal(proposeFailedBeat.stages?.publish?.status, "BLOCKED");
  assert.equal(countStage(proposeFailedBeat.stages?.publish).done_count, 0);

  // 5. Proposal succeeds -> COMPLETED (1/1).
  failPropose = false;
  assert.equal((await env.runPublisher()).stage, "published");
  const recoveredBeat = await env.beatOnce();
  assert.equal(recoveredBeat.status, "COMPLETED");
  assert.equal(recoveredBeat.stages?.upload?.status, "COMPLETED");
  assert.equal(recoveredBeat.stages?.publish?.status, "COMPLETED");

  // 6. Add second distinct slot (1 -> 2): upload succeeds (2/2), proposal fails -> upload COMPLETED 2/2, publish BLOCKED 1/2 (old covered partial progress preserved).
  env.setExpectedRecords(2);
  await env.seedOutput({
    runId: "r3",
    recordKey: "200",
    recordIndex: 2,
    payload: "parcel-200-v1",
  });
  failPropose = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  const partialBeat = await env.beatOnce();
  assert.equal(partialBeat.status, "BLOCKED");
  assert.deepEqual(partialBeat.stages?.upload, {
    status: "COMPLETED",
    progress_type: "COUNT",
    expected_count: 2,
    done_count: 2,
  });
  assert.deepEqual(partialBeat.stages?.publish, {
    status: "BLOCKED",
    progress_type: "COUNT",
    expected_count: 2,
    done_count: 1,
  });

  // 7. Proposal succeeds -> COMPLETED 2/2.
  failPropose = false;
  assert.equal((await env.runPublisher()).stage, "published");
  const allDone = await env.beatOnce();
  assert.equal(allDone.status, "COMPLETED");
  assert.equal(countStage(allDone.stages?.publish).done_count, 2);
});

test("real SharedPublisher + heartbeat: stale pin failure is ignored, while pre-switch failure and fence block/unblock remain BLOCKED", async (t) => {
  let failUpload = true;
  let failPrStatus = false;

  const env = await setupRealPublisherHeartbeat(t, {
    wrapCli: (base) => async (args, timeout, envVars) => {
      if (args[0] === "upload" && failUpload)
        return { ok: false, report: { error: "CAR upload failed" } };
      return base(args, timeout, envVars);
    },
    wrapAtlas: (base) => ({
      ...base,
      status: (repo, pr) =>
        failPrStatus
          ? Promise.reject(Error("GitHub status 502"))
          : base.status!(repo, pr),
    }),
  });
  await env.reconcile();

  // 1. Fail on COMMIT_A -> current pin reports BLOCKED.
  await env.seedOutput({ runId: "r1", recordKey: "100", payload: "v1" });
  const failedA = await env.runPublisher();
  assert.equal(failedA.activePin, COMMIT_A);
  assert.equal(failedA.stage, "failed");
  assert.equal((await env.beatOnce()).status, "BLOCKED");

  // 2. Repin to COMMIT_B (publisher still holds stale activePin = COMMIT_A, stage = "failed") -> NOT BLOCKED!
  await env.repin(COMMIT_B, 2);
  await env.seedOutput({
    runId: "r-b1",
    recordKey: "100",
    payload: "v1-b",
  });
  const afterRepin = await env.beatOnce();
  assert.equal(afterRepin.status, "RUNNING");
  assert.equal(afterRepin.stages?.upload?.status, "RUNNING");
  assert.equal(afterRepin.stages?.publish?.status, "RUNNING");

  // 3. Publish cleanly on COMMIT_B (creates open PR), repin back to COMMIT_A (gen 3),
  //    then fail in check-pending-pr BEFORE switch-pin updates activePin -> MUST report BLOCKED!
  failUpload = false;
  assert.equal((await env.runPublisher()).stage, "published");
  await env.repin(COMMIT_A, 3);
  failPrStatus = true;
  const failedPreSwitch = await env.runPublisher();
  assert.equal(failedPreSwitch.stage, "failed");
  assert.equal(failedPreSwitch.activePin, COMMIT_B);
  assert.equal(failedPreSwitch.errorPin, COMMIT_A);
  const preSwitchBeat = await env.beatOnce();
  assert.equal(preSwitchBeat.status, "BLOCKED");
  assert.equal(preSwitchBeat.stages?.publish?.status, "BLOCKED");

  // 4. Temporary fence block (ambiguous concurrent ownership) while activePin is still COMMIT_B ->
  //    stays BLOCKED while fenced, and unfencing on a not-due nudge preserves errorPin so restored failed retry stays BLOCKED.
  env.setExtraCounties({
    "pinal-dup": {
      enabled: false,
      owner: "studio",
      state: "AZ",
      fips: "04021",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      publish: { enabled: true, dryRun: true },
    },
  });
  const fenced = await env.nudgePublisher();
  assert.equal(fenced?.stage, "blocked");
  assert.equal(fenced?.fenceBlocked, true);
  env.setExtraCounties({});
  assert.equal((await env.beatOnce()).status, "BLOCKED");
  const unfenced = await env.nudgePublisher();
  assert.equal(unfenced?.stage, "failed");
  assert.equal(unfenced?.errorPin, COMMIT_A);
  assert.equal((await env.beatOnce()).status, "BLOCKED");
});

test("shared-mode heartbeat sends only supported count fields for mixed and all-skipped groups", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Sales History"],
      sources: {
        assessor: {
          list: "/tmp/pinal-parcels.csv",
          pacing: { minGapMs: 1500, concurrency: 1 },
        },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const c = cfg.counties.pinal;
  assert.ok(c.dataGroups);
  const plan: CountyPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County", "Sales History"],
    transforms: {
      county: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      "Sales History": ["sales_history"],
    },
  };
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("pinal", c),
  };
  const tracker = trackerFor(plan, "parcel_detail", 10, {
    county: { completed: 7, skipped: 3 },
    sales_history: { completed: 0, skipped: 10 },
  });

  let salesPub: SharedPublisherStatus | null = null;
  const runOnce = async () => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status")
        return { counties: { pinal: "assigned" } };
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/pinal~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 10,
          prepared: 10,
          listDone: true,
        };
      if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
      if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
        return tracker;
      if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
      if (path === "/SharedPublisher/04021~county/status")
        return pubStatus("County", "county", 7);
      if (path === "/SharedPublisher/04021~sales_history/status")
        return salesPub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    return new Map(ingress.sent.map((s) => [s.beat.data_group, s.beat]));
  };

  // 1. Mixed County (7 completed + 3 skipped) settles to COMPLETED with 7/7 upload/publish;
  //    all-skipped Sales History waits for SharedPublisher to confirm empty on the active pin.
  const first = await runOnce();
  assert.deepEqual(first.get("county"), {
    ip_address: "203.0.113.7",
    data_group: "county",
    source: "https://assessor.pinal.example.org/?fips=04021",
    county: "04021",
    status: "COMPLETED",
    node_version: runningVersion,
    stages: {
      prepare: count("COMPLETED", 10, 10),
      transform: count("COMPLETED", 10, 7),
      upload: count("COMPLETED", 7, 7),
      publish: count("COMPLETED", 7, 7),
    },
  });
  assert.deepEqual(first.get("sales_history"), {
    ip_address: "203.0.113.7",
    data_group: "sales_history",
    source: "https://assessor.pinal.example.org/?fips=04021",
    county: "04021",
    status: "RUNNING",
    node_version: runningVersion,
    stages: {
      prepare: count("COMPLETED", 10, 10),
      transform: count("COMPLETED", 10, 0),
      upload: count("RUNNING", 0, 0),
      publish: count("RUNNING", 0, 0),
    },
  });

  // 2. Once SharedPublisher confirms empty on active pin -> COMPLETED (0/0), no fake publication.
  salesPub = pubStatus("Sales History", "sales_history", 0, {
    stage: "empty",
    pending: undefined,
    lastBuild: undefined,
  });
  const emptyConfirmed = await runOnce();
  assert.equal(emptyConfirmed.get("sales_history")?.status, "COMPLETED");
  assert.deepEqual(
    emptyConfirmed.get("sales_history")?.stages?.upload,
    count("COMPLETED", 0, 0),
  );
  assert.deepEqual(
    emptyConfirmed.get("sales_history")?.stages?.publish,
    count("COMPLETED", 0, 0),
  );

  // 3. All-skipped on new pin while 4 records of an earlier pin stay published -> COMPLETED (0/0),
  //    because prepare and transform do not count those 4 either.
  salesPub = pubStatus("Sales History", "sales_history", 4, {
    stage: "unchanged",
    pinCursor: 0,
    mined: { records: 0, published: 0, pinCursor: 0 },
    pending: undefined,
    last: {
      pr: "https://github.com/elephant-xyz/atlas/pull/9",
      cid: "bafy-sales_history",
      snapshotHash: "hash-sales_history",
      configCommit: COMMIT_B,
      slotCount: 4,
      publishedAt: Date.now(),
    },
  });
  const preservedPrior = await runOnce();
  assert.equal(preservedPrior.get("sales_history")?.status, "COMPLETED");
  assert.deepEqual(
    preservedPrior.get("sales_history")?.stages?.publish,
    count("COMPLETED", 0, 0),
  );
});

test("rejections, blocks and retries preserve valid progress without exposing outcome details", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County", "Tax", "Sales History"],
      sources: {
        assessor: {
          list: "/tmp/pinal-parcels.csv",
          pacing: { minGapMs: 1500, concurrency: 1 },
        },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
    sacramento: {
      enabled: true,
      owner: "studio",
      state: "CA",
      hosts: ["services1.arcgis.com", "services5.arcgis.com"],
      dataGroups: ["Property Improvement"],
      sources: {
        permits_services1: {
          hosts: ["services1.arcgis.com"],
          list: "/tmp/sac1.csv",
        },
        permits_services5: {
          hosts: ["services5.arcgis.com"],
          list: "/tmp/sac5.csv",
        },
      },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
    hillsborough: {
      enabled: true,
      owner: "studio",
      state: "FL",
      hosts: ["services.arcgis.com"],
      dataGroups: ["County"],
      sources: { hcpa_parcels: { hosts: ["services.arcgis.com"] } },
      assembly: { parcels: { params: { tax_year: 2026 } } },
      publish: {
        enabled: true,
        dryRun: false,
        atlasRepo: "elephant-xyz/atlas",
      },
    },
  });
  const pinalCfg = cfg.counties.pinal;
  const sacCfg = cfg.counties.sacramento;
  const hillCfg = cfg.counties.hillsborough;
  assert.ok(pinalCfg.dataGroups && sacCfg.dataGroups && hillCfg.dataGroups);

  const pPlan = pinalPlan(COMMIT_A);
  const sacPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: { mode: "direct", host: "services1.arcgis.com" },
      permits_services5: { mode: "direct", host: "services5.arcgis.com" },
    },
    datasets: {
      permits_services1: { sources: ["permits_services1"] },
      permits_services5: { sources: ["permits_services5"] },
    },
    transforms: {
      permits_services1: { dataset: "permits_services1" },
      permits_services5: { dataset: "permits_services5" },
    },
    publications: {
      "Property Improvement": ["permits_services1", "permits_services5"],
    },
  };
  const hillPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County"],
    sources: { hcpa_parcels: { mode: "bulk", host: "services.arcgis.com" } },
    datasets: {
      parcels: { sources: ["hcpa_parcels"], assemble: "by_parcel" },
    },
    transforms: { county: { dataset: "parcels" } },
    publications: { County: ["county"] },
  };

  let pinalCountyCounts = { completed: 6, skipped: 2, rejected: 2 };
  let pinalCountyPub = pubStatus("County", "county", 6);
  let sacS1Counts: Partial<TransformCounts> = { completed: 5 };
  let sacS5Counts: Partial<TransformCounts> = {
    completed: 2,
    skipped: 1,
    rejected: 2,
  };
  let sacS5Tw: TransformWorkerStatus = { pendingRetries: 0 };
  let hillCounts = { completed: 70, skipped: 20, rejected: 10 };
  let hillPub = pubStatus("County", "county", 70);

  const runOnce = async () => {
    const ingress = fakeIngress((path, init) => {
      if (path === "/HarvestFleet/studio/status")
        return {
          counties: {
            pinal: "assigned",
            sacramento: "assigned",
            hillsborough: "assigned",
          },
        };
      if (path === "/HarvestFleet/studio/pinnedPlan") {
        const name = JSON.parse(String(init.body));
        if (name === "pinal")
          return {
            plan: pPlan,
            fingerprint: planFingerprint("pinal", pinalCfg),
          };
        if (name === "sacramento")
          return {
            plan: sacPlan,
            fingerprint: planFingerprint("sacramento", sacCfg),
          };
        if (name === "hillsborough")
          return {
            plan: hillPlan,
            fingerprint: planFingerprint("hillsborough", hillCfg),
          };
      }
      if (path === "/SourceWorker/pinal~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 10,
          prepared: 10,
          listDone: true,
        };
      if (
        path === "/SourceWorker/sacramento~permits_services1/status" ||
        path === "/SourceWorker/sacramento~permits_services5/status"
      )
        return {
          sourceId: path.split("~")[1].split("/")[0],
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 5,
          prepared: 5,
          listDone: true,
        };
      if (path === "/SourceWorker/hillsborough~hcpa_parcels/status")
        return {
          sourceId: "hcpa_parcels",
          mode: "bulk",
          configCommit: COMMIT_A,
          expected: 1,
          prepared: 1,
          bulkDone: true,
        };
      if (path.startsWith("/SitePacer/")) return IDLE_SITE;
      if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
        return trackerFor(pPlan, "parcel_detail", 10, {
          county: pinalCountyCounts,
          tax: { completed: 3, blocked: 1, ready: 6 },
          sales_history: { completed: 8, skipped: 2 },
        });
      if (path === `/DatasetTracker/06067~permits_services1~${COMMIT_A}/status`)
        return trackerFor(sacPlan, "permits_services1", 5, {
          permits_services1: sacS1Counts,
        });
      if (path === `/DatasetTracker/06067~permits_services5~${COMMIT_A}/status`)
        return trackerFor(sacPlan, "permits_services5", 5, {
          permits_services5: sacS5Counts,
        });
      if (path === `/DatasetTracker/12057~parcels~${COMMIT_A}/status`)
        return trackerFor(
          hillPlan,
          "parcels",
          100,
          { county: hillCounts },
          {
            assembly: {
              assembler: "by_parcel",
              status: "completed",
              attempts: 1,
              updatedAt: Date.now(),
              completedAt: Date.now(),
            },
            assemblyReady: true,
          },
        );
      if (path === `/DatasetAssembler/12057~parcels~${COMMIT_A}/status`)
        return {
          attempts: 1,
          phase: "done",
          declaredCount: 100,
          committedRecords: 100,
        };
      if (
        path === `/TransformWorker/04021~parcel_detail~tax~${COMMIT_A}/status`
      )
        return {
          blocked: {
            reason: "INCOMPATIBLE_HANDLER",
            archiveId: "s-" + "9".repeat(64),
            blockedAt: Date.now(),
          },
          pendingRetries: 0,
          lastError: "blocked: INCOMPATIBLE_HANDLER private-secret-token",
        };
      if (
        path ===
        `/TransformWorker/06067~permits_services5~permits_services5~${COMMIT_A}/status`
      )
        return sacS5Tw;
      if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
      if (path === "/SharedPublisher/04021~county/status")
        return pinalCountyPub;
      if (path === "/SharedPublisher/04021~tax/status")
        return pubStatus("Tax", "tax", 3);
      if (path === "/SharedPublisher/04021~sales_history/status")
        return pubStatus("Sales History", "sales_history", 8);
      if (path === "/SharedPublisher/06067~property_improvement/status")
        return pubStatus("Property Improvement", "property_improvement", 7);
      if (path === "/SharedPublisher/12057~county/status") return hillPub;
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    for (const item of ingress.sent) {
      assert.ok(!item.raw.includes("INCOMPATIBLE_HANDLER"));
      assert.ok(!item.raw.includes("s-" + "9".repeat(64)));
      assert.ok(!item.raw.includes("private-secret-token"));
    }
    return new Map(
      ingress.sent.map((s) => [
        `${s.beat.county}:${s.beat.data_group}`,
        s.beat,
      ]),
    );
  };

  // 1. Pinal County (settled with 2 rejected): COMPLETED at 6/10, upload/publish 6/6 COMPLETED;
  //    Pinal Tax (blocked): BLOCKED (one paused record), upload/publish 3/10 RUNNING;
  //    Pinal Sales History (mixed skip): COMPLETED (8/10 transform, 8/8 publish) — isolated!
  //    Sacramento multi-producer (5 + 2 completed, 1 skipped, 2 rejected): COMPLETED, upload/publish 7/7 COMPLETED;
  //    Hillsborough assembled (70 completed, 20 skipped, 10 rejected): COMPLETED, upload/publish 70/70 COMPLETED.
  const first = await runOnce();
  const pCounty = first.get("04021:county")!;
  assert.equal(pCounty.status, "COMPLETED");
  assert.deepEqual(pCounty.stages?.transform, count("COMPLETED", 10, 6));
  assert.deepEqual(pCounty.stages?.upload, count("COMPLETED", 6, 6));
  assert.deepEqual(pCounty.stages?.publish, count("COMPLETED", 6, 6));

  const pTax = first.get("04021:tax")!;
  assert.equal(pTax.status, "BLOCKED");
  assert.deepEqual(pTax.stages?.transform, count("BLOCKED", 10, 3));
  assert.deepEqual(pTax.stages?.publish, count("RUNNING", 10, 3));

  const pSales = first.get("04021:sales_history")!;
  assert.equal(pSales.status, "COMPLETED");
  assert.deepEqual(pSales.stages?.transform, count("COMPLETED", 10, 8));
  assert.deepEqual(pSales.stages?.publish, count("COMPLETED", 8, 8));

  const sac = first.get("06067:property_improvement")!;
  assert.equal(sac.status, "COMPLETED");
  assert.deepEqual(sac.stages?.transform, count("COMPLETED", 10, 7));
  assert.deepEqual(sac.stages?.publish, count("COMPLETED", 7, 7));

  const hill = first.get("12057:county")!;
  assert.equal(hill.status, "COMPLETED");
  assert.deepEqual(hill.stages?.transform, count("COMPLETED", 100, 70));
  assert.deepEqual(hill.stages?.publish, count("COMPLETED", 70, 70));

  // 2. All-rejected group with empty publisher MUST stay RUNNING (upload/publish RUNNING 0/0, never emptyComplete);
  //    a retry that is due on Sacramento is unfinished work, so it stays RUNNING;
  //    Hillsborough settling its 10 rejections (80 completed, 20 skipped) becomes COMPLETED (80/80 publish).
  pinalCountyCounts = { completed: 0, skipped: 0, rejected: 10 };
  pinalCountyPub = pubStatus("County", "county", 0, {
    stage: "empty",
    pending: undefined,
    lastBuild: undefined,
  });
  sacS5Counts = { completed: 2, skipped: 2, failed: 1 };
  sacS5Tw = { pendingRetries: 1 };
  hillCounts = { completed: 80, skipped: 20, rejected: 0 };
  hillPub = pubStatus("County", "county", 80);

  const second = await runOnce();
  const allRejected = second.get("04021:county")!;
  assert.equal(allRejected.status, "RUNNING");
  assert.deepEqual(allRejected.stages?.transform, count("COMPLETED", 10, 0));
  assert.equal(allRejected.stages?.upload?.status, "RUNNING");
  assert.equal(allRejected.stages?.publish?.status, "RUNNING");

  const sacRetry = second.get("06067:property_improvement")!;
  assert.equal(sacRetry.status, "RUNNING");
  assert.equal(sacRetry.stages?.transform?.status, "RUNNING");

  const hillDone = second.get("12057:county")!;
  assert.equal(hillDone.status, "COMPLETED");
  assert.equal(hillDone.stages?.transform?.status, "COMPLETED");
  assert.equal(hillDone.stages?.publish?.status, "COMPLETED");
  assert.equal(countStage(hillDone.stages?.publish).expected_count, 80);

  // 3. One producer has only a backed-off retry left: the group keeps RUNNING while its
  //    sibling producer still has work, and BLOCKS once that is done too.
  sacS1Counts = { completed: 2, ready: 3 };
  sacS5Counts = { completed: 4, failed: 1 };
  sacS5Tw = { pendingRetries: 1, nextRetryAt: Date.now() + 60000 };
  const sibling = (await runOnce()).get("06067:property_improvement")!;
  assert.equal(sibling.status, "RUNNING");
  assert.deepEqual(sibling.stages?.transform, count("RUNNING", 10, 6));
  sacS1Counts = { completed: 5 };
  const retryOnly = (await runOnce()).get("06067:property_improvement")!;
  assert.equal(retryOnly.status, "BLOCKED");
  assert.deepEqual(retryOnly.stages?.transform, count("BLOCKED", 10, 9));
});

test("record outcomes never block a group whose mining can still advance", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      ...pinalCountyCfg("/tmp/pinal-parcels.csv"),
    },
  });
  const c = cfg.counties.pinal;
  assert.ok(c.dataGroups);
  const plan = pinalPlan(COMMIT_A);
  const beatFor = async (
    counts: Partial<TransformCounts>,
    worker: Partial<TransformWorkerStatus> = {},
    source: Record<string, unknown> = {},
  ) => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/pinnedPlan")
        return { plan, fingerprint: planFingerprint("pinal", c) };
      if (path === "/SourceWorker/pinal~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 10,
          prepared: 6,
          running: true,
          ...source,
        };
      if (path.startsWith("/DatasetTracker/"))
        return trackerFor(plan, "parcel_detail", 6, { county: counts });
      if (path.startsWith("/TransformWorker/"))
        return { pendingRetries: 0, ...worker };
      return undefined;
    });
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    return ingress.sent[0].beat;
  };

  const rejected = await beatFor({ completed: 3, rejected: 2, ready: 1 });
  assert.equal(rejected.status, "RUNNING");
  assert.deepEqual(rejected.stages?.transform, count("RUNNING", 10, 3));

  // A record waiting out its own backoff holds up neither its siblings nor acquisition.
  const waiting = {
    pendingRetries: 1,
    retryOverflow: true,
    nextRetryAt: Date.now() + 60000,
    lastError: "retryable: TEMPORARY_UNAVAILABLE",
  };
  const finished = { prepared: 6, expected: 6, listDone: true, running: false };
  const siblings = await beatFor(
    { completed: 3, failed: 1, ready: 2 },
    waiting,
    finished,
  );
  assert.equal(siblings.status, "RUNNING");
  assert.equal(siblings.stages?.transform?.status, "RUNNING");
  const acquiring = await beatFor({ completed: 5, failed: 1 }, waiting);
  assert.equal(acquiring.status, "RUNNING");
  assert.equal(acquiring.stages?.transform?.status, "RUNNING");
  const caughtUp = await beatFor({ completed: 4, rejected: 2 });
  assert.equal(caughtUp.status, "RUNNING");
  assert.equal(caughtUp.stages?.transform?.status, "RUNNING");

  // Once only backed-off retries are left, nothing advances until one is due.
  const onlyRetries = { completed: 5, failed: 1 };
  const held = await beatFor(onlyRetries, waiting, finished);
  assert.equal(held.status, "BLOCKED");
  assert.deepEqual(held.stages?.transform, count("BLOCKED", 6, 5));
  const due = await beatFor(
    onlyRetries,
    { ...waiting, nextRetryAt: Date.now() - 1 },
    finished,
  );
  assert.equal(due.status, "RUNNING");
  assert.equal(due.stages?.transform?.status, "RUNNING");

  // A paused branch and a source hold still block, each on its own stage.
  const paused = await beatFor({ completed: 3, blocked: 1, ready: 2 });
  assert.equal(paused.status, "BLOCKED");
  assert.equal(paused.stages?.transform?.status, "BLOCKED");
  const sourceHold = await beatFor(
    { completed: 3, rejected: 2, ready: 1 },
    {},
    { blockedUntil: Date.now() + 60000 },
  );
  assert.equal(sourceHold.status, "BLOCKED");
  assert.equal(sourceHold.stages?.prepare?.status, "BLOCKED");
  assert.equal(sourceHold.stages?.transform?.status, "RUNNING");
});

test("a county whose progress is still being moved reports its last state, never done and never zero", async () => {
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      ...pinalCountyCfg("/tmp/pinal-parcels.csv", undefined, {
        dataGroups: ["County"],
      }),
    },
  });
  const c = cfg.counties.pinal;
  assert.ok(isSharedInputCounty(c));
  const plan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County"],
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  };
  const beatWith = async (
    overrides: Record<string, unknown> = {},
    counts: Partial<TransformCounts> = { completed: 6 },
    migrated = false,
  ) => {
    const statuses: Record<string, unknown> = {
      "/HarvestFleet/studio/pinnedPlan": {
        plan,
        fingerprint: planFingerprint("pinal", c),
      },
      "/SourceWorker/pinal~assessor/status": {
        sourceId: "assessor",
        mode: "direct",
        configCommit: COMMIT_A,
        expected: 6,
        prepared: 6,
        listDone: true,
      },
      [`/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`]: trackerFor(
        plan,
        "parcel_detail",
        6,
        { county: counts },
      ),
      [`/TransformWorker/04021~parcel_detail~county~${COMMIT_A}/status`]: {
        pendingRetries: 0,
      },
      "/SharedPublisher/04021~county/status": pubStatus("County", "county", 6),
      ...overrides,
    };
    const ingress = fakeIngress((path) => statuses[path], undefined, migrated);
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.equal(ingress.sent.length, 1);
    return ingress.sent[0].beat;
  };

  // The same finished county: done once migrated, still running before.
  assert.equal((await beatWith({}, undefined, true)).status, "COMPLETED");
  const moving = await beatWith();
  assert.equal(moving.status, "RUNNING");
  for (const stage of ["transform", "upload", "publish"] as const)
    assert.deepEqual(moving.stages?.[stage], count("RUNNING", 6, 6));
  assert.equal(
    (await beatWith({}, { completed: 5, blocked: 1 })).status,
    "BLOCKED",
  );

  // An old store that does not answer leaves the counts out.
  for (const missing of [
    `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`,
    "/SourceWorker/pinal~assessor/status",
  ]) {
    const beat = await beatWith({ [missing]: undefined });
    assert.equal(beat.status, "RUNNING", missing);
    assert.equal(beat.stages, undefined, missing);
  }
});

test("a county whose database cannot be read is blocked and reports no counts", async (t) => {
  const root = await tmpRoot(t, "hb-broken-db-");
  const cfg = makeSharedConfig({
    pinal: {
      enabled: true,
      owner: "studio",
      ...pinalCountyCfg("/tmp/pinal-parcels.csv"),
    },
  });
  const c = cfg.counties.pinal;
  assert.ok(isSharedInputCounty(c));
  await mkdir(join(root, "counties"));
  await writeFile(join(root, "counties", "04021.sqlite"), "not a database");
  const ingress = fakeIngress((path) =>
    path === "/HarvestFleet/studio/pinnedPlan"
      ? {
          plan: pinalPlan(COMMIT_A),
          fingerprint: planFingerprint("pinal", c),
        }
      : undefined,
  );
  await heartbeats(
    "http://ingress",
    async () => cfg,
    countyDbs(root),
    ingress.send,
  )();
  assert.ok(ingress.sent.length > 0);
  for (const { beat } of ingress.sent) {
    assert.equal(beat.status, "BLOCKED");
    assert.equal(beat.stages, undefined);
  }
});

test(
  "real Restate end-to-end: structured outcomes visibility across all-skipped, mixed/rejected/exhausted, blocked sibling, exact reasons, secret-free heartbeats, and operator reprocess",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "shared-hb-outcomes-restate-"));
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      root,
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });
    markMigrated(root, PINAL);

    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\nP-1\nP-2\nP-3\n");

    let fixCounty = false;
    let fixTax = false;
    const baseCli = fakePublishCli(
      pinalPlanReport(COMMIT_A, ["County", "Tax", "Sales History"]),
    );
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => JSON.parse(row).parcel_id);
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        const inputZip = cliFlag(args, "--input-zip");
        const parcel = (await readFile(inputZip, "utf8")).trim();
        const dataGroup =
          tid === "property"
            ? "County"
            : tid === "taxes"
              ? "Tax"
              : "Sales History";
        const meta = {
          transform: tid,
          dataset: "parcels",
          dataGroup,
          state: "AZ",
          county: "pinal",
          commit: COMMIT_A,
        };
        const outcomeRule: ["skipped" | "rejected" | "blocked", string] | null =
          tid === "sales"
            ? ["skipped", "NO_QUALIFYING_SALE"]
            : tid === "property" && !fixCounty && parcel === "P-2"
              ? ["rejected", "NO_HOUSE_NUMBER"]
              : tid === "taxes" && parcel === "P-2" && !fixTax
                ? ["blocked", "INCOMPATIBLE_HANDLER"]
                : tid === "taxes" && parcel === "P-3"
                  ? ["skipped", "NO_TAX_DUE"]
                  : null;
        if (outcomeRule)
          return fakeTransformOutcomeReport({
            ...meta,
            inputZip,
            outcome: outcomeRule[0],
            reason: outcomeRule[1],
          });
        if (tid === "property" && !fixCounty && parcel === "P-3")
          return {
            ok: false,
            report: { error: "private crash diagnostic for P-3" },
          };
        await writeFile(
          cliFlag(args, "--output-zip"),
          `valid:${tid}:${parcel}`,
        );
        return fakeTransformReport(meta);
      }
      return baseCli.cli(args, timeout, env);
    };

    const atlasFixture = fakeAtlas();
    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        heartbeat: {
          ipAddress: "203.0.113.7",
        },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            generation: 1,
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County", "Tax", "Sales History"],
            retryMs: 1000,
            sources: {
              assessor: {
                list: listPath,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
            },
            publish: {
              enabled: true,
              dryRun: false,
              atlasRepo: "elephant-xyz/atlas",
              schedule: { cron: "0 0 1 1 *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 250,
      serviceOptions: {
        root,
        gate: openGate,
        resolve: async () => ({ cli, version: "2.12.0-restate" }),
        atlas: atlasFixture.atlas,
      },
    });

    const inspect = ingressPoster(ingress);

    const db = openCountyDb(root, "04021");
    t.after(() => db.$client.close());
    const outcomes = (transformId: string) =>
      db
        .select()
        .from(steps)
        .where(eq(steps.transformId, transformId))
        .orderBy(steps.status, steps.reason)
        .all();
    const summary = (transformId: string) =>
      outcomes(transformId).map((s) => s.reason ?? s.status);
    const settle = async (expected: Record<string, string[]>) => {
      const now = () =>
        Object.fromEntries(
          Object.keys(expected).map((id) => [id, summary(id)]),
        );
      for (let i = 0; i < 120; i++) {
        if (isDeepStrictEqual(now(), expected)) break;
        await wait(150);
      }
      assert.deepEqual(now(), expected);
    };
    await settle({
      sales: Array(3).fill("NO_QUALIFYING_SALE"),
      property: ["completed", "NO_HOUSE_NUMBER", "RETRY_EXHAUSTED"],
      taxes: ["INCOMPATIBLE_HANDLER", "completed", "NO_TAX_DUE"],
    });
    const [, noHouse, exhausted] = outcomes("property");
    assert.equal(exhausted.unknownAttempts, 3);
    assert.match(exhausted.lastError ?? "", /private crash diagnostic for P-3/);
    const noHouseArc = noHouse.archiveId;
    const exhaustedArc = exhausted.archiveId;
    const blockedArc = outcomes("taxes")[0].archiveId;

    const hbSink = fakeHbSink();
    const load = () => appliedSettings(configPath);
    const beat = heartbeats(ingress, load, countyDbs(root), hbSink.send);

    const assertNoLeaks = () => {
      for (const item of hbSink.sent) {
        for (const forbidden of [
          "NO_QUALIFYING_SALE",
          "NO_HOUSE_NUMBER",
          "RETRY_EXHAUSTED",
          "INCOMPATIBLE_HANDLER",
          "NO_TAX_DUE",
          "private crash diagnostic",
          noHouseArc,
          exhaustedArc,
          blockedArc,
        ])
          assert.ok(
            !item.raw.includes(forbidden),
            `Heartbeat leaked forbidden token: ${forbidden}`,
          );
      }
    };

    // Before Sales History publisher runs -> RUNNING (0/0), never premature COMPLETED.
    await beat();
    assertNoLeaks();
    const beforePub = new Map(
      hbSink.sent.map((x) => [x.beat.data_group, x.beat]),
    );
    assert.equal(beforePub.get("sales_history")?.status, "RUNNING");
    assert.deepEqual(
      beforePub.get("sales_history")?.stages?.transform,
      count("COMPLETED", 3, 0),
    );

    // Run publishers for all three groups: Sales History settles empty (no Atlas PR!), County publishes 1, Tax publishes 1.
    const salesPub = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~sales_history/run",
      {},
    );
    assert.equal(salesPub?.stage, "empty");
    const countyPub = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/run",
      {},
    );
    assert.equal(countyPub?.stage, "published");
    assert.equal(countyPub?.counts.activeSlots, 1);
    const taxPub = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~tax/run",
      {},
    );
    assert.equal(taxPub?.stage, "published");
    assert.equal(taxPub?.counts.activeSlots, 1);
    assert.equal(atlasFixture.proposals.length, 2); // County + Tax ONLY; zero fake PR for all-skipped Sales History!

    hbSink.sent.length = 0;
    await beat();
    assertNoLeaks();
    const mid = new Map(hbSink.sent.map((x) => [x.beat.data_group, x.beat]));
    assert.equal(mid.get("sales_history")?.status, "COMPLETED");
    assert.equal(
      mid.get("sales_history")?.stages?.publish?.status,
      "COMPLETED",
    );
    assert.equal(mid.get("county")?.status, "COMPLETED");
    assert.deepEqual(
      mid.get("county")?.stages?.transform,
      count("COMPLETED", 3, 1),
    );
    assert.equal(mid.get("county")?.stages?.publish?.status, "COMPLETED");
    assert.equal(mid.get("tax")?.status, "BLOCKED");
    assert.deepEqual(mid.get("tax")?.stages?.transform, count("BLOCKED", 3, 1));
    assert.equal(mid.get("tax")?.stages?.publish?.status, "RUNNING");

    // Operator fixes handlers and explicitly reprocesses Tax (blocked) and County (2 rejected).
    fixTax = true;
    fixCounty = true;
    await inspect<TransformReprocessResult>(
      `/TransformWorker/${transformWorkerKey("04021", "parcels", "taxes", COMMIT_A)}/reprocess`,
      reprocessReq(blockedArc, "restate-reprocess-tax-1", {
        expectedStatus: "blocked",
        expectedReason: "INCOMPATIBLE_HANDLER",
      }),
    );
    await inspect<TransformReprocessResult>(
      `/TransformWorker/${transformWorkerKey("04021", "parcels", "property", COMMIT_A)}/reprocess`,
      reprocessReq(noHouseArc, "restate-reprocess-county-1", {
        expectedReason: "NO_HOUSE_NUMBER",
      }),
    );
    await inspect<TransformReprocessResult>(
      `/TransformWorker/${transformWorkerKey("04021", "parcels", "property", COMMIT_A)}/reprocess`,
      reprocessReq(exhaustedArc, "restate-reprocess-county-2", {
        expectedReason: "RETRY_EXHAUSTED",
      }),
    );

    // Reprocessing clears the old reasons, and finished inputs are deleted.
    await settle({
      property: Array(3).fill("completed"),
      taxes: ["completed", "completed", "NO_TAX_DUE"],
    });
    const cleaned = () =>
      db
        .select()
        .from(records)
        .all()
        .every((r) => r.cleanupPhase === "deleted");
    for (let i = 0; i < 80 && !cleaned(); i++) await wait(150);
    assert.ok(cleaned());

    await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/run",
      {},
    );
    await inspect<SharedPublisherStatus>("/SharedPublisher/04021~tax/run", {});

    hbSink.sent.length = 0;
    await beat();
    assertNoLeaks();
    const finalBeats = new Map(
      hbSink.sent.map((x) => [x.beat.data_group, x.beat]),
    );
    assert.equal(finalBeats.get("county")?.status, "COMPLETED");
    assert.deepEqual(
      finalBeats.get("county")?.stages?.publish,
      count("COMPLETED", 3, 3),
    );
    assert.equal(finalBeats.get("tax")?.status, "COMPLETED");
    assert.deepEqual(
      finalBeats.get("tax")?.stages?.transform,
      count("COMPLETED", 3, 2),
    );
    assert.deepEqual(
      finalBeats.get("tax")?.stages?.publish,
      count("COMPLETED", 2, 2),
    );
    assert.equal(finalBeats.get("sales_history")?.status, "COMPLETED");
    assert.deepEqual(
      finalBeats.get("sales_history")?.stages?.publish,
      count("COMPLETED", 0, 0),
    );
  },
);

test("real SharedPublisher + heartbeat: same-pin replacement rejection/reprocess and stale-pin all-skipped preserve coverage proof and pin guards", async (t) => {
  const env = await setupRealPublisherHeartbeat(t);
  await env.reconcile();

  // 1. Publish parcel 100 v1 on COMMIT_A -> 1/1 COMPLETED.
  await env.seedOutput({ runId: "r1", recordKey: "100", payload: "parcel-v1" });
  assert.equal((await env.runPublisher()).stage, "published");
  assert.equal((await env.beatOnce()).status, "COMPLETED");

  // 2. Replacement attempt is rejected -> transform settles (1 completed, 1 rejected), publish stays 1/1 COMPLETED, overall COMPLETED.
  env.setExpectedRecords(2);
  env.setExtraOutcomes({ rejected: 1 });
  const rejBeat = await env.beatOnce();
  assert.equal(rejBeat.status, "COMPLETED");
  assert.deepEqual(rejBeat.stages?.transform, count("COMPLETED", 2, 1));
  assert.deepEqual(rejBeat.stages?.publish, count("COMPLETED", 1, 1));

  // 3. Reprocess moves rejected -> ready, then replacement v2 completes -> stays RUNNING until publisher ingests & publishes v2 -> 1/1 COMPLETED.
  env.setExtraOutcomes({ ready: 1 });
  assert.equal((await env.beatOnce()).status, "RUNNING");
  env.setExtraOutcomes({});
  await env.seedOutput({ runId: "r2", recordKey: "100", payload: "parcel-v2" });
  const prePub = await env.beatOnce();
  assert.equal(prePub.status, "RUNNING");
  assert.equal(prePub.stages?.publish?.status, "RUNNING");
  assert.equal((await env.runPublisher()).stage, "published");
  const postPub = await env.beatOnce();
  assert.equal(postPub.status, "COMPLETED");
  assert.deepEqual(postPub.stages?.publish, count("COMPLETED", 1, 1));

  // 4. Repin to COMMIT_B where all records are skipped: stale publisher pin MUST stay RUNNING;
  //    once publisher runs on COMMIT_B it confirms unchanged -> COMPLETED with nothing of this pin to publish.
  const db = openCountyDb(env.root, "04021");
  t.after(() => db.$client.close());
  db.delete(publications).run();
  await env.repin(COMMIT_B, 2);
  env.setExpectedRecords(2);
  env.setExtraOutcomes({ completed: 0, skipped: 2 });
  const staleSkip = await env.beatOnce();
  assert.equal(staleSkip.status, "RUNNING");
  assert.deepEqual(staleSkip.stages?.transform, count("COMPLETED", 2, 0));
  assert.equal(staleSkip.stages?.publish?.status, "RUNNING");

  // Just after the switch nothing has been built on COMMIT_B yet.
  await env.stopPublisherAfter(/^count-outputs$/);
  const switching = await env.beatOnce();
  assert.equal(switching.status, "RUNNING");
  assert.deepEqual(Object.keys(switching.stages!), ["prepare", "transform"]);

  assert.equal((await env.runPublisher()).stage, "unchanged");
  const syncedSkip = await env.beatOnce();
  assert.equal(syncedSkip.status, "COMPLETED");
  assert.deepEqual(syncedSkip.stages?.publish, count("COMPLETED", 0, 0));

  // 5. Rejections and no valid output of this pin: older published slots do not make it complete.
  env.setExtraOutcomes({ completed: 0, skipped: 1, rejected: 1 });
  const onlyRejected = await env.beatOnce();
  assert.equal(onlyRejected.status, "RUNNING");
  assert.deepEqual(onlyRejected.stages?.publish, count("RUNNING", 0, 0));
});

test("README shared-mode YAML examples validate, and hcpa_sales params.url", async () => {
  const readme = await readFile(join(process.cwd(), "README.md"), "utf8");
  const startIdx = readme.indexOf("### Configuration examples");
  const endIdx = readme.indexOf("### Identity,", startIdx);
  assert.ok(startIdx >= 0 && endIdx > startIdx);
  const yamlBlocks = [
    ...readme.slice(startIdx, endIdx).matchAll(/```yaml\n([\s\S]*?)```/g),
  ].map((m) => m[1]);
  assert.equal(yamlBlocks.length, 3);

  const counties = new Map(
    yamlBlocks.map((block) => {
      const name = /^# counties\/(.+)\.yaml\n/.exec(block)![1];
      const config = checkConfig({
        nodeId: "studio",
        storage: {
          provider: "filesystem",
          root: "/var/lib/elephant-miner/storage",
        },
        counties: { [name]: { ...readYaml(block), enabled: true } },
      });
      return [name, config.counties[name]] as const;
    }),
  );
  assert.deepEqual(
    [...counties.keys()],
    ["pinal", "sacramento", "hillsborough"],
  );
  for (const [, c] of counties) {
    assert.ok(isSharedInputCounty(c));
    assert.equal(c.publish?.enabled, true);
    assert.equal(c.publish?.dryRun, false);
  }

  const hill = counties.get("hillsborough")!;
  assert.ok(isSharedInputCounty(hill));
  const sales = resolveSourceConfig(hill, "hcpa_sales");
  assert.deepEqual(Object.keys(sales.params), ["url"]);
  assert.match(
    String(sales.params.url),
    /^https:\/\/downloads\.hcpafl\.org\/allsales_.*\.zip$/i,
  );
});

test("two counties on one host report a source each", async () => {
  const host = "services1.arcgis.com";
  const on = (enabled: boolean, state: string) => ({
    enabled,
    owner: "studio",
    state,
    hosts: [host],
    dataGroups: ["County"],
    sources: { assessor: { list: "/tmp/parcels.csv" } },
  });
  for (const enabled of [true, false]) {
    const cfg = makeSharedConfig({
      pinal: on(enabled, "AZ"),
      sacramento: on(enabled, "CA"),
    });
    const ingress = fakeIngress(() => undefined);
    await heartbeats(
      "http://ingress",
      async () => cfg,
      ingress.countyDbs,
      ingress.send,
    )();
    assert.deepEqual(
      ingress.sent.map((s) => [s.beat.county, s.beat.source]),
      [
        ["04021", `https://${host}/?fips=04021`],
        ["06067", `https://${host}/?fips=06067`],
      ],
    );
  }
});
