import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  isSharedInputCounty,
  readConfig,
  resolveAssemblyConfig,
  resolveSourceConfig,
  type Config,
} from "../src/config.ts";
import { heartbeats, type Heartbeat } from "../src/heartbeat.ts";
import {
  planFingerprint,
  type CountyPlan,
  type PinnedCountyPlan,
} from "../src/county-plan.ts";
import {
  sourceArchiveKey,
  type DatasetTrackerStatus,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import type { AtlasClient, Cli, CountyPage } from "../src/mortgage-publish.ts";
import { publicationHandoffKey } from "../src/publication-handoff.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import type { TransformWorkerStatus } from "../src/dataset-dispatch.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  fakePublishCli,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  writeOwner,
} from "./shared-input-harness.ts";

const HB_URL = "https://hb.example.org/invocations";
const IDLE_SITE = { leases: {}, next: 0, day: 1, count: 1 };

function makeSharedConfig(counties: Record<string, unknown>): Config {
  return readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test-shared-hb" },
      heartbeat: { url: HB_URL, ipAddress: "203.0.113.7" },
      counties,
    }),
  );
}

function fakeIngress(
  resolve: (path: string, init: RequestInit) => unknown,
  onBeat?: (
    beat: Heartbeat,
    init: RequestInit,
  ) => Response | Promise<Response> | void,
) {
  const paths: string[] = [];
  const sent: {
    headers: Record<string, string>;
    raw: string;
    beat: Heartbeat;
  }[] = [];
  const send = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const path = new URL(url).pathname;
      paths.push(path);
      const value = resolve(path, init);
      return value === undefined
        ? new Response("not found", { status: 404 })
        : Response.json(value);
    }
    const raw = String(init.body);
    const beat = JSON.parse(raw).input as Heartbeat;
    sent.push({
      headers: init.headers as Record<string, string>,
      raw,
      beat,
    });
    return (await onBeat?.(beat, init)) ?? Response.json({});
  }) as typeof fetch;
  return { send, paths, sent };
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
    },
    ...overrides,
  };
}

function trackerFor(
  plan: CountyPlan,
  datasetId: string,
  readyRecords: number,
  transforms: DatasetTrackerStatus["counts"]["transforms"],
  extra: Partial<DatasetTrackerStatus> = {},
): DatasetTrackerStatus {
  const ds = plan.datasets[datasetId];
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
    counts: { readyRecords, transforms },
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
    "secret-k",
    ingress.send,
  )();
  assert.equal(res.length, 3);
  for (const item of ingress.sent) {
    assert.equal(item.headers["x-api-key"], "secret-k");
  }

  const byGroup = new Map(ingress.sent.map((s) => [s.beat.data_group, s.beat]));
  assert.deepEqual(byGroup.get("county"), {
    ip_address: "203.0.113.7",
    data_group: "county",
    source: "https://assessor.pinal.example.org/",
    county: "04021",
    status: "COMPLETED",
    stages: {
      prepare: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
      transform: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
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
  assert.deepEqual(byGroup.get("sales history"), {
    ...byGroup.get("county")!,
    data_group: "sales history",
  });
  assert.deepEqual(byGroup.get("tax"), {
    ip_address: "203.0.113.7",
    data_group: "tax",
    source: "https://assessor.pinal.example.org/",
    county: "04021",
    status: "BLOCKED",
    stages: {
      prepare: {
        status: "COMPLETED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 10,
      },
      transform: {
        status: "BLOCKED",
        progress_type: "COUNT",
        expected_count: 10,
        done_count: 8,
      },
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
  assert.equal(
    ingress.paths.filter(
      (p) => p === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`,
    ).length,
    1,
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

  const runOnce = async () => {
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status")
        return { counties: { sacramento: "assigned" } };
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
    await heartbeats("http://ingress", async () => cfg, "k", ingress.send)();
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
    data_group: "property improvement",
    source: "https://services1.arcgis.com/",
    county: "06067",
    status: "RUNNING",
    stages: {
      prepare: {
        status: "RUNNING",
        progress_type: "DATE",
        target_date: "2025-06-01T00:00:00Z",
        done_date: "2026-08-01T00:00:00Z",
      },
      transform: {
        status: "RUNNING",
        progress_type: "COUNT",
        expected_count: 50,
        done_count: 45,
      },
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
  assert.equal(steady.stages?.publish?.expected_count, 48);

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
    await heartbeats("http://ingress", async () => cfg, "k", ingress.send)();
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

  // 3. Assembly finished producing 500 records from 4 bulk ZIPs; 200 transformed so far.
  tracker = {
    ...tracker,
    counts: {
      readyRecords: 500,
      transforms: {
        county: { ready: 300, running: 0, failed: 0, completed: 200 },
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
  assert.deepEqual(midTransform.stages?.transform, {
    status: "RUNNING",
    progress_type: "COUNT",
    expected_count: 500,
    done_count: 200,
  });
  assert.equal(midTransform.stages?.publish?.expected_count, 500);
  assert.equal(midTransform.stages?.publish?.done_count, 0);

  // 4. All 500 transformed and live published -> COMPLETED.
  tracker = {
    ...tracker,
    counts: {
      readyRecords: 500,
      transforms: {
        county: { ready: 0, running: 0, failed: 0, completed: 500 },
      },
    },
  };
  pub = pubStatus("County", "county", 500);
  const done = await runOnce();
  assert.equal(done.status, "COMPLETED");
  assert.equal(done.stages?.transform?.expected_count, 500);
  assert.equal(done.stages?.transform?.done_count, 500);
  assert.equal(done.stages?.publish?.status, "COMPLETED");
  assert.equal(done.stages?.publish?.done_count, 500);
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
    await heartbeats("http://ingress", async () => cfg, "k", ingress.send)();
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
  let tracker: DatasetTrackerStatus | null = null;
  let pub: SharedPublisherStatus | null = null;

  const runOnce = async () => {
    const cfg = makeCfg();
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status") return fleetStatus;
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/pinal~assessor/status") return sw;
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
    await heartbeats("http://ingress", async () => cfg, "k", ingress.send)();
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
  assert.equal(stalePub.beat.stages?.upload?.done_count, 0);
  assert.equal(stalePub.beat.stages?.publish?.done_count, 0);

  // 6. Publisher on COMMIT_B with pinCursor < validatedWorks (7 < 10) -> RUNNING.
  pub = pubStatus("County", "county", 7, { activePin: COMMIT_B });
  const catchingUp = await runOnce();
  assert.equal(catchingUp.beat.status, "RUNNING");
  assert.equal(catchingUp.beat.stages?.publish?.expected_count, 10);
  assert.equal(catchingUp.beat.stages?.publish?.done_count, 7);

  // 7a. Count-only uploadedSlots without lastUpload proof does NOT claim upload COMPLETED.
  pub = {
    ...pub,
    stage: "failed",
    error: "CAR upload failed",
    pinCursor: 10,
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
  assert.equal(uploadFailedWithoutProof.beat.stages?.publish?.done_count, 7);

  // 7b. Upload succeeded (10/10 with lastUpload proof) then propose-pr failed -> upload COMPLETED, publish BLOCKED, overall BLOCKED.
  pub = {
    ...pub,
    error: "Atlas API 500",
    lastUpload: {
      snapshotHash: "hash-county-10",
      cid: "bafy-county-10",
      slots: 10,
      at: Date.now(),
      configCommit: COMMIT_B,
      pinCursor: 10,
    },
  };
  const uploadDoneProposalFailed = await runOnce();
  assert.equal(uploadDoneProposalFailed.beat.status, "BLOCKED");
  assert.equal(
    uploadDoneProposalFailed.beat.stages?.upload?.status,
    "COMPLETED",
  );
  assert.equal(uploadDoneProposalFailed.beat.stages?.upload?.done_count, 10);
  assert.equal(
    uploadDoneProposalFailed.beat.stages?.publish?.status,
    "BLOCKED",
  );
  assert.equal(uploadDoneProposalFailed.beat.stages?.publish?.done_count, 7);

  // 8. Dry run: upload and publish are STOPPED; overall completes once prepare+transform complete.
  dryRun = true;
  pub = pubStatus("County", "county", 10, {
    stage: "dry-run",
    activePin: COMMIT_B,
    pending: undefined,
    counts: {
      ingestedWorks: 10,
      activeSlots: 10,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
  });
  const dry = await runOnce();
  assert.equal(dry.beat.status, "COMPLETED");
  assert.equal(dry.beat.stages?.upload?.status, "STOPPED");
  assert.equal(dry.beat.stages?.publish?.status, "STOPPED");

  // 9. Flipping to live after dry-run or dry-run unchanged (no pending/last) -> RUNNING, NEVER COMPLETED!
  dryRun = false;
  assert.equal((await runOnce()).beat.status, "RUNNING");
  pub = { ...pub, stage: "unchanged" };
  const afterDryUnchanged = await runOnce();
  assert.equal(afterDryUnchanged.beat.status, "RUNNING");
  assert.equal(afterDryUnchanged.beat.stages?.upload?.done_count, 0);
  assert.equal(afterDryUnchanged.beat.stages?.publish?.done_count, 0);

  // 10. Blocked publisher (e.g., foreign CID without allowReplace) -> BLOCKED.
  pub = { ...pub, stage: "blocked", error: "already publishes a county group" };
  const blockedPub = await runOnce();
  assert.equal(blockedPub.beat.status, "BLOCKED");
  assert.equal(blockedPub.beat.stages?.publish?.status, "BLOCKED");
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

  const apiKey = "super-secret-hb-key-12345";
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
        if (beat.data_group === "sales history") throw Error("network reset");
      }
      return undefined;
    },
  );

  const beat = heartbeats(
    "http://ingress",
    async () => makeCfg(),
    apiKey,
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
    ["county", "tax", "sales history"],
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
    assert.ok(!item.raw.includes(apiKey));
    assert.ok(!item.raw.includes("secret_token"));
    assert.equal(item.beat.source, "https://assessor.pinal.example.org/");
  }

  // Beat 5 (disabled again): STOPPED sent once per group with the same planned source URL.
  enabled = false;
  ingress.sent.length = 0;
  const r5 = await beat();
  assert.equal(r5.length, 3);
  assert.ok(r5.every((x) => x.status === "STOPPED" && x.http === 200));
  assert.ok(
    ingress.sent.every(
      (x) => x.beat.source === "https://assessor.pinal.example.org/",
    ),
  );
  assert.deepEqual(await beat(), []);
});

const restateBinary = process.env.RESTATE_SERVER;

test(
  "real Restate end-to-end: shared-mode heartbeats and all operator inspection endpoints work across failed sibling, open vs merged PR, cleanup, and disable",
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
    const writeCfg = (enabled: boolean) =>
      writeFile(
        configPath,
        JSON.stringify({
          nodeId: "studio",
          storage: { provider: "filesystem", root },
          heartbeat: {
            url: "https://fake-hb.local/invocations",
            ipAddress: "203.0.113.7",
          },
          counties: {
            pinal: {
              enabled,
              owner: "studio",
              state: "AZ",
              hosts: ["app1.pinal.gov"],
              dataGroups: ["County", "Tax"],
              retryMs: 1000,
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
    await writeCfg(true);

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

    const inspect = async <T>(
      path: string,
      body?: unknown,
    ): Promise<T | null> => {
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

    for (let i = 0; i < 80; i++) {
      const tracker = await inspect<DatasetTrackerStatus>(
        `/DatasetTracker/04021~parcels~${COMMIT_A}/status`,
      );
      if (
        tracker?.counts.transforms.property?.completed === 1 &&
        (tracker?.counts.transforms.taxes?.failed ?? 0) === 1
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
    const taxTw = await inspect<TransformWorkerStatus>(
      `/TransformWorker/04021~parcels~taxes~${COMMIT_A}/status`,
    );
    assert.ok((taxTw?.pendingRetries ?? 0) >= 1);
    assert.match(taxTw?.lastError ?? "", /taxes failed/);

    let failedWork: TransformWorkPage | null = null;
    for (let i = 0; i < 20; i++) {
      failedWork = await inspect<TransformWorkPage>(
        `/DatasetTracker/04021~parcels~${COMMIT_A}/listTransformWork`,
        { transformId: "taxes", statuses: ["failed"], offset: 0, limit: 25 },
      );
      if (failedWork?.items.length === 1) break;
      await wait(50);
    }
    assert.equal(failedWork?.items.length, 1);
    const archiveId = failedWork!.items[0].archiveId;
    const retainedArchive = await inspect<InputArchiveStatus>(
      `/InputArchive/${archiveId}/status`,
    );
    assert.equal(retainedArchive?.cleanupEligible, false);
    assert.deepEqual(retainedArchive?.retainedBy, ["transform:parcels:taxes"]);
    assert.equal(retainedArchive?.cleanup.phase, "retained");

    const sent: Heartbeat[] = [];
    const load = async () => readConfig(await readFile(configPath, "utf8"));
    const sendWithFakeHb = (async (url: string, init: RequestInit) => {
      if (url === "https://fake-hb.local/invocations") {
        sent.push(JSON.parse(String(init.body)).input as Heartbeat);
        return Response.json({});
      }
      return fetch(url, init);
    }) as typeof fetch;
    const beat = heartbeats(ingress, load, "hb-key", sendWithFakeHb);

    await beat();
    const byGroup1 = new Map(sent.map((b) => [b.data_group, b]));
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
    for (let i = 0; i < 80; i++) {
      const arch = await inspect<InputArchiveStatus>(
        `/InputArchive/${archiveId}/status`,
      );
      if (arch?.cleanup.phase === "deleted") break;
      await wait(150);
    }
    const deletedArchive = await inspect<InputArchiveStatus>(
      `/InputArchive/${archiveId}/status`,
    );
    assert.equal(deletedArchive?.cleanupEligible, true);
    assert.deepEqual(deletedArchive?.retainedBy, []);
    assert.equal(deletedArchive?.cleanup.phase, "deleted");

    await inspect<SharedPublisherStatus>("/SharedPublisher/04021~tax/run", {});
    sent.length = 0;
    await beat();
    const byGroup2 = new Map(sent.map((b) => [b.data_group, b]));
    assert.equal(byGroup2.get("county")?.status, "COMPLETED");
    assert.equal(byGroup2.get("tax")?.status, "COMPLETED");

    await writeCfg(false);
    sent.length = 0;
    await beat();
    assert.deepEqual(sent.map((b) => [b.data_group, b.status]).sort(), [
      ["county", "STOPPED"],
      ["tax", "STOPPED"],
    ]);
    sent.length = 0;
    await beat();
    assert.equal(sent.length, 0);
  },
);

async function setupRealPublisherHeartbeat(
  t: TestContext,
  options?: {
    cliWrapper?: (
      base: ReturnType<typeof fakePublishCli>,
      planCommit: () => string,
    ) => Cli;
    atlas?: AtlasClient;
  },
) {
  const root = await mkdtemp(join(tmpdir(), "shared-hb-pub-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "pinal.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  let dryRun = false;
  let generation = 1;
  let activeCommit = COMMIT_A;
  const planReport = (commit: string) => ({
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "pinal", data_groups: ["County"] },
    version: 1,
    config_commit: commit,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcels: { sources: ["assessor"] } },
    transforms: { property: { dataset: "parcels" } },
    publications: { County: ["property"] },
  });

  const baseCli = fakePublishCli(planReport(COMMIT_A));
  const defaultCli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport(activeCommit) };
    return baseCli.cli(args, timeout, env);
  };
  const cli: Cli = options?.cliWrapper
    ? options.cliWrapper(
        { cli: defaultCli, uploads: baseCli.uploads },
        () => activeCommit,
      )
    : defaultCli;

  const pages = new Map<string, CountyPage>();
  const prState = new Map<string, "open" | "closed" | "merged">();
  const prBranch = new Map<string, string>();
  const proposals: Parameters<NonNullable<AtlasClient["propose"]>>[0][] = [];
  const defaultAtlas: AtlasClient = {
    page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
    propose: async (p) => {
      proposals.push(structuredClone(p));
      const existing = prBranch.get(p.branch);
      if (existing && prState.get(existing) === "open") return existing;
      const pr = `https://github.com/${p.repo}/pull/${proposals.length}`;
      prBranch.set(p.branch, pr);
      prState.set(pr, "open");
      return pr;
    },
    status: async (_repo, pr) => prState.get(pr) ?? "closed",
  };
  const atlas = options?.atlas ?? defaultAtlas;

  const makeCfg = () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        heartbeat: { url: HB_URL, ipAddress: "203.0.113.7" },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            generation,
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County"],
            retryMs: 1000,
            sources: {
              assessor: {
                list: listPath,
                pacing: { minGapMs: 100, concurrency: 1 },
              },
            },
            publish: {
              enabled: true,
              dryRun,
              atlasRepo: "elephant-xyz/atlas",
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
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
        schedule: { cron: "0 * * * *", timeZone: "UTC" },
      },
    },
    cli,
    undefined,
    atlas,
    async () => makeCfg(),
  );
  t.after(() => runtime.close());

  const artifacts = createArtifactStore({ provider: "filesystem", root });
  const pubKey = sharedPublisherKey("04021", "County");
  const handoffKey = publicationHandoffKey("04021", "County");
  let expectedRecords = 1;
  const completedByCommit = new Map<string, number>();

  async function seedOutput(opts: {
    configCommit?: string;
    runId: string;
    recordKey: string;
    recordIndex?: number;
    payload: string;
    gen?: number;
  }) {
    const commit = opts.configCommit ?? activeCommit;
    const recordIndex = opts.recordIndex ?? 1;
    const tmpZip = join(
      root,
      `out-${commit.slice(0, 6)}-${opts.runId}-${recordIndex}.zip`,
    );
    await writeFile(tmpZip, opts.payload);
    const inputArchiveId = sourceArchiveKey({
      fips: "04021",
      configCommit: commit,
      sourceId: "assessor",
      runId: opts.runId,
      recordIndex,
    });
    const { archive } = await artifacts.putTransformOutput(
      {
        fips: "04021",
        configCommit: commit,
        datasetId: "parcels",
        transformId: "property",
        publicationGroup: "County",
        inputArchiveId,
      },
      tmpZip,
    );
    await h.invoke("PublicationHandoff", handoffKey, "recordOutput", {
      owner: "studio",
      generation: opts.gen ?? generation,
      configCommit: commit,
      county: {
        state: "AZ",
        county: "pinal",
        scriptCounty: "pinal",
        fips: "04021",
      },
      publicationGroup: "County",
      producer: {
        datasetId: "parcels",
        transformId: "property",
        scriptPath: "states/AZ/pinal/transforms/property/handler.js",
        scriptSha256: sha256("script:property"),
      },
      lineage: { inputArchiveId, recordKey: opts.recordKey },
      archive,
      cliVersion: "2.11.0-test",
    });
    completedByCommit.set(commit, (completedByCommit.get(commit) ?? 0) + 1);
  }

  async function reconcile() {
    await h.invoke("HarvestFleet", "studio", "reconcile");
  }

  async function runPublisher(opts?: { dryRun?: boolean }) {
    return h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      pubKey,
      "run",
      opts ?? {},
    );
  }

  async function repin(commit: string, nextGen: number) {
    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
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
    const sent: Heartbeat[] = [];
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
    const send = (async (url: string, init: RequestInit) => {
      if (url === HB_URL) {
        sent.push(JSON.parse(String(init.body)).input as Heartbeat);
        return Response.json({});
      }
      const path = new URL(url).pathname;
      if (path === "/HarvestFleet/studio/status") return Response.json(fleet);
      if (path === "/HarvestFleet/studio/pinnedPlan")
        return Response.json(pinned);
      if (path === "/SourceWorker/pinal~assessor/status")
        return Response.json({
          sourceId: "assessor",
          mode: "direct",
          configCommit: commit,
          expected: expectedRecords,
          prepared: expectedRecords,
          listDone: true,
        });
      if (path === "/SitePacer/pinal~assessor/status")
        return Response.json(IDLE_SITE);
      if (path === `/DatasetTracker/04021~parcels~${commit}/status`)
        return Response.json(
          pinned
            ? trackerFor(pinned.plan, "parcels", completed, {
                property: { ready: 0, running: 0, failed: 0, completed },
              })
            : null,
        );
      if (path === `/TransformWorker/04021~parcels~property~${commit}/status`)
        return Response.json({ pendingRetries: 0 });
      if (path === `/SharedPublisher/${pubKey}/status`)
        return Response.json(pub);
      return new Response("not found", { status: 404 });
    }) as typeof fetch;
    await heartbeats("http://ingress", async () => cfg, "k", send)();
    assert.equal(sent.length, 1);
    return sent[0];
  }

  return {
    root,
    h,
    pubKey,
    uploads: baseCli.uploads,
    proposals,
    setDryRun(v: boolean) {
      dryRun = v;
    },
    setExpectedRecords(n: number) {
      expectedRecords = n;
    },
    seedOutput,
    reconcile,
    runPublisher,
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
    configCommit: COMMIT_B,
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

test("real SharedPublisher + heartbeat: replacement upload/build failures never report upload COMPLETED, while upload-succeeded + proposal-failed distinguishes upload COMPLETED and preserves partial progress", async (t) => {
  let failHash = false;
  let failUpload = false;
  let failPropose = false;
  const pages = new Map<string, CountyPage>();
  const prState = new Map<string, "open" | "closed" | "merged">();
  const prBranch = new Map<string, string>();
  let proposalCount = 0;

  const env = await setupRealPublisherHeartbeat(t, {
    cliWrapper: (base) => async (args, timeout, envVars) => {
      if (args[0] === "hash" && failHash)
        return { ok: false, report: { error: "hash failed" } };
      if (args[0] === "upload" && failUpload)
        return { ok: false, report: { error: "CAR upload failed" } };
      return base.cli(args, timeout, envVars);
    },
    atlas: {
      page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
      propose: async (p) => {
        if (failPropose) throw Error("Atlas API 500");
        proposalCount++;
        const existing = prBranch.get(p.branch);
        if (existing && prState.get(existing) === "open") return existing;
        const pr = `https://github.com/${p.repo}/pull/${proposalCount}`;
        prBranch.set(p.branch, pr);
        prState.set(pr, "open");
        return pr;
      },
      status: async (_repo, pr) => prState.get(pr) ?? "closed",
    },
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
  assert.equal(uploadFailedBeat.stages?.upload?.done_count, 0);
  assert.equal(uploadFailedBeat.stages?.publish?.status, "BLOCKED");

  // 4. Upload succeeds, then Atlas PR proposal fails -> upload COMPLETED (1/1), publish BLOCKED (0/1).
  failUpload = false;
  failPropose = true;
  assert.equal((await env.runPublisher()).stage, "failed");
  const proposeFailedBeat = await env.beatOnce();
  assert.equal(proposeFailedBeat.status, "BLOCKED");
  assert.equal(proposeFailedBeat.stages?.upload?.status, "COMPLETED");
  assert.equal(proposeFailedBeat.stages?.upload?.done_count, 1);
  assert.equal(proposeFailedBeat.stages?.publish?.status, "BLOCKED");
  assert.equal(proposeFailedBeat.stages?.publish?.done_count, 0);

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
  assert.equal(allDone.stages?.publish?.done_count, 2);
});

test("stale publisher failures and busy stages are ignored on a new pin, while pre-first-pin, pre-switch-pin, current publisher, and fleet owner/config/plan errors remain BLOCKED", async (t) => {
  // Part A: Real SharedPublisher fails on COMMIT_A, repin to COMMIT_B -> stale failure ignored;
  //         then check-pending-pr fails on COMMIT_B before switch-pin -> current failure preserved as BLOCKED!
  let failUpload = true;
  let failPrStatus = false;
  const pages = new Map<string, CountyPage>();
  const prState = new Map<string, "open" | "closed" | "merged">();
  let prCount = 0;

  const env = await setupRealPublisherHeartbeat(t, {
    cliWrapper: (base) => async (args, timeout, envVars) => {
      if (args[0] === "upload" && failUpload)
        return { ok: false, report: { error: "CAR upload failed" } };
      return base.cli(args, timeout, envVars);
    },
    atlas: {
      page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
      propose: async ({ repo }) => {
        const pr = `https://github.com/${repo}/pull/${++prCount}`;
        prState.set(pr, "open");
        return pr;
      },
      status: async (_repo, pr) => {
        if (failPrStatus) throw Error("GitHub status 502");
        return prState.get(pr) ?? "closed";
      },
    },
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
    configCommit: COMMIT_B,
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
  assert.equal(failedPreSwitch.activePin, COMMIT_B); // switch-pin did not run yet
  const preSwitchBeat = await env.beatOnce();
  assert.equal(preSwitchBeat.status, "BLOCKED");
  assert.equal(preSwitchBeat.stages?.publish?.status, "BLOCKED");

  // Part B: Pre-first-pin publisher failure (activePin === undefined, stage === "blocked"),
  //         stale busy stage on dryRun, and genuine HarvestFleet errors with stale publisher.
  let dryRun = false;
  let fleetStatus: Record<string, unknown> = {
    counties: { pinal: "assigned" },
  };
  let pub: SharedPublisherStatus | null = null;
  const planA: CountyPlan = {
    ...pinalPlan(COMMIT_A),
    dataGroups: ["County"],
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  };
  const runFake = async () => {
    const cfg = makeSharedConfig({
      pinal: {
        enabled: true,
        owner: "studio",
        state: "AZ",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County"],
        sources: { assessor: { list: "/tmp/pinal.csv" } },
        publish: { enabled: true, dryRun, atlasRepo: "elephant-xyz/atlas" },
      },
    });
    const c = cfg.counties.pinal;
    assert.ok(c.dataGroups);
    const pinned: PinnedCountyPlan = {
      plan: planA,
      fingerprint: planFingerprint("pinal", c),
    };
    const ingress = fakeIngress((path) => {
      if (path === "/HarvestFleet/studio/status") return fleetStatus;
      if (path === "/HarvestFleet/studio/pinnedPlan") return pinned;
      if (path === "/SourceWorker/pinal~assessor/status")
        return {
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 1,
          prepared: 1,
          listDone: true,
        };
      if (path === "/SitePacer/pinal~assessor/status") return IDLE_SITE;
      if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
        return trackerFor(planA, "parcel_detail", 1, {
          county: { ready: 0, running: 0, failed: 0, completed: 1 },
        });
      if (path.startsWith("/TransformWorker/")) return { pendingRetries: 0 };
      if (path === "/SharedPublisher/04021~county/status") return pub;
      return undefined;
    });
    await heartbeats("http://ingress", async () => cfg, "k", ingress.send)();
    return ingress.sent[0].beat;
  };

  // Pre-first-pin failure (activePin undefined, e.g. legacy adoption or fence blocked) -> BLOCKED!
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
  const preFirstPin = await runFake();
  assert.equal(preFirstPin.status, "BLOCKED");
  assert.equal(preFirstPin.stages?.publish?.status, "BLOCKED");

  // Stale pin busy ("building") on dryRun -> ignored, does not prevent dryRun COMPLETED!
  dryRun = true;
  pub = pubStatus("County", "county", 1, {
    activePin: COMMIT_B,
    stage: "building",
  });
  const staleBusyDry = await runFake();
  assert.equal(staleBusyDry.status, "COMPLETED");
  assert.equal(staleBusyDry.stages?.upload?.status, "STOPPED");
  assert.equal(staleBusyDry.stages?.publish?.status, "STOPPED");

  // Genuine HarvestFleet owner/config/plan error remains BLOCKED even when publisher is stale.
  dryRun = false;
  pub = pubStatus("County", "county", 1, {
    activePin: COMMIT_B,
    stage: "failed",
    error: "stale failure",
  });
  for (const fleetErrState of [
    "owner mismatch",
    "config error: bad host",
    "plan error: missing manifest",
  ]) {
    fleetStatus = { counties: { pinal: fleetErrState } };
    assert.equal((await runFake()).status, "BLOCKED", fleetErrState);
  }
});

test("README shared-mode YAML examples validate against readConfig and required handler fields", async () => {
  const readme = await readFile(join(process.cwd(), "README.md"), "utf8");
  const startIdx = readme.indexOf("## Shared-input multi-group mining");
  assert.ok(startIdx >= 0);
  const sharedDoc = readme.slice(startIdx);
  const yamlBlocks = [...sharedDoc.matchAll(/```yaml\n([\s\S]*?)```/g)].map(
    (m) => m[1],
  );
  assert.equal(yamlBlocks.length, 3);

  const prefix =
    "nodeId: studio\nstorage:\n  provider: filesystem\n  root: /var/lib/elephant-miner/storage\n";
  const counties = new Map(
    yamlBlocks.flatMap((block) =>
      Object.entries(readConfig(prefix + block).counties),
    ),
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

  // Pinal: direct CSV source with consented host and all 3 groups.
  const pinal = counties.get("pinal")!;
  assert.ok(isSharedInputCounty(pinal));
  assert.deepEqual(pinal.dataGroups, ["County", "Tax", "Sales History"]);
  const pinalAssessor = resolveSourceConfig(pinal, "assessor");
  assert.ok(pinalAssessor.list);
  assert.ok(pinalAssessor.hosts.includes("app1.pinal.gov"));

  // Sacramento: two date-list feeds into one publication, no unexpected params.
  const sac = counties.get("sacramento")!;
  assert.ok(isSharedInputCounty(sac));
  assert.deepEqual(sac.dataGroups, ["Property Improvement"]);
  for (const [sid, host] of [
    ["permits_services1", "services1.arcgis.com"],
    ["permits_services5", "services5.arcgis.com"],
  ] as const) {
    const src = resolveSourceConfig(sac, sid);
    assert.ok(src.backfill && src.recent);
    assert.equal(src.list, undefined);
    assert.deepEqual(src.params, {});
    assert.ok(src.hosts.includes(host));
  }

  // Hillsborough: 4 bulk feeds with required hcpa_sales.params.url and separate assembly params.
  const hill = counties.get("hillsborough")!;
  assert.ok(isSharedInputCounty(hill));
  assert.deepEqual(hill.dataGroups, ["County"]);
  for (const sid of ["hcpa_parcels", "hcpa_owners", "hcpa_exemptions"]) {
    const src = resolveSourceConfig(hill, sid);
    assert.ok(src.hosts.includes("services.arcgis.com"));
    assert.equal(src.backfill, undefined);
    assert.equal(src.recent, undefined);
  }
  const sales = resolveSourceConfig(hill, "hcpa_sales");
  assert.ok(sales.hosts.includes("downloads.hcpafl.org"));
  assert.deepEqual(Object.keys(sales.params), ["url"]);
  assert.equal(typeof sales.params.url, "string");
  const salesUrl = new URL(sales.params.url as string);
  assert.equal(salesUrl.protocol, "https:");
  assert.equal(salesUrl.hostname, "downloads.hcpafl.org");
  assert.match(
    salesUrl.pathname,
    /^\/(?:.+\/)?allsales(?:[_-][0-9A-Za-z_-]+)?\.zip$/i,
  );
  const parcelsAsm = resolveAssemblyConfig(hill, "parcels");
  assert.equal(parcelsAsm.params.tax_year, 2026);
  assert.equal(parcelsAsm.params.buckets, 64);
  assert.equal(parcelsAsm.timeoutMs, 3600000);
});
