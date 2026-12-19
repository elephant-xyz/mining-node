import assert from "node:assert/strict";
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
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { createArtifactStore } from "../src/artifact-store.ts";
import { readConfig, type Config } from "../src/config.ts";
import { heartbeats, type Heartbeat } from "../src/heartbeat.ts";
import type { PinnedCountyPlan } from "../src/county-plan.ts";
import { planFingerprint } from "../src/county-plan.ts";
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
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
} from "./shared-input-harness.ts";

function makeSharedConfig(counties: Record<string, unknown>): Config {
  return readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: "/tmp/test-shared-hb" },
      heartbeat: {
        url: "https://hb.example.org/invocations",
        ipAddress: "203.0.113.7",
      },
      counties,
    }),
  );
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
  const tracker: DatasetTrackerStatus = {
    meta: {
      county: {
        state: "AZ",
        county: "pinal",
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
    counts: {
      readyRecords: 10,
      transforms: {
        county: { ready: 0, running: 0, failed: 0, completed: 10 },
        tax: { ready: 0, running: 0, failed: 2, completed: 8 },
        sales_history: { ready: 0, running: 0, failed: 0, completed: 10 },
      },
    },
    assemblyReady: false,
    missingSources: [],
  };
  const taxTw: TransformWorkerStatus = {
    pendingRetries: 2,
    nextRetryAt: Date.now() + 60000,
    lastError: "transform failed: tax parse error",
    updatedAt: Date.now(),
  };
  const published = (
    group: string,
    groupKey: string,
    slots: number,
  ): SharedPublisherStatus => ({
    publicationGroup: group,
    groupKey,
    stage: "published",
    activePin: COMMIT_A,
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
      configCommit: COMMIT_A,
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
  });

  const ingressPaths: string[] = [];
  const sent: { headers: Record<string, string>; beat: Heartbeat }[] = [];
  const fake = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const path = new URL(url).pathname;
      ingressPaths.push(path);
      if (path === "/HarvestFleet/studio/status")
        return Response.json({ counties: { pinal: "assigned" } });
      if (path === "/HarvestFleet/studio/pinnedPlan") {
        assert.equal(JSON.parse(String(init.body)), "pinal");
        return Response.json(pinned);
      }
      if (path === "/SourceWorker/pinal~assessor/status")
        return Response.json({
          sourceId: "assessor",
          mode: "direct",
          configCommit: COMMIT_A,
          expected: 10,
          prepared: 10,
          listDone: true,
        });
      if (path === "/SitePacer/pinal~assessor/status")
        return Response.json({ leases: {}, next: 0, day: 1, count: 10 });
      if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`)
        return Response.json(tracker);
      if (
        path === `/TransformWorker/04021~parcel_detail~tax~${COMMIT_A}/status`
      )
        return Response.json(taxTw);
      if (
        path ===
          `/TransformWorker/04021~parcel_detail~county~${COMMIT_A}/status` ||
        path ===
          `/TransformWorker/04021~parcel_detail~sales_history~${COMMIT_A}/status`
      )
        return Response.json({ pendingRetries: 0 });
      if (path === "/SharedPublisher/04021~county/status")
        return Response.json(published("County", "county", 10));
      if (path === "/SharedPublisher/04021~tax/status")
        return Response.json(published("Tax", "tax", 8));
      if (path === "/SharedPublisher/04021~sales_history/status")
        return Response.json(published("Sales History", "sales_history", 10));
      return new Response("not found", { status: 404 });
    }
    sent.push({
      headers: init.headers as Record<string, string>,
      beat: JSON.parse(String(init.body)).input as Heartbeat,
    });
    return Response.json({});
  }) as typeof fetch;

  const res = await heartbeats(
    "http://ingress",
    async () => cfg,
    "secret-k",
    fake,
  )();
  assert.equal(res.length, 3);
  assert.equal(sent.length, 3);
  for (const item of sent) {
    assert.equal(item.headers["x-api-key"], "secret-k");
    assert.equal(item.beat.county, "04021");
    assert.equal(item.beat.source, "https://assessor.pinal.example.org/");
    assert.notEqual(item.beat.data_group, "mortgage");
  }

  const byGroup = new Map(sent.map((s) => [s.beat.data_group, s.beat]));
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
    ingressPaths.filter((p) => p === "/SourceWorker/pinal~assessor/status")
      .length,
    1,
  );
  assert.equal(
    ingressPaths.filter((p) => p === "/SitePacer/pinal~assessor/status").length,
    1,
  );
  assert.equal(
    ingressPaths.filter(
      (p) => p === `/DatasetTracker/04021~parcel_detail~${COMMIT_A}/status`,
    ).length,
    1,
  );
});

test("single publication for two Sacramento permit feeds aggregates dates and distinct counts, keeps recurring schedules active, and honors ProviderPacer cooldowns", async () => {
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
  const plan = {
    version: 1 as const,
    configCommit: COMMIT_A,
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
    dataGroups: ["Property Improvement"],
    sources: {
      permits_services1: {
        mode: "list" as const,
        host: "services1.arcgis.com",
      },
      permits_services5: {
        mode: "list" as const,
        host: "services5.arcgis.com",
      },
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
  let pubSlots = 40;
  let providerNext = 0;

  const trackerFor = (
    id: string,
    readyRecords: number,
    ready: number,
    completed: number,
  ): DatasetTrackerStatus => ({
    meta: {
      county: {
        state: "CA",
        county: "sacramento",
        scriptCounty: "sacramento",
        fips: "06067",
      },
      datasetId: id,
      configCommit: COMMIT_A,
      sources: [id],
      transforms: [
        { transformId: id, publicationGroup: "Property Improvement" },
      ],
    },
    counts: {
      readyRecords,
      transforms: { [id]: { ready, running: 0, failed: 0, completed } },
    },
    assemblyReady: false,
    missingSources: [],
  });

  const runOnce = async () => {
    const beats: Heartbeat[] = [];
    const providerReads: string[] = [];
    const fake = (async (url: string, init: RequestInit) => {
      if (url.startsWith("http://ingress")) {
        const path = new URL(url).pathname;
        if (path === "/HarvestFleet/studio/status")
          return Response.json({ counties: { sacramento: "assigned" } });
        if (path === "/HarvestFleet/studio/pinnedPlan")
          return Response.json(pinned);
        if (path === "/SourceWorker/sacramento~permits_services1/status")
          return Response.json(sw1);
        if (path === "/SourceWorker/sacramento~permits_services5/status")
          return Response.json(sw5);
        if (path.startsWith("/SitePacer/"))
          return Response.json({ leases: {}, next: 0, day: 1, count: 5 });
        if (path === "/ProviderPacer/arcgis/status") {
          providerReads.push(path);
          return Response.json(providerNext);
        }
        if (
          path === `/DatasetTracker/06067~permits_services1~${COMMIT_A}/status`
        )
          return Response.json(trackerFor("permits_services1", 30, 0, 30));
        if (
          path === `/DatasetTracker/06067~permits_services5~${COMMIT_A}/status`
        )
          return Response.json(
            trackerFor("permits_services5", 20, ready5, completed5),
          );
        if (path.startsWith("/TransformWorker/"))
          return Response.json({ pendingRetries: 0 });
        if (path === "/SharedPublisher/06067~property_improvement/status")
          return Response.json({
            publicationGroup: "Property Improvement",
            groupKey: "property_improvement",
            stage: "published",
            activePin: COMMIT_A,
            pinCursor: pubSlots,
            counts: {
              ingestedWorks: pubSlots,
              activeSlots: pubSlots,
              publishedSlots: 0,
              pendingSlots: pubSlots,
              uploadedSlots: pubSlots,
              legacyRecords: 0,
            },
            pending: {
              pr: "https://github.com/elephant-xyz/atlas/pull/9",
              cid: "bafy-sac",
              snapshotHash: "hash-sac",
              configCommit: COMMIT_A,
              slotCount: pubSlots,
              changedCount: pubSlots,
              proposedAt: Date.now(),
            },
          } satisfies SharedPublisherStatus);
        return new Response("not found", { status: 404 });
      }
      beats.push(JSON.parse(String(init.body)).input as Heartbeat);
      return Response.json({});
    }) as typeof fetch;
    await heartbeats("http://ingress", async () => cfg, "k", fake)();
    assert.equal(beats.length, 1);
    assert.equal(providerReads.length, 1);
    return beats[0];
  };

  // 1. Mid-backfill: lagging done_date (2026-08-01), earliest target_date (2025-06-01), summed counts.
  const mid = await runOnce();
  assert.deepEqual(mid, {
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

  // 2. Both backfills finished, all 50 validated & published, recurring recent keeps overall RUNNING.
  sw1 = { ...sw1, cursor: "2025-12-31", lastRecent: "2026-12-19" };
  sw5 = { ...sw5, cursor: "2025-05-31", lastRecent: "2026-12-19" };
  completed5 = 20;
  ready5 = 0;
  pubSlots = 50;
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
  const plan = {
    version: 1 as const,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County"],
    sources: {
      hcpa_parcels: { mode: "bulk" as const, host: "services.arcgis.com" },
      hcpa_owners: { mode: "bulk" as const, host: "services.arcgis.com" },
      hcpa_exemptions: { mode: "bulk" as const, host: "services.arcgis.com" },
      hcpa_sales: { mode: "bulk" as const, host: "downloads.hcpafl.org" },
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

  let tracker: DatasetTrackerStatus = {
    meta: {
      county: {
        state: "FL",
        county: "hillsborough",
        scriptCounty: "hillsborough",
        fips: "12057",
      },
      datasetId: "parcels",
      configCommit: COMMIT_A,
      sources: plan.datasets.parcels.sources,
      assemble: "by_parcel",
      transforms: [{ transformId: "county", publicationGroup: "County" }],
    },
    counts: {
      readyRecords: 0,
      transforms: { county: { ready: 0, running: 0, failed: 0, completed: 0 } },
    },
    assembly: {
      assembler: "by_parcel",
      status: "ready",
      attempts: 0,
      updatedAt: Date.now(),
    },
    sources: Object.fromEntries(
      plan.datasets.parcels.sources.map((s) => [
        s,
        { recordCount: 1, sourceComplete: true },
      ]),
    ),
    assemblyReady: true,
    missingSources: [],
  };
  let asmJob: Record<string, unknown> | null = null;
  let pub: SharedPublisherStatus | null = null;

  const runOnce = async () => {
    const beats: Heartbeat[] = [];
    const fake = (async (url: string, init: RequestInit) => {
      if (url.startsWith("http://ingress")) {
        const path = new URL(url).pathname;
        if (path === "/HarvestFleet/studio/status")
          return Response.json({ counties: { hillsborough: "assigned" } });
        if (path === "/HarvestFleet/studio/pinnedPlan")
          return Response.json(pinned);
        if (path.startsWith("/SourceWorker/hillsborough~")) {
          const sourceId = path.split("~")[1].split("/")[0];
          return Response.json({
            sourceId,
            mode: "bulk",
            configCommit: COMMIT_A,
            expected: 1,
            prepared: 1,
            bulkDone: true,
          });
        }
        if (path.startsWith("/SitePacer/"))
          return Response.json({ leases: {}, next: 0, day: 1, count: 1 });
        if (path === `/DatasetTracker/12057~parcels~${COMMIT_A}/status`)
          return Response.json(tracker);
        if (path === `/DatasetAssembler/12057~parcels~${COMMIT_A}/status`)
          return Response.json(asmJob);
        if (path === `/TransformWorker/12057~parcels~county~${COMMIT_A}/status`)
          return Response.json({ pendingRetries: 0 });
        if (path === "/SharedPublisher/12057~county/status")
          return Response.json(pub);
        return new Response("not found", { status: 404 });
      }
      beats.push(JSON.parse(String(init.body)).input as Heartbeat);
      return Response.json({});
    }) as typeof fetch;
    await heartbeats("http://ingress", async () => cfg, "k", fake)();
    assert.equal(beats.length, 1);
    return beats[0];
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
  pub = {
    publicationGroup: "County",
    groupKey: "county",
    stage: "published",
    activePin: COMMIT_A,
    pinCursor: 500,
    counts: {
      ingestedWorks: 500,
      activeSlots: 500,
      publishedSlots: 0,
      pendingSlots: 500,
      uploadedSlots: 500,
      legacyRecords: 0,
    },
    pending: {
      pr: "https://github.com/elephant-xyz/atlas/pull/12",
      cid: "bafy-hcpa",
      snapshotHash: "hash-hcpa",
      configCommit: COMMIT_A,
      slotCount: 500,
      changedCount: 500,
      proposedAt: Date.now(),
    },
  };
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
  const plan = {
    version: 1 as const,
    configCommit: COMMIT_A,
    state: "FL",
    county: "hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County", "Tax"],
    sources: {
      assessor: {
        mode: "direct" as const,
        host: "assessor.hillsborough.example.org",
      },
      permits: {
        mode: "list" as const,
        host: "permits.hillsborough.example.org",
      },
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
    publications: {
      County: ["county"],
      Tax: ["enriched_tax"],
    },
  };
  const pinned: PinnedCountyPlan = {
    plan,
    fingerprint: planFingerprint("hillsborough", c),
  };

  let permitsChallenged = true;
  const runOnce = async () => {
    const beats: Heartbeat[] = [];
    const fake = (async (url: string, init: RequestInit) => {
      if (url.startsWith("http://ingress")) {
        const path = new URL(url).pathname;
        if (path === "/HarvestFleet/studio/status")
          return Response.json({ counties: { hillsborough: "assigned" } });
        if (path === "/HarvestFleet/studio/pinnedPlan")
          return Response.json(pinned);
        if (path === "/SourceWorker/hillsborough~assessor/status")
          return Response.json({
            sourceId: "assessor",
            mode: "direct",
            configCommit: COMMIT_A,
            expected: 10,
            prepared: 10,
            listDone: true,
          });
        if (path === "/SourceWorker/hillsborough~permits/status")
          return Response.json({
            sourceId: "permits",
            mode: "list",
            configCommit: COMMIT_A,
            pass: "initial",
            cursor: "2026-11-15",
            prepared: 4,
          });
        if (path === "/SitePacer/hillsborough~assessor/status")
          return Response.json({ leases: {}, next: 0, day: 1, count: 10 });
        if (path === "/SitePacer/hillsborough~permits/status")
          return Response.json({
            leases: {},
            next: 0,
            day: 1,
            count: 4,
            ...(permitsChallenged ? { challengedAt: 0 } : {}),
          });
        if (path === `/DatasetTracker/12057~parcel_detail~${COMMIT_A}/status`)
          return Response.json({
            meta: {
              county: {
                state: "FL",
                county: "hillsborough",
                scriptCounty: "hillsborough",
                fips: "12057",
              },
              datasetId: "parcel_detail",
              configCommit: COMMIT_A,
              sources: ["assessor"],
              transforms: [
                { transformId: "county", publicationGroup: "County" },
              ],
            },
            counts: {
              readyRecords: 10,
              transforms: {
                county: { ready: 0, running: 0, failed: 0, completed: 10 },
              },
            },
            assemblyReady: false,
            missingSources: [],
          });
        if (path === `/DatasetTracker/12057~parcel_enriched~${COMMIT_A}/status`)
          return Response.json({
            meta: {
              county: {
                state: "FL",
                county: "hillsborough",
                scriptCounty: "hillsborough",
                fips: "12057",
              },
              datasetId: "parcel_enriched",
              configCommit: COMMIT_A,
              sources: ["assessor", "permits"],
              assemble: "by_parcel",
              transforms: [
                { transformId: "enriched_tax", publicationGroup: "Tax" },
              ],
            },
            counts: {
              readyRecords: 0,
              transforms: {
                enriched_tax: { ready: 0, running: 0, failed: 0, completed: 0 },
              },
            },
            assembly: {
              assembler: "by_parcel",
              status: "waiting",
              attempts: 0,
              updatedAt: Date.now(),
            },
            assemblyReady: false,
            missingSources: ["permits"],
          });
        if (
          path === `/DatasetAssembler/12057~parcel_enriched~${COMMIT_A}/status`
        )
          return Response.json(null);
        if (path.startsWith("/TransformWorker/"))
          return Response.json({ pendingRetries: 0 });
        return new Response("not found", { status: 404 });
      }
      beats.push(JSON.parse(String(init.body)).input as Heartbeat);
      return Response.json({});
    }) as typeof fetch;
    await heartbeats("http://ingress", async () => cfg, "k", fake)();
    return new Map(beats.map((b) => [b.data_group, b]));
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
  const planB = {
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
    const beats: Heartbeat[] = [];
    const paths: string[] = [];
    const fake = (async (url: string, init: RequestInit) => {
      if (url.startsWith("http://ingress")) {
        const path = new URL(url).pathname;
        paths.push(path);
        if (path === "/HarvestFleet/studio/status")
          return Response.json(fleetStatus);
        if (path === "/HarvestFleet/studio/pinnedPlan")
          return Response.json(pinned);
        if (path === "/SourceWorker/pinal~assessor/status")
          return Response.json(sw);
        if (path === "/SitePacer/pinal~assessor/status")
          return Response.json({ leases: {}, next: 0, day: 1, count: 0 });
        if (path === `/DatasetTracker/04021~parcel_detail~${COMMIT_B}/status`)
          return Response.json(tracker);
        if (
          path ===
          `/TransformWorker/04021~parcel_detail~county~${COMMIT_B}/status`
        )
          return Response.json({ pendingRetries: 0 });
        if (path === "/SharedPublisher/04021~county/status")
          return Response.json(pub);
        return new Response("not found", { status: 404 });
      }
      beats.push(JSON.parse(String(init.body)).input as Heartbeat);
      return Response.json({});
    }) as typeof fetch;
    await heartbeats("http://ingress", async () => cfg, "k", fake)();
    assert.equal(beats.length, 1);
    return { beat: beats[0], paths };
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
  const cfgGen1 = makeCfg();
  const cGen1 = cfgGen1.counties.pinal;
  assert.ok(cGen1.dataGroups);
  pinned = { plan: planB, fingerprint: planFingerprint("pinal", cGen1) };
  generation = 2;
  const staleFp = await runOnce();
  assert.equal(staleFp.beat.status, "RUNNING");
  assert.equal(staleFp.beat.stages, undefined);

  // Match fingerprint on generation 2.
  const cfgGen2 = makeCfg();
  const cGen2 = cfgGen2.counties.pinal;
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
  assert.equal(staleSw.beat.stages?.prepare?.status, "RUNNING");
  assert.equal(staleSw.beat.stages?.prepare?.progress_type, "COUNT");
  if (staleSw.beat.stages?.prepare?.progress_type === "COUNT") {
    assert.equal(staleSw.beat.stages.prepare.expected_count, 0);
    assert.equal(staleSw.beat.stages.prepare.done_count, 0);
  }
  assert.equal(staleSw.beat.stages?.transform?.status, "RUNNING");

  // 5. Current SourceWorker & DatasetTracker done (10/10), but SharedPublisher is stale (COMMIT_A).
  sw = { ...sw, configCommit: COMMIT_B };
  tracker = {
    meta: {
      county: {
        state: "AZ",
        county: "pinal",
        scriptCounty: "pinal",
        fips: "04021",
      },
      datasetId: "parcel_detail",
      configCommit: COMMIT_B,
      sources: ["assessor"],
      transforms: [{ transformId: "county", publicationGroup: "County" }],
    },
    counts: {
      readyRecords: 10,
      transforms: {
        county: { ready: 0, running: 0, failed: 0, completed: 10 },
      },
    },
    assemblyReady: false,
    missingSources: [],
  };
  pub = {
    publicationGroup: "County",
    groupKey: "county",
    stage: "published",
    activePin: COMMIT_A,
    pinCursor: 10,
    counts: {
      ingestedWorks: 10,
      activeSlots: 10,
      publishedSlots: 10,
      pendingSlots: 0,
      uploadedSlots: 10,
      legacyRecords: 0,
    },
    last: {
      pr: "https://github.com/elephant-xyz/atlas/pull/1",
      cid: "bafy-old",
      snapshotHash: "hash-old",
      configCommit: COMMIT_A,
      slotCount: 10,
      publishedAt: Date.now(),
    },
  };
  const stalePub = await runOnce();
  assert.equal(stalePub.beat.status, "RUNNING");
  assert.equal(stalePub.beat.stages?.upload?.done_count, 0);
  assert.equal(stalePub.beat.stages?.upload?.status, "RUNNING");
  assert.equal(stalePub.beat.stages?.publish?.done_count, 0);
  assert.equal(stalePub.beat.stages?.publish?.status, "RUNNING");

  // 6. Publisher on COMMIT_B with pinCursor < validatedWorks (7 < 10) -> RUNNING.
  pub = {
    ...pub,
    activePin: COMMIT_B,
    pinCursor: 7,
    counts: {
      ingestedWorks: 7,
      activeSlots: 7,
      publishedSlots: 0,
      pendingSlots: 7,
      uploadedSlots: 7,
      legacyRecords: 0,
    },
    pending: {
      pr: "https://github.com/elephant-xyz/atlas/pull/2",
      cid: "bafy-7",
      snapshotHash: "hash-7",
      configCommit: COMMIT_B,
      slotCount: 7,
      changedCount: 7,
      proposedAt: Date.now(),
    },
  };
  const catchingUp = await runOnce();
  assert.equal(catchingUp.beat.status, "RUNNING");
  assert.equal(catchingUp.beat.stages?.publish?.expected_count, 10);
  assert.equal(catchingUp.beat.stages?.publish?.done_count, 7);
  assert.equal(catchingUp.beat.stages?.publish?.status, "RUNNING");

  // 7. Upload succeeded (10/10) then propose-pr failed -> upload COMPLETED, publish BLOCKED, overall BLOCKED.
  pub = {
    ...pub,
    stage: "failed",
    error: "Atlas API 500",
    pinCursor: 10,
    counts: {
      ...pub.counts,
      ingestedWorks: 10,
      activeSlots: 10,
      uploadedSlots: 10,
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
  pub = {
    publicationGroup: "County",
    groupKey: "county",
    stage: "dry-run",
    activePin: COMMIT_B,
    pinCursor: 10,
    counts: {
      ingestedWorks: 10,
      activeSlots: 10,
      publishedSlots: 0,
      pendingSlots: 0,
      uploadedSlots: 0,
      legacyRecords: 0,
    },
    lastBuild: {
      snapshotHash: "hash-dry",
      cid: "bafy-dry",
      slots: 10,
      at: Date.now(),
    },
  };
  const dry = await runOnce();
  assert.equal(dry.beat.status, "COMPLETED");
  assert.equal(dry.beat.stages?.upload?.status, "STOPPED");
  assert.equal(dry.beat.stages?.publish?.status, "STOPPED");

  // 9. Flipping to live (dryRun: false) after dry-run or dry-run unchanged (no pending/last) -> RUNNING, NEVER COMPLETED!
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

test("SharedPublisher clears prior-pin uploadedSlots on switchPin so a failed build on the new pin cannot report COMPLETED upload", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "hb-switch-pin-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "parcels.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  let activeCommit = COMMIT_A;
  let failHash = false;
  const planReport = () => ({
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "pinal", data_groups: ["County"] },
    version: 1,
    config_commit: activeCommit,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: { county: { dataset: "parcel_detail" } },
    publications: { County: ["county"] },
  });

  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport() };
    if (args[0] === "hash") {
      if (failHash) return { ok: false, report: { error: "hash failed" } };
      const files = (await readdir(args[1])).sort();
      const body = (
        await Promise.all(
          files.map(
            async (f) => `${f}:${sha256(await readFile(join(args[1], f)))}`,
          ),
        )
      ).join("\n");
      await writeFile(cliFlag(args, "--output-car"), body);
      await mkdir(cliFlag(args, "--output-zip"), { recursive: true });
      await writeFile(
        cliFlag(args, "--output-csv"),
        "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
      );
      return { ok: true, report: { command: "hash", ok: true } };
    }
    if (args[0] === "validate") return validateOk();
    if (args[0] === "export-tables") {
      const car = await readFile(args[1], "utf8");
      const cid = "bagu" + sha256(car).slice(0, 16);
      const atlasPagePath = cliFlag(args, "--atlas-page");
      const page = {
        county: cliFlag(args, "--county"),
        state: cliFlag(args, "--state"),
        fips: cliFlag(args, "--fips"),
        groups: {
          county: {
            cid,
            schema: "bafkschemacounty",
            tables: "bafktables" + cid.slice(-8),
          },
        },
      };
      await mkdir(cliFlag(args, "--output"), { recursive: true });
      await writeFile(join(cliFlag(args, "--output"), "data.parquet"), car);
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      await writeFile(atlasPagePath, JSON.stringify(page, null, 2) + "\n");
      return { ok: true, report: { command: "export-tables", ok: true } };
    }
    if (args[0] === "upload") {
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      return { ok: true, report: { command: "upload", ok: true } };
    }
    throw Error("Unexpected CLI args: " + args.join(" "));
  };

  const atlas: AtlasClient = {
    page: async () => null,
    propose: async () => "https://github.com/elephant-xyz/atlas/pull/42",
    status: async () => "open",
  };

  let generation = 1;
  const loadCfg = async () =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            generation,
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
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

  const { h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    {
      state: "AZ",
      hosts: ["assessor.pinal.example.org"],
      dataGroups: ["County"],
      sources: {
        assessor: { list: listPath, pacing: { minGapMs: 100, concurrency: 1 } },
      },
      publish: {
        enabled: true,
        dryRun: false,
        schedule: { cron: "0 * * * *", timeZone: "UTC" },
      },
    },
    cli,
    undefined,
    atlas,
    loadCfg,
  );
  const store = createArtifactStore({ provider: "filesystem", root });
  const recordOutput = async (commit: string, content: string) => {
    const outZip = join(root, `tmp-${commit}.zip`);
    await writeFile(outZip, content);
    const inputArchiveId = sourceArchiveKey({
      fips: "04021",
      configCommit: commit,
      sourceId: "assessor",
      runId: "list-1",
      recordIndex: 1,
    });
    const committed = await store.putTransformOutput(
      {
        fips: "04021",
        configCommit: commit,
        datasetId: "parcel_detail",
        transformId: "county",
        publicationGroup: "County",
        inputArchiveId,
      },
      outZip,
    );
    await h.invoke(
      "PublicationHandoff",
      publicationHandoffKey("04021", "County"),
      "recordOutput",
      {
        county: {
          state: "AZ",
          county: "pinal",
          scriptCounty: "pinal",
          fips: "04021",
        },
        publicationGroup: "County",
        configCommit: commit,
        owner: "studio",
        generation,
        archive: committed.archive,
        producer: {
          datasetId: "parcel_detail",
          transformId: "county",
          scriptPath: "states/AZ/Pinal/transforms/county/handler.js",
          scriptSha256: sha256("s"),
        },
        lineage: {
          inputArchiveId,
          inputKind: "source",
          sourceId: "assessor",
          runId: "list-1",
          recordKey: "parcel:100-01",
          recordIndex: 1,
        },
        cliVersion: "2.11.0-test",
      },
    );
  };

  // Pin A publishes 1 slot -> uploadedSlots = 1.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await recordOutput(COMMIT_A, "zip-a");
  await h.invoke(
    "SharedPublisher",
    sharedPublisherKey("04021", "County"),
    "run",
    null,
  );
  const afterA = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    sharedPublisherKey("04021", "County"),
    "status",
  );
  assert.equal(afterA.stage, "published");
  assert.equal(afterA.counts.uploadedSlots, 1);

  // Switch to Pin B (new generation so HarvestFleet re-plans) and fail hash before upload.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  generation = 2;
  activeCommit = COMMIT_B;
  failHash = true;
  await writeFile(
    ownerFile,
    JSON.stringify({ nodeId: "studio", generation: 2 }),
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await recordOutput(COMMIT_B, "zip-b");
  await h.invoke(
    "SharedPublisher",
    sharedPublisherKey("04021", "County"),
    "run",
    null,
  );
  const afterB = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    sharedPublisherKey("04021", "County"),
    "status",
  );
  assert.equal(afterB.activePin, COMMIT_B);
  assert.equal(afterB.stage, "failed");
  assert.equal(afterB.counts.uploadedSlots, 0);
});

test("owner filtering, per-group STOPPED once-after-delivery, posting failure isolation, and secret-free payloads", async () => {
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
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County", "Tax", "Sales History"],
        sources: { assessor: { list: "/tmp/pinal.csv" } },
      },
    });

  const apiKey = "super-secret-hb-key-12345";
  let mode: "fail-tax-and-sales" | "ok" = "fail-tax-and-sales";
  const posted: { raw: string; beat: Heartbeat }[] = [];

  const fake = (async (url: string, init: RequestInit) => {
    if (url.startsWith("http://ingress")) {
      const path = new URL(url).pathname;
      if (path === "/HarvestFleet/studio/status")
        return Response.json({
          counties: {
            pinal: enabled ? "plan error: secret_token=abc" : "disabled",
          },
        });
      if (path === "/HarvestFleet/studio/pinnedPlan")
        return Response.json(null);
      return new Response("not found", { status: 404 });
    }
    const raw = String(init.body);
    const beat = JSON.parse(raw).input as Heartbeat;
    posted.push({ raw, beat });
    if (mode === "fail-tax-and-sales") {
      if (beat.data_group === "tax")
        return new Response("err", { status: 500 });
      if (beat.data_group === "sales history") throw Error("network reset");
    }
    return Response.json({});
  }) as typeof fetch;

  const beat = heartbeats(
    "http://ingress",
    async () => makeCfg(),
    apiKey,
    fake,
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
    posted.map((p) => p.beat.data_group),
    ["county", "tax", "sales history"],
  );

  // Beat 2 (still disabled): County suppressed; Tax & Sales History retry and succeed.
  posted.length = 0;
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
  posted.length = 0;
  assert.deepEqual(await beat(), []);
  assert.equal(posted.length, 0);

  // Beat 4 (re-enabled with plan error containing secret text): all 3 send BLOCKED, NO secret leaked!
  enabled = true;
  const r4 = await beat();
  assert.equal(r4.length, 3);
  for (const item of posted) {
    assert.equal(item.beat.status, "BLOCKED");
    assert.ok(!item.raw.includes(apiKey));
    assert.ok(!item.raw.includes("secret_token"));
    assert.equal(item.beat.source, "https://assessor.pinal.example.org/");
  }

  // Beat 5 (disabled again): STOPPED sent once again for all 3 groups.
  enabled = false;
  posted.length = 0;
  const r5 = await beat();
  assert.equal(r5.length, 3);
  assert.ok(r5.every((x) => x.status === "STOPPED" && x.http === 200));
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
    const planReport = {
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
    };

    const cli: Cli = async (args) => {
      if (args[0] === "prepare" && args.includes("--plan"))
        return { ok: true, report: planReport };
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => `raw:${row}`);
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        if (tid === "taxes" && failTaxes)
          return { ok: false, report: { error: "tax transform error" } };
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
      if (args[0] === "hash") {
        const files = (await readdir(args[1])).sort();
        const body = (
          await Promise.all(
            files.map(
              async (f) => `${f}:${sha256(await readFile(join(args[1], f)))}`,
            ),
          )
        ).join("\n");
        await writeFile(cliFlag(args, "--output-car"), body);
        await mkdir(cliFlag(args, "--output-zip"), { recursive: true });
        await writeFile(
          cliFlag(args, "--output-csv"),
          "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
        );
        return { ok: true, report: { command: "hash", ok: true } };
      }
      if (args[0] === "validate") return validateOk();
      if (args[0] === "export-tables") {
        const car = await readFile(args[1], "utf8");
        const cid = "bagu" + sha256(car).slice(0, 16);
        const atlasPagePath = cliFlag(args, "--atlas-page");
        const groupName = args[1].match(/-([a-z0-9_]+)\.car$/)?.[1] ?? "county";
        let page: CountyPage;
        try {
          page = JSON.parse(
            await readFile(atlasPagePath, "utf8"),
          ) as CountyPage;
        } catch {
          page = {
            county: cliFlag(args, "--county"),
            state: cliFlag(args, "--state"),
            fips: cliFlag(args, "--fips"),
            groups: {},
          };
        }
        page.groups[groupName] = {
          cid,
          schema: "bafkschema" + groupName,
          tables: "bafktables" + cid.slice(-8),
        };
        await mkdir(cliFlag(args, "--output"), { recursive: true });
        await writeFile(join(cliFlag(args, "--output"), "data.parquet"), car);
        await writeFile(
          cliFlag(args, "--output-json"),
          JSON.stringify({ ok: true }),
        );
        await writeFile(atlasPagePath, JSON.stringify(page, null, 2) + "\n");
        return { ok: true, report: { command: "export-tables", ok: true } };
      }
      if (args[0] === "upload") {
        await writeFile(
          cliFlag(args, "--output-json"),
          JSON.stringify({ ok: true }),
        );
        return { ok: true, report: { command: "upload", ok: true } };
      }
      throw Error("Unexpected CLI args: " + args.join(" "));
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
        ...(body !== undefined
          ? {
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : {}),
      });
      assert.equal(
        res.ok,
        true,
        `Expected HTTP 200 on ${path}, got ${res.status}`,
      );
      return (await res.json()) as T | null;
    };

    // Wait until County transform completed and Tax transform failed at least once.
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

    // Manually trigger County live publish -> open PR (pending), NOT yet merged (last undefined).
    const countyPubOpen = await inspect<SharedPublisherStatus>(
      "/SharedPublisher/04021~county/run",
      {},
    );
    assert.equal(countyPubOpen?.stage, "published");
    assert.ok(countyPubOpen?.pending?.pr);
    assert.equal(countyPubOpen?.last, undefined);

    // Verify all operator inspection endpoints work over real Restate HTTP ingress.
    const pinnedInspect = await inspect<PinnedCountyPlan>(
      "/HarvestFleet/studio/pinnedPlan",
      "pinal",
    );
    assert.equal(pinnedInspect?.plan.configCommit, COMMIT_A);
    const providerStatus = await inspect<number | null>(
      "/ProviderPacer/pinal-portal/status",
    );
    assert.equal(providerStatus, null);
    const taxTw = await inspect<TransformWorkerStatus>(
      `/TransformWorker/04021~parcels~taxes~${COMMIT_A}/status`,
    );
    assert.ok((taxTw?.pendingRetries ?? 0) >= 1);
    assert.match(taxTw?.lastError ?? "", /tax transform error/);

    // Discover failed archiveId via DatasetTracker/listTransformWork and inspect InputArchive retention.
    const failedWork = await inspect<TransformWorkPage>(
      `/DatasetTracker/04021~parcels~${COMMIT_A}/listTransformWork`,
      { transformId: "taxes", statuses: ["failed"], offset: 0, limit: 25 },
    );
    assert.equal(failedWork?.items.length, 1);
    const archiveId = failedWork!.items[0].archiveId;
    const retainedArchive = await inspect<InputArchiveStatus>(
      `/InputArchive/${archiveId}/status`,
    );
    assert.equal(retainedArchive?.cleanupEligible, false);
    assert.deepEqual(retainedArchive?.retainedBy, ["transform:parcels:taxes"]);
    assert.equal(retainedArchive?.cleanup.phase, "retained");

    // Send heartbeats against REAL Restate ingress with fake external heartbeat receiver.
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

    // Simulate Atlas merge of County PR -> inspect pending cleared and last populated!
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

    // Fix taxes transform -> retry succeeds -> InputCleanup deletes source input -> publish Tax -> BOTH COMPLETED!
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

    // Disable county -> STOPPED once per group, then silence.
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

test("README shared-mode YAML examples (Pinal, Sacramento, Florida bulk) validate against readConfig", async () => {
  const readme = await readFile(join(process.cwd(), "README.md"), "utf8");
  const startIdx = readme.indexOf("## Shared-input multi-group mining");
  assert.ok(
    startIdx >= 0,
    "README missing Shared-input multi-group mining section",
  );
  const section = readme.slice(startIdx);
  const yamlBlocks = [...section.matchAll(/```yaml\n([\s\S]*?)```/g)].map(
    (m) => m[1],
  );
  assert.ok(
    yamlBlocks.length >= 3,
    "Expected at least 3 shared-mode YAML examples",
  );

  const parsedCounties = new Map<
    string,
    ReturnType<typeof readConfig>["counties"][string]
  >();
  for (const block of yamlBlocks) {
    const wrapped = block.includes("nodeId:")
      ? block
      : `nodeId: studio\nstorage:\n  provider: filesystem\n  root: /var/lib/elephant-miner/storage\n${block}`;
    const cfg = readConfig(wrapped);
    for (const [name, county] of Object.entries(cfg.counties)) {
      parsedCounties.set(name, county);
    }
  }

  const pinal = parsedCounties.get("pinal");
  assert.ok(pinal?.dataGroups, "Missing Pinal shared-mode example");
  assert.deepEqual(pinal.dataGroups, ["County", "Tax", "Sales History"]);
  assert.equal(pinal.state, "AZ");
  assert.ok(pinal.sources.assessor?.list);
  assert.equal(pinal.publish?.enabled, true);
  assert.equal(pinal.publish?.dryRun, false);

  const sac = parsedCounties.get("sacramento");
  assert.ok(sac?.dataGroups, "Missing Sacramento shared-mode example");
  assert.deepEqual(sac.dataGroups, ["Property Improvement"]);
  assert.equal(sac.state, "CA");
  assert.ok(sac.sources.permits_services1);
  assert.ok(sac.sources.permits_services5);
  assert.equal(sac.publish?.enabled, true);
  assert.equal(sac.publish?.dryRun, false);

  const hills = parsedCounties.get("hillsborough");
  assert.ok(hills?.dataGroups, "Missing Hillsborough bulk example");
  assert.deepEqual(hills.dataGroups, ["County"]);
  assert.equal(hills.state, "FL");
  assert.ok(hills.sources.hcpa_parcels);
  assert.ok(hills.sources.hcpa_owners);
  assert.ok(hills.sources.hcpa_exemptions);
  assert.ok(hills.sources.hcpa_sales);
  assert.ok(hills.assembly.parcels?.params);
  assert.ok((hills.assembly.parcels?.timeoutMs ?? 0) > 0);
  assert.equal(hills.publish?.enabled, true);
  assert.equal(hills.publish?.dryRun, false);
});
