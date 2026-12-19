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
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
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

function fakePublishCli(options: {
  planReport: () => unknown;
  fetch?: (row: string, source: string) => string;
  transform?: (tid: string) => {
    fail?: boolean;
    dataGroup: string;
    dataset: string;
  };
  failHash?: () => boolean;
}): Cli {
  return async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: options.planReport() };
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(
        args,
        (row, src) => options.fetch?.(row, src) ?? `raw:${row}`,
      );
    if (args[0] === "transform" && options.transform) {
      const tid = cliFlag(args, "--transform");
      const spec = options.transform(tid);
      if (spec.fail) return { ok: false, report: { error: `${tid} failed` } };
      await writeFile(cliFlag(args, "--output-zip"), `validated:${tid}`);
      return fakeTransformReport({
        transform: tid,
        dataset: spec.dataset,
        dataGroup: spec.dataGroup,
        state: cliFlag(args, "--state"),
        county: cliFlag(args, "--county"),
        commit: COMMIT_A,
      });
    }
    if (args[0] === "hash") {
      if (options.failHash?.())
        return { ok: false, report: { error: "hash failed" } };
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
        page = JSON.parse(await readFile(atlasPagePath, "utf8")) as CountyPage;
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
    assert.equal(item.beat.county, "04021");
    assert.equal(item.beat.source, "https://assessor.pinal.example.org/");
    assert.notEqual(item.beat.data_group, "mortgage");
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

test("SharedPublisher clears prior-pin uploadedSlots on switchPin so a failed build on the new pin cannot report COMPLETED upload", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "hb-switch-pin-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "parcels.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  let activeCommit = COMMIT_A;
  let failHash = false;
  const cli = fakePublishCli({
    planReport: () => ({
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
    }),
    failHash: () => failHash,
  });
  const atlas: AtlasClient = {
    page: async () => null,
    propose: async () => "https://github.com/elephant-xyz/atlas/pull/42",
    status: async () => "open",
  };

  let generation = 1;
  const countyBlock = () => ({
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
  });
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
            ...countyBlock(),
          },
        },
      }),
    );

  const { h, ownerFile } = await setupSharedNode(
    root,
    "pinal",
    countyBlock(),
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
    const cli = fakePublishCli({
      planReport: () => ({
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
      }),
      transform: (tid) => ({
        fail: tid === "taxes" && failTaxes,
        dataset: "parcels",
        dataGroup: tid === "property" ? "County" : "Tax",
      }),
    });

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

test("README shared-mode YAML examples validate against readConfig", async () => {
  const readme = await readFile(join(process.cwd(), "README.md"), "utf8");
  const startIdx = readme.indexOf("## Shared-input multi-group mining");
  assert.ok(startIdx >= 0);
  const yamlBlocks = [
    ...readme.slice(startIdx).matchAll(/```yaml\n([\s\S]*?)```/g),
  ].map((m) => m[1]);
  assert.equal(yamlBlocks.length, 3);

  const prefix =
    "nodeId: studio\nstorage:\n  provider: filesystem\n  root: /var/lib/elephant-miner/storage\n";
  const counties = yamlBlocks.flatMap((block) =>
    Object.entries(readConfig(prefix + block).counties),
  );
  assert.deepEqual(
    counties.map(([name]) => name),
    ["pinal", "sacramento", "hillsborough"],
  );
  for (const [, c] of counties) {
    assert.ok(c.dataGroups?.length);
    assert.equal(c.publish?.enabled, true);
    assert.equal(c.publish?.dryRun, false);
  }
});
