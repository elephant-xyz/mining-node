import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import AdmZip from "adm-zip";
import { createArchive } from "../src/archive.ts";
import type { CliConfigsWatcher } from "../src/cli-configs-watch.ts";
import { isSharedInputCounty, readConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import {
  county as countyTable,
  records,
  sources,
  steps,
} from "../src/county-schema.ts";
import {
  buildLegacyMigrationCandidate,
  commitLegacyDbMigration,
  LEGACY_ADOPTED_REASON,
  LEGACY_MIGRATED_RUN,
} from "../src/legacy-migration.ts";
import { continues } from "../src/mining-worker.ts";
import { writeJson } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import { openSettings } from "../src/settings.ts";
import {
  legacyAdoptionHintPath,
  ownerKey,
  ownerMarker,
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  createRuntimeHarness,
  openGate,
  openMigratedCounty,
  planReport,
  type ServiceDef,
} from "./shared-input-harness.ts";

const TREE_1 = "4".repeat(40);
const plentyDisk = async () => 500e9;

function makeZipBytes(name: string, body: string): Buffer {
  const zip = new AdmZip();
  zip.addFile(name, Buffer.from(body));
  return zip.toBuffer();
}

function jeffersonPlan(groups: string[], commit = COMMIT_A) {
  const sourcesMap: Record<string, { mode: "direct" | "list"; host: string }> =
    {};
  const datasetsMap: Record<string, { sources: string[] }> = {};
  const transformsMap: Record<string, { dataset: string }> = {};
  const publicationsMap: Record<string, string[]> = {};
  if (groups.some((g) => ["County", "Tax", "Sales History"].includes(g))) {
    sourcesMap.jeffersonexpress = {
      mode: "direct",
      host: "jeffersonexpress.capturecama.com",
    };
    datasetsMap.jeffersonexpress = { sources: ["jeffersonexpress"] };
  }
  if (groups.includes("County")) {
    transformsMap.county_jeffersonexpress = { dataset: "jeffersonexpress" };
    publicationsMap.County = ["county_jeffersonexpress"];
  }
  if (groups.includes("Tax")) {
    transformsMap.tax_jeffersonexpress_tax = { dataset: "jeffersonexpress" };
    publicationsMap.Tax = ["tax_jeffersonexpress_tax"];
  }
  if (groups.includes("Sales History")) {
    transformsMap.sales_history_jeffersonexpress = {
      dataset: "jeffersonexpress",
    };
    publicationsMap["Sales History"] = ["sales_history_jeffersonexpress"];
  }
  if (groups.includes("Mortgage")) {
    sourcesMap.landmarkweb = {
      mode: "list",
      host: "landmarkweb.jccal.org",
    };
    datasetsMap.landmarkweb = { sources: ["landmarkweb"] };
    transformsMap.mortgage_landmarkweb = { dataset: "landmarkweb" };
    publicationsMap.Mortgage = ["mortgage_landmarkweb"];
  }
  return {
    version: 1 as const,
    configCommit: commit,
    state: "AL",
    county: "jefferson",
    scriptCounty: "Jefferson",
    fips: "01073",
    dataGroups: groups,
    sources: sourcesMap,
    datasets: datasetsMap,
    transforms: transformsMap,
    publications: publicationsMap,
  };
}

test("unattended legacy prepare migration waits for settled version, caches candidate during drain, preserves site and validated outputs without re-downloads", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-prepare-migrate-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");
  const listPath = join(dir, "jefferson.csv");
  const row1 = JSON.stringify({ parcel_id: "0100000000000001" });
  const row2 = JSON.stringify({ parcel_id: "0100000000000002" });
  const row3 = JSON.stringify({ parcel_id: "0100000000000003" });
  await writeFile(
    listPath,
    "parcel_id\n0100000000000001\n0100000000000002\n0100000000000003\n",
  );

  const configPath = join(dir, "config.yaml");
  await writeFile(
    configPath,
    `nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${storageRoot}
counties:
  jefferson-county:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-cama
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: County
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      atlasRepo: elephant-xyz/atlas
  jefferson-tax:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-cama
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: Tax
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      atlasRepo: elephant-xyz/atlas
  jefferson-permits:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-permits
    hosts: [cityofbessemeral-energovweb.tylerhost.net]
    dataGroup: Property Improvement
    backfill: { startFrom: "2026-12-01", through: "2026-11-30" }
    prepare:
      source: cityofbessemeral-energovweb.tylerhost.net
    pacing: { minGapMs: 100, concurrency: 1 }
`,
  );

  const settings = await openSettings(configPath);
  await settings.commit();

  const countyPrep = join(root, "prepare", "jefferson-county", "county");
  const countyPub = join(root, "publish-runs", "jefferson-county", "county");
  await mkdir(join(countyPrep, ".completed"), { recursive: true });
  await mkdir(join(countyPrep, "list-abc", "prepared"), { recursive: true });
  await mkdir(join(countyPub, "validated"), { recursive: true });
  await writeFile(
    join(countyPrep, ".completed", "list-fetched.jsonl"),
    `${row1}\n${row2}\n`,
  );
  await writeFile(
    join(countyPrep, "list-abc", "prepared", "0001.zip"),
    makeZipBytes("input.json", row1),
  );
  await writeFile(
    join(countyPrep, "list-abc", "prepared", "0002.zip"),
    makeZipBytes("input.json", row2),
  );
  await writeFile(
    join(countyPub, "validated", "list-abc-0001.zip"),
    makeZipBytes("data/property.json", '{"parcel":"1"}'),
  );

  const taxPrep = join(root, "prepare", "jefferson-tax", "tax");
  const taxPub = join(root, "publish-runs", "jefferson-tax", "tax");
  await mkdir(join(taxPrep, ".completed"), { recursive: true });
  await mkdir(join(taxPub, "validated"), { recursive: true });
  await writeFile(
    join(taxPrep, ".completed", "list-fetched.jsonl"),
    `${row1}\n${row2}\n`,
  );
  await writeFile(
    join(taxPub, "validated", "list-abc-0001.zip"),
    makeZipBytes("data/tax.json", '{"parcel":"1"}'),
  );
  await writeFile(
    join(taxPub, "validated", "list-abc-0002.zip"),
    makeZipBytes("data/tax.json", '{"parcel":"2"}'),
  );

  const watcher: CliConfigsWatcher = {
    async countyTree() {
      return { headSha: COMMIT_A, countyTreeSha: TREE_1 };
    },
    async countyTreeAtCommit() {
      return TREE_1;
    },
  };

  let planCalls = 0;
  let transformedRawCount = 0;
  const rt = services(
    await settings.load(),
    "http://127.0.0.1:18080",
    settings.load,
    {
      root,
      gate: openGate,
      diskProbe: plentyDisk,
      cliConfigsWatcher: watcher,
      rawConfig: settings.raw,
      migrateLegacySettings: settings.migrateLegacy,
      resolve: async () => ({
        version: "2.12.0",
        cli: async (args) => {
          if (args.includes("--plan")) {
            planCalls++;
            const groups: string[] = [];
            for (let i = 0; i < args.length; i++) {
              if (args[i] === "--data-group") groups.push(args[i + 1]);
            }
            if (groups.includes("Property Improvement")) {
              return { ok: false, report: { error: "unsupported group" } };
            }
            return { ok: true, report: planReport(jeffersonPlan(groups)) };
          }
          if (args[0] === "transform") {
            transformedRawCount++;
            const outIdx = args.indexOf("--output-zip");
            await writeFile(
              args[outIdx + 1],
              makeZipBytes("data/property.json", '{"parcel":"2"}'),
            );
            return { ok: true, report: { command: "transform" } };
          }
          if (args[0] === "validate") {
            return {
              ok: true,
              report: {
                command: "validate",
                valid: true,
                error_count: 0,
                data_groups: 1,
              },
            };
          }
          return { ok: true, report: {} };
        },
      }),
    },
  );
  t.after(() => rt.close());

  const h = createRuntimeHarness(rt.definitions as unknown as ServiceDef[]);

  // Pass 1: First pass of this version does NOT migrate (rollback safety).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls, 0);

  // Finish the workers started in Pass 1 so Pass 2 sees idle legacy workers.
  for (const name of ["jefferson-county", "jefferson-tax"]) {
    for (const stage of ["prepare", "transform", "publish"] as const) {
      await h.invoke("HarvestFleet", "studio", "miningDone", {
        name,
        stage,
        again: false,
      });
    }
  }
  h.sent.splice(0);

  // Pass 2: Version is settled -> probes Manifest v1, caches candidate, pauses
  // prepare/publish, and keeps transform eligible in the main loop.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const planCallsAfterProbe = planCalls;
  assert.ok(planCallsAfterProbe > 0);
  const status2 = (await h.invoke("HarvestFleet", "studio", "status")) as {
    counties: Record<string, string>;
  };
  assert.equal(status2.counties["jefferson-county"], "migrating");
  assert.equal(status2.counties["jefferson-tax"], "migrating");

  // Advance past the 60s `after:` cooldown so the main loop dispatches ONLY
  // `transform` (never `prepare` or `publish`, which are paused for 24h).
  h.advanceClock(61_000);
  h.sent.splice(0);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const transformCalls = h.sent.filter(
    (m) =>
      m.to === "MiningWorker" &&
      (m.key === "jefferson-county-transform" ||
        m.key === "jefferson-tax-transform"),
  );
  const prepareCalls = h.sent.filter(
    (m) =>
      m.to === "MiningWorker" &&
      (m.key === "jefferson-county-prepare" ||
        m.key === "jefferson-tax-prepare"),
  );
  assert.ok(transformCalls.length >= 1);
  assert.equal(prepareCalls.length, 0);
  h.sent.splice(0);
  for (const call of transformCalls) {
    await h.invoke("MiningWorker", call.key, "advance", call.input);
  }
  assert.equal(transformedRawCount, 1);
  assert.equal(
    existsSync(join(countyPub, "validated", "list-abc-0002.zip")),
    true,
  );
  for (const doneMsg of h.sent.filter((m) => m.method === "miningDone")) {
    await h.invoke("HarvestFleet", "studio", "miningDone", doneMsg.input);
  }
  // Even if prepare reports again:true while paused, it must stay paused!
  await h.invoke("HarvestFleet", "studio", "miningDone", {
    name: "jefferson-county",
    stage: "prepare",
    again: true,
  });

  // Pass 4: Reuses cached candidate (ZERO extra planCounty calls!), sees no
  // remaining raw ZIPs, and commits DB migration, hints, and config!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(planCalls, planCallsAfterProbe);

  const nextCfg = await settings.load();
  assert.equal(nextCfg.counties["jefferson-tax"], undefined);
  assert.ok(nextCfg.counties["jefferson-permits"]);
  const migrated = nextCfg.counties["jefferson-county"];
  assert.ok(migrated && isSharedInputCounty(migrated));
  assert.deepEqual(migrated.dataGroups, ["County", "Tax"]);
  assert.equal(migrated.sources.jeffersonexpress?.list, listPath);
  // Legacy site preserved to retain SitePacer daily caps & challenge state!
  assert.equal(migrated.sources.jeffersonexpress?.site, "jefferson-cama");
  assert.equal(migrated.publish?.dryRun, true);

  assert.equal(
    existsSync(join(dir, "counties", "jefferson-county.legacy.bak")),
    true,
  );
  assert.equal(
    existsSync(join(dir, "counties", "jefferson-tax.legacy.bak")),
    true,
  );
  assert.equal(
    existsSync(legacyAdoptionHintPath(root, "01073", "county")),
    true,
  );
  assert.equal(existsSync(legacyAdoptionHintPath(root, "01073", "tax")), true);

  const db = openCountyDb(root, "01073");
  t.after(() => db.$client.close());
  assert.ok(db.select().from(countyTable).get()?.migratedAt);
  const migratedRecs = db.select().from(records).all();
  assert.equal(migratedRecs.length, 2);
  assert.deepEqual(migratedRecs.map((r) => r.row).sort(), [row1, row2]);
  assert.ok(migratedRecs.every((r) => r.runId === LEGACY_MIGRATED_RUN));
  assert.ok(migratedRecs.every((r) => r.cleanupPhase === "deleted"));
  const migratedSteps = db.select().from(steps).all();
  assert.equal(migratedSteps.length, 4);
  assert.ok(
    migratedSteps.every(
      (s) => s.status === "skipped" && s.reason === LEGACY_ADOPTED_REASON,
    ),
  );
  assert.equal(db.select().from(sources).all().length, 1);

  // SharedPublisher adopts unpublished consolidated publish-runs/jefferson-tax/tax
  // cleanly using the adoption hint.
  const pubKey = sharedPublisherKey("01073", "Tax");
  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
    fromFleet: true,
  });
  const pubStatus = (await h.invoke(
    "SharedPublisher",
    pubKey,
    "status",
  )) as SharedPublisherStatus;
  assert.equal(pubStatus.legacyAdoption?.checked, true);
  assert.equal(pubStatus.legacyAdoption?.adopted?.recordCount, 2);
  assert.equal(pubStatus.counts.legacyRecords, 2);
  assert.notEqual(pubStatus.stage, "blocked");
  assert.ok(!migratedRecs.some((r) => r.row === row3));
});

test("SharedPublisher adopts legacy MortgagePublisher loans and enforces ownership on unhinted directories", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-mortgage-adopt-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");

  const cfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${storageRoot}
counties:
  jefferson:
    enabled: true
    owner: studio
    state: AL
    hosts: [landmarkweb.jccal.org]
    dataGroups: [Mortgage]
    sources:
      landmarkweb:
        hosts: [landmarkweb.jccal.org]
        backfill: { startFrom: "2026-12-01", through: "2026-11-01" }
        pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      atlasRepo: elephant-xyz/atlas
`);

  const jeff = cfg.counties.jefferson;
  assert.ok(isSharedInputCounty(jeff));
  await createArchive(cfg.storage).put(
    ownerKey("jefferson"),
    ownerMarker(jeff),
  );
  openMigratedCounty(t, root, jeffersonPlan(["Mortgage"]));

  const mortgageDir = join(root, "publish", "jefferson-mtg");
  await mkdir(join(mortgageDir, "loans", "2026-1001"), { recursive: true });
  await mkdir(join(mortgageDir, "loans", "2026-1002"), { recursive: true });
  await writeFile(
    join(mortgageDir, "loans", "2026-1001", "transformed.zip"),
    makeZipBytes("data/loan_1.json", '{"loan":1}'),
  );
  await writeFile(
    join(mortgageDir, "loans", "2026-1002", "transformed.zip"),
    makeZipBytes("data/loan_1.json", '{"loan":2}'),
  );
  await writeJson(join(mortgageDir, "state.json"), {
    plan: {
      keys: ["2026-1001", "2026-1002"],
      inputs: { "2026-1001": "h1", "2026-1002": "h2" },
    },
    loans: {
      "2026-1001": { input: "h1" },
      "2026-1002": { input: "h2" },
    },
  });
  await writeJson(join(mortgageDir, "last.json"), {
    at: 1_700_000_000_000,
    cid: "bafyreilegacymortgagecid111",
    loans: 1,
    keys: ["2026-1001"],
    cids: ["bafyreilegacymortgagecid111"],
    pr: "https://github.com/elephant-xyz/atlas/pull/42",
  });
  await mkdir(join(root, "publish-shared", "01073", "mortgage"), {
    recursive: true,
  });
  await writeJson(legacyAdoptionHintPath(root, "01073", "mortgage"), {
    version: 1,
    kind: "mortgage",
    entryName: "jefferson-mtg",
    owner: "studio",
    fips: "01073",
    groupKey: "mortgage",
  });

  const rt = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    diskProbe: plentyDisk,
    atlas: { page: async () => null },
    resolve: async () => ({
      version: "2.12.0",
      cli: async (args) => {
        if (args.includes("--plan")) {
          return { ok: true, report: planReport(jeffersonPlan(["Mortgage"])) };
        }
        return { ok: true, report: {} };
      },
    }),
  });
  t.after(() => rt.close());

  const h = createRuntimeHarness(rt.definitions as unknown as ServiceDef[]);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pubKey = sharedPublisherKey("01073", "Mortgage");
  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
    fromFleet: true,
  });

  const status = (await h.invoke(
    "SharedPublisher",
    pubKey,
    "status",
  )) as SharedPublisherStatus;
  assert.equal(status.legacyAdoption?.checked, true);
  assert.equal(status.legacyAdoption?.adopted?.recordCount, 2);
  assert.equal(status.counts.legacyRecords, 2);
  assert.equal(status.last?.cid, "bafyreilegacymortgagecid111");
});

test("unattended legacy archive/mortgage migration waits for DocumentLedger queue and HarvestCounty gaps before migrating", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-harvest-migrate-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");
  const pkgPath = join(dir, "handler.zip");
  const pkgBytes = makeZipBytes("handler.js", "export default {}");
  await writeFile(pkgPath, pkgBytes);
  const pkgSha = createHash("sha256").update(pkgBytes).digest("hex");

  const configPath = join(dir, "config.yaml");
  await writeFile(
    configPath,
    `nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${storageRoot}
counties:
  jefferson:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-landmark
    hosts: [landmarkweb.jccal.org]
    packagePath: ${pkgPath}
    sha256: "${pkgSha}"
    docTypes: [MTG]
    backfill: { startFrom: "2026-12-01", through: "2026-11-01", pass: initial }
    recent: { timeZone: America/Chicago, runAt: "02:00", lookbackDays: 7 }
    pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      onBackfillEnd: true
      atlasRepo: elephant-xyz/atlas
`,
  );

  const settings = await openSettings(configPath);
  await settings.commit();

  const watcher: CliConfigsWatcher = {
    async countyTree() {
      return { headSha: COMMIT_A, countyTreeSha: TREE_1 };
    },
    async countyTreeAtCommit() {
      return TREE_1;
    },
  };

  const rt = services(
    await settings.load(),
    "http://127.0.0.1:18080",
    settings.load,
    {
      root,
      gate: openGate,
      diskProbe: plentyDisk,
      cliConfigsWatcher: watcher,
      rawConfig: settings.raw,
      migrateLegacySettings: settings.migrateLegacy,
      resolve: async () => ({
        version: "2.12.0",
        cli: async (args) => {
          if (args.includes("--plan")) {
            return {
              ok: true,
              report: planReport(jeffersonPlan(["Mortgage"])),
            };
          }
          return { ok: true, report: {} };
        },
      }),
    },
  );
  t.after(() => rt.close());

  const h = createRuntimeHarness(rt.definitions as unknown as ServiceDef[]);
  // Seed legacy HarvestCounty with queued ledger row + a gap: must wait!
  await h.invoke("DocumentLedger", "jefferson", "enqueue", {
    lane: "history",
    rows: [
      {
        state: "AL",
        county: "jefferson",
        recordDate: "2026-11-16",
        instrumentNumber: "1",
        requestIdentifier: "req-1",
      },
    ],
  });
  h.stores.set(
    "HarvestCounty::jefferson",
    new Map<string, unknown>([
      ["history:initial", "2026-11-15"],
      [
        "gaps",
        [
          {
            slice: { date: "2026-11-20" },
            attempt: 1,
            reasons: ["truncated"],
            due: 0,
          },
        ],
      ],
      [
        "progress",
        {
          cursor: "2026-11-15",
          lastRecent: "2026-11-30",
          gaps: 1,
          unverified: 0,
        },
      ],
    ]),
  );

  // Pass 1 (settle version) + Pass 2 (sees queued row & gap -> does NOT migrate!)
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "jefferson",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "jefferson",
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    isSharedInputCounty((await settings.load()).counties.jefferson),
    false,
  );

  // Clear queue & gaps, finish in-flight HarvestCounty -> now migrates cleanly!
  await h.invoke("DocumentLedger", "jefferson", "finish", {
    lane: "history",
    head: 0,
    outcomes: ["stored"],
    retryMs: 60000,
  });
  h.stores.get("HarvestCounty::jefferson")!.set("gaps", []);
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "jefferson",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "jefferson",
  });
  // Pass 3: Pauses HarvestCounty while its pass-3 advance is in flight.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  // Simulate the in-flight pass-3 advance enqueueing a new row before calling
  // done (which transitions busy -> "migrating"). The next reconcile must NOT
  // deadlock: the trailing sweep must release the pause so HarvestCounty can
  // resume and drain the newly queued row!
  await h.invoke("DocumentLedger", "jefferson", "enqueue", {
    lane: "history",
    rows: [
      {
        state: "AL",
        county: "jefferson",
        recordDate: "2026-11-15",
        instrumentNumber: "2",
        requestIdentifier: "req-2",
      },
    ],
  });
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "jefferson",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "jefferson",
  });
  // Pass 4: Sees newly queued row while paused -> sweep releases busy:"migrating"!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    h.stores.get("HarvestFleet::studio")?.get("busy:jefferson"),
    undefined,
  );
  assert.equal(
    h.stores.get("HarvestFleet::studio")?.get("legacyPause:jefferson"),
    undefined,
  );

  // Pass 5: Main loop dispatches HarvestCounty again to drain req-2!
  h.sent.splice(0);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.ok(
    h.sent.some((m) => m.to === "HarvestCounty" && m.key === "jefferson"),
  );
  await h.invoke("DocumentLedger", "jefferson", "finish", {
    lane: "history",
    head: 1,
    outcomes: ["stored"],
    retryMs: 60000,
  });
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "jefferson",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "jefferson",
  });

  // Pass 6 arms pause; finish its in-flight advance; Pass 7 commits!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke("HarvestFleet", "studio", "done", {
    name: "jefferson",
    again: false,
  });
  await h.invoke("HarvestFleet", "studio", "publishDone", {
    name: "jefferson",
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");

  const nextCfg = await settings.load();
  const migrated = nextCfg.counties.jefferson;
  assert.ok(migrated && isSharedInputCounty(migrated));
  assert.deepEqual(migrated.dataGroups, ["Mortgage"]);
  assert.equal(migrated.sources.landmarkweb?.site, "jefferson-landmark");
  assert.equal(migrated.sources.landmarkweb?.backfill?.through, "2026-11-01");
  assert.equal(
    migrated.sources.landmarkweb?.recent?.timeZone,
    "America/Chicago",
  );

  const db = openCountyDb(root, "01073");
  t.after(() => db.$client.close());
  const srcRow = db.select().from(sources).all()[0];
  assert.equal(srcRow?.sourceId, "landmarkweb");
  assert.equal(srcRow?.progress.cursor, "2026-11-15");
  assert.equal(srcRow?.progress.lastRecent, "2026-11-30");
  assert.equal(srcRow?.progress.pass, "initial");

  assert.equal(existsSync(join(dir, "counties", "jefferson.legacy.bak")), true);
  const newYaml = await readFile(
    join(dir, "counties", "jefferson.yaml"),
    "utf8",
  );
  assert.match(newYaml, /dataGroups:/);
});

test("buildLegacyMigrationCandidate enforces per-entry host consent, publish agreement, and mode compatibility", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-refuse-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const listPath = join(dir, "jefferson.csv");
  await writeFile(listPath, "parcel_id\n0100000000000001\n");

  const cfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${join(dir, "archive")}
counties:
  jefferson-county:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-county
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: County
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
    publish: { enabled: true, dryRun: false, atlasRepo: elephant-xyz/atlas }
  jefferson-tax:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-tax
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: Tax
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
    publish: { enabled: true, dryRun: true, atlasRepo: elephant-xyz/atlas }
`);
  const rawConfig = {
    nodeId: "studio",
    heartbeat: false,
    storage: { provider: "filesystem", root: join(dir, "archive") },
    counties: {
      "jefferson-county": {
        enabled: true,
        owner: "studio",
        state: "AL",
        site: "jefferson-county",
        hosts: ["jeffersonexpress.capturecama.com"],
        dataGroup: "County",
        prepare: { source: "jeffersonexpress.capturecama.com", list: listPath },
        pacing: { minGapMs: 100, concurrency: 1 },
        publish: {
          enabled: true,
          dryRun: false,
          atlasRepo: "elephant-xyz/atlas",
        },
      },
      "jefferson-tax": {
        enabled: true,
        owner: "studio",
        state: "AL",
        site: "jefferson-tax",
        hosts: ["jeffersonexpress.capturecama.com"],
        dataGroup: "Tax",
        prepare: { source: "jeffersonexpress.capturecama.com", list: listPath },
        pacing: { minGapMs: 100, concurrency: 1 },
        publish: {
          enabled: true,
          dryRun: true,
          atlasRepo: "elephant-xyz/atlas",
        },
      },
    },
  };
  const countyEntry = {
    name: "jefferson-county",
    config: cfg.counties["jefferson-county"] as Exclude<
      (typeof cfg.counties)[string],
      { dataGroups: string[] }
    >,
  };
  const taxEntry = {
    name: "jefferson-tax",
    config: cfg.counties["jefferson-tax"] as Exclude<
      (typeof cfg.counties)[string],
      { dataGroups: string[] }
    >,
  };
  const canonical = {
    state: "AL",
    county: "jefferson",
    scriptCounty: "Jefferson",
    fips: "01073",
  };

  // Siblings disagreeing on dryRun (live vs dryRun) must be refused.
  const dryRunMismatch = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical,
    entries: [countyEntry, taxEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => ({
      ok: true,
      report: planReport(jeffersonPlan(["County", "Tax"])),
    }),
  });
  assert.equal(dryRunMismatch.kind, "incompatible");

  // Unconsented host must be refused.
  const badHost = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical,
    entries: [countyEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      const plan = jeffersonPlan(["County"]);
      plan.sources.jeffersonexpress.host = "unconsented.example.org";
      return { ok: true, report: planReport(plan) };
    },
  });
  assert.equal(badHost.kind, "incompatible");

  // Mode mismatch must be refused.
  const badMode = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical,
    entries: [countyEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      const plan = jeffersonPlan(["County"]);
      plan.sources.jeffersonexpress.mode = "list";
      return { ok: true, report: planReport(plan) };
    },
  });
  assert.equal(badMode.kind, "incompatible");

  // Transient CLI throw must be classified as transient, not incompatible.
  const transient = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical,
    entries: [countyEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      throw Error("CLI timeout");
    },
  });
  assert.equal(transient.kind, "transient");

  // Assembled datasets are refused by unattended legacy migration.
  const assembled = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical,
    entries: [countyEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      const plan = jeffersonPlan(["County"]);
      (
        plan.datasets.jeffersonexpress as {
          sources: string[];
          assemble?: string;
        }
      ).assemble = "by_parcel";
      return { ok: true, report: planReport(plan) };
    },
  });
  assert.equal(assembled.kind, "incompatible");

  // Merged list-mode entries with differing backfill passes must be refused.
  const passCfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${join(dir, "archive")}
counties:
  jefferson-m1:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-lm
    hosts: [landmarkweb.jccal.org]
    dataGroup: Mortgage
    prepare:
      source: landmarkweb.jccal.org
    backfill: { startFrom: "2026-12-01", through: "2026-11-01", pass: pass-a }
    pacing: { minGapMs: 100, concurrency: 1 }
  jefferson-m2:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-lm
    hosts: [landmarkweb.jccal.org]
    dataGroup: Deeds
    prepare:
      source: landmarkweb.jccal.org
    backfill: { startFrom: "2026-12-01", through: "2026-11-01", pass: pass-b }
    pacing: { minGapMs: 100, concurrency: 1 }
`);
  const passEntries = ["jefferson-m1", "jefferson-m2"].map((name) => ({
    name,
    config: passCfg.counties[name] as Exclude<
      (typeof passCfg.counties)[string],
      { dataGroups: string[] }
    >,
  }));
  const passMismatch = await buildLegacyMigrationCandidate({
    cfg: passCfg,
    rawConfig: {
      nodeId: "studio",
      heartbeat: false,
      storage: { provider: "filesystem", root: join(dir, "archive") },
      counties: {
        "jefferson-m1": {
          enabled: true,
          owner: "studio",
          state: "AL",
          site: "jefferson-lm",
          hosts: ["landmarkweb.jccal.org"],
          dataGroup: "Mortgage",
          prepare: { source: "landmarkweb.jccal.org" },
          backfill: {
            startFrom: "2026-12-01",
            through: "2026-11-01",
            pass: "pass-a",
          },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
        "jefferson-m2": {
          enabled: true,
          owner: "studio",
          state: "AL",
          site: "jefferson-lm",
          hosts: ["landmarkweb.jccal.org"],
          dataGroup: "Deeds",
          prepare: { source: "landmarkweb.jccal.org" },
          backfill: {
            startFrom: "2026-12-01",
            through: "2026-11-01",
            pass: "pass-b",
          },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    canonical,
    entries: passEntries,
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => ({
      ok: true,
      report: planReport({
        version: 1,
        state: "AL",
        county: "jefferson",
        scriptCounty: "Jefferson",
        fips: "01073",
        configCommit: COMMIT_A,
        dataGroups: ["Mortgage", "Deeds"],
        sources: {
          landmarkweb: { mode: "list", host: "landmarkweb.jccal.org" },
        },
        datasets: { landmarkweb: { sources: ["landmarkweb"] } },
        transforms: {
          mortgage: { dataset: "landmarkweb" },
          deeds: { dataset: "landmarkweb" },
        },
        publications: { Mortgage: ["mortgage"], Deeds: ["deeds"] },
      }),
    }),
  });
  assert.equal(passMismatch.kind, "incompatible");
});

test("commitLegacyDbMigration refuses overwriting an independently migrated county DB", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-existing-db-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const listPath = join(dir, "jefferson.csv");
  await writeFile(listPath, "parcel_id\n0100000000000001\n");

  const plan = jeffersonPlan(["County"]);
  // Simulate an independently migrated dataGroups DB already existing for 01073.
  openMigratedCounty(t, root, plan);

  const cfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${join(dir, "archive")}
counties:
  jefferson-county:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-county
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: County
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
`);
  const entry = {
    name: "jefferson-county",
    config: cfg.counties["jefferson-county"] as Exclude<
      (typeof cfg.counties)[string],
      { dataGroups: string[] }
    >,
  };
  const probe = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig: {
      nodeId: "studio",
      heartbeat: false,
      storage: { provider: "filesystem", root: join(dir, "archive") },
      counties: {
        "jefferson-county": {
          enabled: true,
          owner: "studio",
          state: "AL",
          site: "jefferson-county",
          hosts: ["jeffersonexpress.capturecama.com"],
          dataGroup: "County",
          prepare: {
            source: "jeffersonexpress.capturecama.com",
            list: listPath,
          },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    canonical: {
      state: "AL",
      county: "jefferson",
      scriptCounty: "Jefferson",
      fips: "01073",
    },
    entries: [entry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => ({ ok: true, report: planReport(plan) }),
  });
  assert.equal(probe.kind, "candidate");

  await assert.rejects(
    commitLegacyDbMigration({
      root,
      candidate: probe.candidate,
      snapshots: {},
    }),
    /already migrated independently/,
  );
  // A refused migration must not leave orphan adoption hints behind.
  assert.equal(
    existsSync(legacyAdoptionHintPath(root, "01073", "county")),
    false,
  );

  // `continues()` stops prepare workers when fleet verdict is "migrating"
  // while letting transform drain continue.
  const countyObj = { ...entry.config, county: entry.name };
  assert.equal(
    continues(
      { counties: { [entry.name]: "migrating" } },
      countyObj,
      "prepare",
    ),
    false,
  );
  assert.equal(
    continues(
      { counties: { [entry.name]: "migrating" } },
      countyObj,
      "transform",
    ),
    true,
  );
});

test("commitLegacyDbMigration re-seeds cleanly at same or newer commit and preserves date retries", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-reseed-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const listPath = join(dir, "jefferson.csv");
  const row1 = JSON.stringify({ parcel_id: "0100000000000001" });
  const row2 = JSON.stringify({ parcel_id: "0100000000000002" });
  const row3 = JSON.stringify({ parcel_id: "0100000000000003" });
  await writeFile(
    listPath,
    "parcel_id\n0100000000000001\n0100000000000002\n0100000000000003\n",
  );

  const prepDir = join(root, "prepare", "jefferson-county", "county");
  await mkdir(join(prepDir, ".completed"), { recursive: true });
  await writeFile(
    join(prepDir, ".completed", "list-fetched.jsonl"),
    `${row2}\n${row3}\n`,
  );

  const cfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${join(dir, "archive")}
counties:
  jefferson-county:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-county
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: County
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
`);
  const entry = {
    name: "jefferson-county",
    config: cfg.counties["jefferson-county"] as Exclude<
      (typeof cfg.counties)[string],
      { dataGroups: string[] }
    >,
  };
  const makeProbe = (commit: string) =>
    buildLegacyMigrationCandidate({
      cfg,
      rawConfig: {
        nodeId: "studio",
        heartbeat: false,
        storage: { provider: "filesystem", root: join(dir, "archive") },
        counties: {
          "jefferson-county": {
            enabled: true,
            owner: "studio",
            state: "AL",
            site: "jefferson-county",
            hosts: ["jeffersonexpress.capturecama.com"],
            dataGroup: "County",
            prepare: {
              source: "jeffersonexpress.capturecama.com",
              list: listPath,
            },
            pacing: { minGapMs: 100, concurrency: 1 },
          },
        },
      },
      canonical: {
        state: "AL",
        county: "jefferson",
        scriptCounty: "Jefferson",
        fips: "01073",
      },
      entries: [entry],
      headSha: commit,
      countyTreeSha: TREE_1,
      cli: async () => ({
        ok: true,
        report: planReport(jeffersonPlan(["County"], commit)),
      }),
    });

  // First attempt seeds [row2, row3] under COMMIT_A (simulating failure after DB seed).
  const first = await makeProbe(COMMIT_A);
  assert.equal(first.kind, "candidate");
  await commitLegacyDbMigration({
    root,
    candidate: first.candidate,
    snapshots: {},
  });

  // Same-commit retry after row1 (which sorts FIRST) was fetched must not drop
  // row1 or duplicate row3 when archiveId indices shift.
  await writeFile(
    join(prepDir, ".completed", "list-fetched.jsonl"),
    `${row2}\n${row3}\n${row1}\n`,
  );
  await commitLegacyDbMigration({
    root,
    candidate: first.candidate,
    snapshots: {},
  });
  {
    const db = openCountyDb(root, "01073");
    try {
      const sameRecs = db.select().from(records).all();
      assert.deepEqual(
        sameRecs.map((r) => r.row),
        [row1, row2, row3],
      );
    } finally {
      db.$client.close();
    }
  }

  // Retry under a newer commit replaces the prior commit's legacy seed cleanly.
  const COMMIT_NEW = "b".repeat(40);
  const second = await makeProbe(COMMIT_NEW);
  assert.equal(second.kind, "candidate");
  await commitLegacyDbMigration({
    root,
    candidate: second.candidate,
    snapshots: {},
  });

  const db = openCountyDb(root, "01073");
  t.after(() => db.$client.close());
  assert.equal(db.select().from(countyTable).get()?.configCommit, COMMIT_NEW);
  assert.deepEqual(
    db
      .select()
      .from(records)
      .all()
      .map((r) => r.row),
    [row1, row2, row3],
  );

  // List-mode prepare preserves non-list date retries into SourceProgress
  // AND seeds already-fetched rows of each retry run so SourceWorker never
  // re-downloads them when retrying the date.
  const listRoot = join(dir, "list-data");
  const dateRetry = {
    date: "2026-11-20",
    run: "2026-11-20-backfill-initial",
    due: 123456,
    attempt: 2,
  };
  const retryRow1 = JSON.stringify({ instrument: "1001" });
  const retryRow2 = JSON.stringify({ instrument: "1002" });
  const retryRow3 = JSON.stringify({ instrument: "1003" });
  const retryDir = join(
    listRoot,
    "prepare",
    "jefferson-lm",
    "mortgage",
    dateRetry.run,
  );
  await mkdir(retryDir, { recursive: true });
  await writeFile(
    join(retryDir, "rows.jsonl"),
    `${retryRow1}\n${retryRow2}\n${retryRow3}\n`,
  );
  await writeJson(join(retryDir, "progress.json"), {
    next: 2,
    failed: [{ record: 2, error: "HTTP 500" }],
  });
  const listCfg = readConfig(`nodeId: studio
heartbeat: false
storage:
  provider: filesystem
  root: ${join(dir, "archive")}
counties:
  jefferson-lm:
    enabled: true
    owner: studio
    state: AL
    site: jefferson-lm
    hosts: [landmarkweb.jccal.org]
    dataGroup: Mortgage
    prepare:
      source: landmarkweb.jccal.org
    backfill: { startFrom: "2026-12-01", through: "2026-11-01", pass: initial }
    pacing: { minGapMs: 100, concurrency: 1 }
`);
  const lmEntry = {
    name: "jefferson-lm",
    config: listCfg.counties["jefferson-lm"] as Exclude<
      (typeof listCfg.counties)[string],
      { dataGroups: string[] }
    >,
  };
  const lmProbe = await buildLegacyMigrationCandidate({
    cfg: listCfg,
    rawConfig: {
      nodeId: "studio",
      heartbeat: false,
      storage: { provider: "filesystem", root: join(dir, "archive") },
      counties: {
        "jefferson-lm": {
          enabled: true,
          owner: "studio",
          state: "AL",
          site: "jefferson-lm",
          hosts: ["landmarkweb.jccal.org"],
          dataGroup: "Mortgage",
          prepare: { source: "landmarkweb.jccal.org" },
          backfill: {
            startFrom: "2026-12-01",
            through: "2026-11-01",
            pass: "initial",
          },
          pacing: { minGapMs: 100, concurrency: 1 },
        },
      },
    },
    canonical: {
      state: "AL",
      county: "jefferson",
      scriptCounty: "Jefferson",
      fips: "01073",
    },
    entries: [lmEntry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => ({
      ok: true,
      report: planReport(jeffersonPlan(["Mortgage"], COMMIT_A)),
    }),
  });
  assert.equal(lmProbe.kind, "candidate");
  await commitLegacyDbMigration({
    root: listRoot,
    candidate: lmProbe.candidate,
    snapshots: {
      "jefferson-lm": {
        prepareStatus: {
          cursor: "2026-11-18",
          pass: "initial",
          retries: [
            dateRetry,
            { date: "list", run: "list-abc", due: 999, attempt: 1 },
          ],
        },
      },
    },
  });
  const lmDb = openCountyDb(listRoot, "01073");
  t.after(() => lmDb.$client.close());
  const lmSrc = lmDb.select().from(sources).all()[0];
  assert.deepEqual(lmSrc?.progress.retries, [dateRetry]);
  // Only row 1 (fetched, not failed, <= next) is seeded under dateRetry.run!
  const retrySeeded = lmDb.select().from(records).all();
  assert.deepEqual(
    retrySeeded.map((r) => ({ runId: r.runId, row: r.row })),
    [{ runId: dateRetry.run, row: retryRow1 }],
  );
});
