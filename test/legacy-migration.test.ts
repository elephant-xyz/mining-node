import assert from "node:assert/strict";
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
  LEGACY_ADOPTED_REASON,
  LEGACY_MIGRATED_RUN,
} from "../src/legacy-migration.ts";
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

test("unattended legacy prepare migration drains untransformed ZIPs, consolidates entries, preserves validated outputs and CSV progress without re-downloads", async (t) => {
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

  // Two legacy prepare entries for Jefferson, AL (County + Tax) plus one
  // Property Improvement entry not yet in Manifest v1.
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
    site: jefferson-county
    hosts: [jeffersonexpress.capturecama.com]
    dataGroup: County
    prepare:
      source: jeffersonexpress.capturecama.com
      list: ${listPath}
    pacing: { minGapMs: 100, concurrency: 1 }
    publish:
      enabled: true
      dryRun: true
      onBackfillEnd: true
      atlasRepo: elephant-xyz/atlas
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
    publish:
      enabled: true
      dryRun: true
      onBackfillEnd: true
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

  // Seed legacy data on disk:
  // - jefferson-county: row1 already validated, row2 raw prepared (needs drain!)
  // - jefferson-tax: row1 and row2 already validated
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
    async hasManifest() {
      return true;
    },
  };

  let transformedRawCount = 0;
  const rt = services(
    await settings.load(),
    "http://127.0.0.1:18080",
    settings.load,
    {
      root,
      gate: openGate,
      cliConfigsWatcher: watcher,
      rawConfig: settings.raw,
      migrateLegacySettings: settings.migrateLegacy,
      resolve: async () => ({
        version: "2.12.0",
        cli: async (args) => {
          if (args.includes("--plan")) {
            const groups: string[] = [];
            for (let i = 0; i < args.length; i++) {
              if (args[i] === "--data-group") groups.push(args[i + 1]);
            }
            // Manifest covers County & Tax, NOT Property Improvement.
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

  // Pass 1: Detects Manifest v1 for County + Tax (leaving Property Improvement
  // untouched), sees 1 raw untransformed ZIP (0002.zip) in jefferson-county,
  // stops prepare and dispatches legacy transform drain!
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const status1 = (await h.invoke("HarvestFleet", "studio", "status")) as {
    counties: Record<string, string>;
  };
  assert.equal(status1.counties["jefferson-county"], "migrating");
  assert.equal(status1.counties["jefferson-tax"], "migrating");
  assert.equal(status1.counties["jefferson-permits"], "assigned");

  // Run the dispatched legacy transform drain (no prepare should have been dispatched!).
  const drainedMessages = h.sent.splice(0);
  const transformCalls = drainedMessages.filter(
    (m) => m.to === "MiningWorker" && m.key === "jefferson-county-transform",
  );
  const prepareCalls = drainedMessages.filter(
    (m) =>
      m.to === "MiningWorker" &&
      (m.key === "jefferson-county-prepare" ||
        m.key === "jefferson-tax-prepare"),
  );
  assert.equal(transformCalls.length, 1);
  assert.equal(prepareCalls.length, 0);

  await h.invoke(
    "MiningWorker",
    "jefferson-county-transform",
    "advance",
    transformCalls[0].input,
  );
  assert.equal(transformedRawCount, 1);
  assert.equal(
    existsSync(join(countyPub, "validated", "list-abc-0002.zip")),
    true,
  );
  // Deliver miningDone so fleet clears busy:cli:jefferson-county-transform.
  const doneMsg = h.sent.find((m) => m.method === "miningDone");
  assert.ok(doneMsg);
  await h.invoke("HarvestFleet", "studio", "miningDone", doneMsg.input);

  // Pass 2: All raw ZIPs are drained -> commits DB migration, hints, and config!
  await h.invoke("HarvestFleet", "studio", "reconcile");

  const nextCfg = await settings.load();
  assert.equal(nextCfg.counties["jefferson-county"], undefined);
  assert.equal(nextCfg.counties["jefferson-tax"], undefined);
  assert.ok(nextCfg.counties["jefferson-permits"]);
  const migrated = nextCfg.counties.jefferson;
  assert.ok(migrated && isSharedInputCounty(migrated));
  assert.deepEqual(migrated.dataGroups, ["County", "Tax"]);
  assert.equal(migrated.sources.jeffersonexpress?.list, listPath);
  assert.equal(migrated.publish?.dryRun, true);

  // Backups & legacy data directories are preserved intact on disk.
  assert.equal(
    existsSync(join(dir, "counties", "jefferson-county.legacy.bak")),
    true,
  );
  assert.equal(
    existsSync(join(dir, "counties", "jefferson-tax.legacy.bak")),
    true,
  );
  assert.equal(existsSync(join(dir, "counties", "jefferson.yaml")), true);
  assert.equal(
    existsSync(join(countyPub, "validated", "list-abc-0001.zip")),
    true,
  );

  // Adoption hints were written for both migrated groups.
  assert.equal(
    existsSync(legacyAdoptionHintPath(root, "01073", "county")),
    true,
  );
  assert.equal(existsSync(legacyAdoptionHintPath(root, "01073", "tax")), true);

  // County SQLite DB has both covered rows (row1, row2) skipped with LEGACY_ADOPTED
  // so SourceWorker will ONLY fetch row3!
  const db = openCountyDb(root, "01073");
  t.after(() => db.$client.close());
  assert.ok(db.select().from(countyTable).get()?.migratedAt);
  const migratedRecs = db.select().from(records).all();
  assert.equal(migratedRecs.length, 2);
  assert.deepEqual(migratedRecs.map((r) => r.row).sort(), [row1, row2]);
  assert.ok(migratedRecs.every((r) => r.runId === LEGACY_MIGRATED_RUN));
  assert.ok(migratedRecs.every((r) => r.cleanupPhase === "deleted"));
  const migratedSteps = db.select().from(steps).all();
  assert.equal(migratedSteps.length, 4); // 2 rows x 2 transforms (County + Tax)
  assert.ok(
    migratedSteps.every(
      (s) => s.status === "skipped" && s.reason === LEGACY_ADOPTED_REASON,
    ),
  );
  assert.equal(db.select().from(sources).all().length, 1);

  // Verify SharedPublisher adopts unpublished consolidated publish-runs/jefferson-county/county
  // cleanly using the written adoption hint without tripping ambiguity errors!
  const pubKey = sharedPublisherKey("01073", "County");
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
  // Sanity: row3 wasn't marked fetched, so it remains to be fetched.
  assert.ok(!migratedRecs.some((r) => r.row === row3));
});

test("SharedPublisher adopts legacy MortgagePublisher loans/*/transformed.zip and last.json CID history", async (t) => {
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
      onBackfillEnd: true
      atlasRepo: elephant-xyz/atlas
`);

  const jeff = cfg.counties.jefferson;
  assert.ok(isSharedInputCounty(jeff));
  await createArchive(cfg.storage).put(
    ownerKey("jefferson"),
    ownerMarker(jeff),
  );
  openMigratedCounty(t, root, jeffersonPlan(["Mortgage"]));

  // Seed legacy MortgagePublisher artifacts under data/publish/jefferson-mtg/
  // plus adoption hint.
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
    atlas: {
      page: async () => null,
    },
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
  assert.equal(
    existsSync(
      join(
        root,
        "publish-shared",
        "01073",
        "mortgage",
        "legacy-validated",
        "2026-1001.zip",
      ),
    ),
    true,
  );
  assert.equal(
    existsSync(
      join(
        root,
        "publish-shared",
        "01073",
        "mortgage",
        "legacy-validated",
        "2026-1002.zip",
      ),
    ),
    true,
  );
});

test("unattended legacy archive/mortgage migration preserves HarvestCounty cursor (stepping back on queued ledger rows) and switches config safely", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-harvest-migrate-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const root = join(dir, "data");
  const storageRoot = join(dir, "archive");
  const pkgPath = join(dir, "handler.zip");
  const pkgBytes = makeZipBytes("handler.js", "export default {}");
  await writeFile(pkgPath, pkgBytes);
  const { createHash } = await import("node:crypto");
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
    async hasManifest() {
      return true;
    },
  };

  const rt = services(
    await settings.load(),
    "http://127.0.0.1:18080",
    settings.load,
    {
      root,
      gate: openGate,
      cliConfigsWatcher: watcher,
      rawConfig: settings.raw,
      migrateLegacySettings: settings.migrateLegacy,
      resolveMortgageCli: async () => ({
        version: "2.12.0",
        binary: "/bin/true",
        sha256: "0".repeat(64),
      }),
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
  // Seed legacy HarvestCounty cursor at 2026-11-15 with 2 queued ledger items.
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
        "progress",
        {
          cursor: "2026-11-15",
          lastRecent: "2026-11-30",
          gaps: 0,
          unverified: 0,
        },
      ],
    ]),
  );

  await h.invoke("HarvestFleet", "studio", "reconcile");

  const nextCfg = await settings.load();
  const migrated = nextCfg.counties.jefferson;
  assert.ok(migrated && isSharedInputCounty(migrated));
  assert.deepEqual(migrated.dataGroups, ["Mortgage"]);
  assert.equal(migrated.sources.landmarkweb?.backfill?.through, "2026-11-01");
  assert.equal(
    migrated.sources.landmarkweb?.recent?.timeZone,
    "America/Chicago",
  );

  // Cursor stepped back 1 day (2026-11-15 -> 2026-11-16) because DocumentLedger
  // had queued items on the interrupted boundary day.
  const db = openCountyDb(root, "01073");
  t.after(() => db.$client.close());
  const srcRow = db.select().from(sources).all()[0];
  assert.equal(srcRow?.sourceId, "landmarkweb");
  assert.equal(srcRow?.progress.cursor, "2026-11-16");
  assert.equal(srcRow?.progress.lastRecent, "2026-11-30");
  assert.equal(srcRow?.progress.pass, "initial");

  // Original YAML was backed up.
  assert.equal(existsSync(join(dir, "counties", "jefferson.legacy.bak")), true);
  const newYaml = await readFile(
    join(dir, "counties", "jefferson.yaml"),
    "utf8",
  );
  assert.match(newYaml, /dataGroups:/);
});

test("buildLegacyMigrationCandidate refuses unconsented hosts and incompatible source modes", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "legacy-refuse-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const listPath = join(dir, "jefferson.csv");
  await writeFile(listPath, "parcel_id\n0100000000000001\n");

  const rawYaml = `nodeId: studio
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
`;
  const cfg = readConfig(rawYaml);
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
      },
    },
  };
  const entry = {
    name: "jefferson-county",
    config: cfg.counties["jefferson-county"] as Exclude<
      (typeof cfg.counties)[string],
      { dataGroups: string[] }
    >,
  };

  // Unconsented host in manifest must be refused.
  const badHost = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical: {
      state: "AL",
      county: "jefferson",
      scriptCounty: "Jefferson",
      fips: "01073",
    },
    entries: [entry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      const plan = jeffersonPlan(["County"]);
      plan.sources.jeffersonexpress.host = "unconsented.example.org";
      return { ok: true, report: planReport(plan) };
    },
  });
  assert.equal(badHost, null);

  // Mode mismatch (legacy has CSV list, manifest expects date list) must be refused.
  const badMode = await buildLegacyMigrationCandidate({
    cfg,
    rawConfig,
    canonical: {
      state: "AL",
      county: "jefferson",
      scriptCounty: "Jefferson",
      fips: "01073",
    },
    entries: [entry],
    headSha: COMMIT_A,
    countyTreeSha: TREE_1,
    cli: async () => {
      const plan = jeffersonPlan(["County"]);
      plan.sources.jeffersonexpress.mode = "list";
      return { ok: true, report: planReport(plan) };
    },
  });
  assert.equal(badMode, null);
});
