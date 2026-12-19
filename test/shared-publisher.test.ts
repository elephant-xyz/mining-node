import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { createArtifactStore } from "../src/artifact-store.ts";
import { readConfig, type Config } from "../src/config.ts";
import {
  assembledArchiveKey,
  sourceArtifactKey,
  sourceArchiveKey,
  type CanonicalCounty,
} from "../src/input-state.ts";
import { start } from "../src/main.ts";
import {
  elephantCli,
  groupKey,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "../src/mortgage-publish.ts";
import { publicationHandoffKey } from "../src/publication-handoff.ts";
import { services } from "../src/services.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  cliFlag,
  COMMIT_A,
  createRuntimeHarness,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pacing,
  sha256,
  startRestate,
  validateOk,
  writeOwner,
  type ServiceDef,
} from "./shared-input-harness.ts";

function fakePublishCli(planReport: unknown) {
  const calls: { args: string[]; env?: NodeJS.ProcessEnv }[] = [];
  const uploads: string[] = [];
  const cli: Cli = async (args, _timeout, env) => {
    calls.push({ args, env });
    if (args[0] === "prepare" && args.includes("--plan")) {
      return { ok: true, report: planReport };
    }
    if (args[0] === "hash") {
      const dir = args[1];
      const files = (await readdir(dir)).sort();
      const contents: string[] = [];
      for (const f of files) {
        const bytes = await readFile(join(dir, f));
        contents.push(`${f}:${sha256(bytes)}`);
      }
      const carContent = contents.join("\n");
      await writeFile(cliFlag(args, "--output-car"), carContent);
      await mkdir(cliFlag(args, "--output-zip"), { recursive: true });
      await writeFile(
        cliFlag(args, "--output-csv"),
        "propertyCid,dataGroupCid,dataCid,filePath,uploadedAt\n",
      );
      return {
        ok: true,
        report: { command: "hash", ok: true, succeeded: files.length },
      };
    }
    if (args[0] === "validate") {
      return validateOk();
    }
    if (args[0] === "export-tables") {
      const car = await readFile(args[1], "utf8");
      const cid =
        "bagu" + createHash("sha256").update(car).digest("hex").slice(0, 16);
      const atlasPagePath = cliFlag(args, "--atlas-page");
      const county = cliFlag(args, "--county");
      const state = cliFlag(args, "--state");
      const fips = cliFlag(args, "--fips");
      let page: CountyPage;
      try {
        page = JSON.parse(await readFile(atlasPagePath, "utf8")) as CountyPage;
      } catch {
        page = { county, state, fips, groups: {} };
      }
      const groupName = args[1].match(/-([a-z0-9_]+)\.car$/)?.[1] ?? "county";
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
      uploads.push(args[1]);
      await writeFile(
        cliFlag(args, "--output-json"),
        JSON.stringify({ ok: true }),
      );
      return { ok: true, report: { command: "upload", ok: true } };
    }
    throw Error("Unexpected CLI command: " + args.join(" "));
  };
  return { cli, calls, uploads };
}

function fakeAtlas() {
  const pages = new Map<string, CountyPage>();
  const proposals: Parameters<NonNullable<AtlasClient["propose"]>>[0][] = [];
  const prState = new Map<string, "open" | "closed" | "merged">();
  const prBranch = new Map<string, string>();
  const atlas: AtlasClient = {
    page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
    propose: async (p) => {
      proposals.push(structuredClone(p));
      const existing = prBranch.get(p.branch);
      if (existing && prState.get(existing) === "open") return existing;
      const url = `https://github.com/${p.repo}/pull/${proposals.length}`;
      prBranch.set(p.branch, url);
      prState.set(url, "open");
      return url;
    },
    status: async (_repo, url) => prState.get(url) ?? "closed",
  };
  return {
    atlas,
    pages,
    proposals,
    setPrStatus(url: string, state: "open" | "closed" | "merged") {
      prState.set(url, state);
      if (state === "merged") {
        const latest = [...proposals].reverse().find((p) => {
          const branchUrl = prBranch.get(p.branch);
          return branchUrl === url;
        });
        if (latest) {
          pages.set(latest.path, JSON.parse(latest.content) as CountyPage);
        }
      }
    },
  };
}

function pinalPlanReport(
  configCommit = COMMIT_A,
  groups = ["County"],
  countyInput = "pinal",
) {
  const transforms: Record<string, { dataset: string }> = {};
  const publications: Record<string, string[]> = {};
  const map: Record<string, string> = {
    County: "property",
    Tax: "taxes",
    "Sales History": "sales",
  };
  for (const g of groups) {
    const tid = map[g];
    transforms[tid] = { dataset: "parcels" };
    publications[g] = [tid];
  }
  return {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: countyInput, data_groups: groups },
    version: 1,
    config_commit: configCommit,
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcels: { sources: ["assessor"] } },
    transforms,
    publications,
  };
}

async function seedValidatedOutput(params: {
  root: string;
  h: ReturnType<typeof createRuntimeHarness>;
  county: CanonicalCounty;
  publicationGroup: string;
  configCommit: string;
  datasetId: string;
  transformId: string;
  sourceId?: string;
  runId: string;
  recordKey: string;
  recordIndex?: number;
  payload: string;
  owner?: string;
  generation?: number;
  seedSourceArchive?: boolean;
}) {
  const artifacts = createArtifactStore({
    provider: "filesystem",
    root: params.root,
  });
  const tmpDir = join(params.root, ".tmp-seed");
  await mkdir(tmpDir, { recursive: true });
  const recordIndex = params.recordIndex ?? 1;
  const inputArchiveId = sourceArchiveKey({
    fips: params.county.fips,
    sourceId: params.sourceId ?? "assessor",
    configCommit: params.configCommit,
    runId: params.runId,
    recordIndex,
  });
  let sourceArchivePath: string | undefined;
  if (params.seedSourceArchive) {
    const srcLocal = join(tmpDir, `src-${inputArchiveId}.zip`);
    await writeFile(srcLocal, `raw-source:${params.recordKey}`);
    const src = await artifacts.putSourceArchive(
      {
        fips: params.county.fips,
        sourceId: params.sourceId ?? "assessor",
        configCommit: params.configCommit,
        runId: params.runId,
        recordIndex,
      },
      srcLocal,
    );
    sourceArchivePath = join(
      params.root,
      sourceArtifactKey({
        fips: params.county.fips,
        sourceId: params.sourceId ?? "assessor",
        configCommit: params.configCommit,
        runId: params.runId,
        recordIndex,
      }),
    );
    assert.ok(src.archive.location);
  }
  const outLocal = join(
    tmpDir,
    `out-${params.transformId}-${params.recordKey}-${sha256(params.payload).slice(0, 8)}.zip`,
  );
  await writeFile(outLocal, params.payload);
  const committed = await artifacts.putTransformOutput(
    {
      fips: params.county.fips,
      configCommit: params.configCommit,
      datasetId: params.datasetId,
      transformId: params.transformId,
      publicationGroup: params.publicationGroup,
      inputArchiveId,
    },
    outLocal,
  );
  const handoffKey = publicationHandoffKey(
    params.county.fips,
    params.publicationGroup,
  );
  const res = await params.h.invoke<{
    created: boolean;
    record: { workId: string; slotId: string };
  }>("PublicationHandoff", handoffKey, "recordOutput", {
    county: params.county,
    publicationGroup: params.publicationGroup,
    configCommit: params.configCommit,
    owner: params.owner ?? "studio",
    generation: params.generation ?? 1,
    archive: committed.archive,
    producer: {
      datasetId: params.datasetId,
      transformId: params.transformId,
      scriptPath: `states/${params.county.state}/${params.county.scriptCounty}/transforms/${params.transformId}/handler.js`,
      scriptSha256: sha256(`script:${params.transformId}`),
    },
    lineage: {
      inputArchiveId,
      inputKind: "source",
      sourceId: params.sourceId ?? "assessor",
      runId: params.runId,
      recordKey: params.recordKey,
      ...(params.recordIndex !== undefined
        ? { recordIndex: params.recordIndex }
        : {}),
    },
    cliVersion: "2.11.0-test",
  });
  return { ...res.record, archive: committed.archive, sourceArchivePath };
}

test("fleet schedules canonical SharedPublisher per (FIPS, group), completes PR lifecycle, supports custom entry slugs, and never deletes source archives", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-basic-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  const { cli, uploads } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["Sales History"], "pinal"),
  );
  const { atlas, proposals, pages, setPrStatus } = fakeAtlas();

  const makeCfg = (dryRun: boolean): Config =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          "pinal-custom-slug": {
            enabled: true,
            owner: "studio",
            state: "AZ",
            fips: "04021",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["Sales History"],
            sources: { assessor: { list: listPath, pacing } },
            publish: {
              enabled: true,
              dryRun,
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

  let cfg = makeCfg(true);
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal-custom-slug.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  const pubKey = sharedPublisherKey("04021", "Sales History");
  assert.equal(pubKey, "04021~sales_history");

  const county: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };
  const seeded = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "Sales History",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "sales",
    runId: "run-1",
    recordKey: "100-01",
    recordIndex: 1,
    payload: "zip-sales-100-01",
    seedSourceArchive: true,
  });

  // First reconcile: plans county and nudges canonical SharedPublisher (arms schedule).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const nudges1 = h.sent.filter(
    (s) => s.to === "SharedPublisher" && s.method === "nudge",
  );
  assert.equal(nudges1.length, 1);
  assert.equal(nudges1[0].key, pubKey);
  await h.invoke("SharedPublisher", pubKey, "nudge", nudges1[0].input);
  const done1 = h.sent.filter((s) => s.method === "sharedPublishDone");
  assert.equal(done1.length, 1);
  await h.invoke("HarvestFleet", "studio", "sharedPublishDone", done1[0].input);

  // Armed at 10:00:00 -> not due yet, no uploads or proposals.
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  // Advance past next cron tick (11:00:00): dry-run builds but uploads nothing and opens no PR.
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const dryNudge = h.sent.find((s) => s.to === "SharedPublisher")!;
  assert.ok(dryNudge);
  await h.invoke("SharedPublisher", pubKey, "nudge", dryNudge.input);
  const dryDone = h.sent.find((s) => s.method === "sharedPublishDone")!;
  await h.invoke("HarvestFleet", "studio", "sharedPublishDone", dryDone.input);

  const dryStatus = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(dryStatus.stage, "dry-run");
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  // Switch dryRun to false and advance to next cron tick (12:00:00): real publish opens PR #1.
  cfg = makeCfg(false);
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const liveNudge = h.sent.find((s) => s.to === "SharedPublisher")!;
  await h.invoke("SharedPublisher", pubKey, "nudge", liveNudge.input);
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  assert.equal(uploads.length, 2); // CAR + tables
  assert.equal(proposals.length, 1);
  assert.equal(proposals[0].path, "counties/AZ/pinal.json");
  assert.equal(proposals[0].branch, "mining-node/sales_history-az-pinal");
  assert.match(
    proposals[0].title,
    /^AZ\/pinal: sales_history group, 1 records/,
  );
  const pendingStatus = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(pendingStatus.stage, "published");
  assert.equal(
    pendingStatus.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/1",
  );

  // While PR #1 is open, next scheduled run is unchanged (no duplicate upload/PR).
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(proposals.length, 1);
  assert.equal(
    (await h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "status"))
      .stage,
    "unchanged",
  );

  // Close PR #1 without merging -> next scheduled run re-proposes PR #2.
  setPrStatus("https://github.com/elephant-xyz/atlas/pull/1", "closed");
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(proposals.length, 2);
  const reproposed = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(
    reproposed.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/2",
  );

  // Merge PR #2 -> next nudge transitions pending -> last (merged) without deleting source archives.
  setPrStatus("https://github.com/elephant-xyz/atlas/pull/2", "merged");
  h.advanceClock(60000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  const merged = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(merged.pending, undefined);
  assert.equal(merged.last?.pr, "https://github.com/elephant-xyz/atlas/pull/2");
  assert.equal(merged.counts.publishedSlots, 1);
  assert.ok(
    pages.get("counties/AZ/pinal.json")?.groups[groupKey("Sales History")],
  );

  // Shared-mode publisher must NEVER delete source archives (Slice 3.7 owns cleanup).
  assert.ok(seeded.sourceArchivePath);
  const srcStat = await stat(seeded.sourceArchivePath!);
  assert.ok(srcStat.isFile());
});

test("adopts unambiguous legacy publish-runs preserving validated files, CID history, and pending PR without touching originals or importing unrelated counties", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-adopt-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  // Seed legacy Pinal County run with 1 published + 1 pending PR.
  const legacyDir = join(root, "publish-runs", "pinal", "county");
  await mkdir(join(legacyDir, "validated"), { recursive: true });
  await writeFile(
    join(legacyDir, "validated", "run1-0001.zip"),
    "legacy-validated-1",
  );
  await writeFile(
    join(legacyDir, "validated", "run1-0002.zip"),
    "legacy-validated-2",
  );
  await writeFile(
    join(legacyDir, "state.json"),
    JSON.stringify({
      cids: ["bagulegacycid0001", "bagulegacycid0002"],
      published: ["run1-0001.zip"],
      pending: {
        pr: "https://github.com/elephant-xyz/atlas/pull/99",
        cid: "bagulegacycid0002",
        names: ["run1-0002.zip"],
      },
      last: {
        pr: "https://github.com/elephant-xyz/atlas/pull/98",
        cid: "bagulegacycid0001",
      },
    }),
  );

  // Seed unrelated county legacy dir (must NOT be imported).
  const unrelatedDir = join(root, "publish-runs", "duval", "county");
  await mkdir(join(unrelatedDir, "validated"), { recursive: true });
  await writeFile(
    join(unrelatedDir, "validated", "duval-0001.zip"),
    "duval-unrelated",
  );
  await writeFile(
    join(unrelatedDir, "state.json"),
    JSON.stringify({ cids: ["baguduvalcid"], published: ["duval-0001.zip"] }),
  );

  const { cli } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County"], "pinal"),
  );
  const { atlas, proposals, pages, setPrStatus } = fakeAtlas();
  pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      county: {
        cid: "bagulegacycid0001",
        schema: "bafkschemacounty",
        tables: "bafktableslegacy1",
      },
    },
  });
  setPrStatus("https://github.com/elephant-xyz/atlas/pull/99", "open");

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          sources: { assessor: { list: listPath, pacing } },
          publish: {
            enabled: true,
            dryRun: false,
            schedule: { cron: "0 * * * *", timeZone: "UTC" },
          },
        },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const pubKey = sharedPublisherKey("04021", "County");

  // First reconcile + nudge adopts legacy state and preserves pending PR #99.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  const afterAdopt = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(
    afterAdopt.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/99",
  );
  assert.equal(afterAdopt.counts.legacyRecords, 2);
  assert.ok(afterAdopt.cids.includes("bagulegacycid0001"));
  assert.ok(afterAdopt.cids.includes("bagulegacycid0002"));
  assert.ok(!afterAdopt.cids.includes("baguduvalcid"));

  // Merge legacy PR #99 -> publisher marks both legacy records published without deleting originals.
  setPrStatus("https://github.com/elephant-xyz/atlas/pull/99", "merged");
  pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      county: {
        cid: "bagulegacycid0002",
        schema: "bafkschemacounty",
        tables: "bafktableslegacy2",
      },
    },
  });
  h.advanceClock(60000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  const afterMerge = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(afterMerge.pending, undefined);
  assert.equal(afterMerge.last?.cid, "bagulegacycid0002");

  // Originals under publish-runs/pinal/county must remain intact.
  assert.equal(
    await readFile(join(legacyDir, "validated", "run1-0001.zip"), "utf8"),
    "legacy-validated-1",
  );
  assert.equal(
    await readFile(join(legacyDir, "validated", "run1-0002.zip"), "utf8"),
    "legacy-validated-2",
  );

  // Add 1 new shared output -> next publish builds CAR with all 3 records (2 legacy + 1 shared) and no foreign-CID block.
  await seedValidatedOutput({
    root,
    h,
    county: {
      state: "AZ",
      county: "pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-shared-1",
    recordKey: "100-01",
    recordIndex: 1,
    payload: "shared-validated-3",
  });
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  assert.equal(proposals.length, 1);
  assert.match(proposals[0].title, /3 records/);
  assert.match(proposals[0].body, /3 \(1 added or updated\)/);
  // Check CAR actually hashed both legacy files and the new shared slot, and NOT duval.
  const carText = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  const carLines = carText.trim().split("\n");
  assert.equal(carLines.length, 3);
  assert.ok(carText.includes(sha256("legacy-validated-1")));
  assert.ok(carText.includes(sha256("legacy-validated-2")));
  assert.ok(carText.includes(sha256("shared-validated-3")));
  assert.ok(!carText.includes(sha256("duval-unrelated")));

  // listRetainedWorks only lists shared outputs (no fabricated business IDs for legacy files).
  const retained = await h.invoke<{ items: unknown[]; total: number }>(
    "SharedPublisher",
    pubKey,
    "listRetainedWorks",
  );
  assert.equal(retained.total, 1);
});

test("blocks unsafe or ambiguous legacy adoption with actionable error", async (t) => {
  const cases = [
    {
      name: "missing referenced validated file",
      entryName: "pinal",
      setup: async (root: string) => {
        const dir = join(root, "publish-runs", "pinal", "county");
        await mkdir(join(dir, "validated"), { recursive: true });
        await writeFile(
          join(dir, "state.json"),
          JSON.stringify({ cids: ["cid1"], published: ["gone-0001.zip"] }),
        );
      },
      match: /missing.*validated|gone-0001\.zip/i,
    },
    {
      name: "conflicting atlas county metadata",
      entryName: "pinal",
      setup: async (root: string) => {
        const dir = join(root, "publish-runs", "pinal", "county");
        await mkdir(join(dir, "validated"), { recursive: true });
        await mkdir(join(dir, "out", "atlas", "counties", "FL"), {
          recursive: true,
        });
        await writeFile(join(dir, "validated", "a-0001.zip"), "zip");
        await writeFile(
          join(dir, "out", "atlas", "counties", "FL", "duval.json"),
          JSON.stringify({ county: "duval", state: "FL", fips: "12031" }),
        );
      },
      match: /mismatch|12031|04021/i,
    },
    {
      name: "multiple candidate legacy directories for same county",
      entryName: "pinal",
      setup: async (root: string) => {
        for (const d of ["pinal", "pinal-az"]) {
          const dir = join(root, "publish-runs", d, "county");
          await mkdir(join(dir, "validated"), { recursive: true });
          await writeFile(join(dir, "validated", "a-0001.zip"), "zip-" + d);
        }
      },
      match: /ambiguous|multiple/i,
    },
    {
      name: "custom slug with unverified legacy directory under another name",
      entryName: "pinal-custom",
      setup: async (root: string) => {
        const dir = join(root, "publish-runs", "pinal", "county");
        await mkdir(join(dir, "validated"), { recursive: true });
        await writeFile(join(dir, "validated", "a-0001.zip"), "zip");
      },
      match: /unambiguous|ownership|pinal/i,
    },
  ];

  for (const tc of cases) {
    const root = await mkdtemp(join(tmpdir(), "shared-pub-adopt-bad-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const listPath = join(root, "ids.csv");
    await writeFile(listPath, "parcel_id\n100-01\n");
    await tc.setup(root);

    const { cli } = fakePublishCli(
      pinalPlanReport(COMMIT_A, ["County"], "pinal"),
    );
    const { atlas, proposals } = fakeAtlas();
    const cfg = readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          [tc.entryName]: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            fips: "04021",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County"],
            sources: { assessor: { list: listPath, pacing } },
            publish: {
              enabled: true,
              dryRun: false,
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );
    await mkdir(join(root, "progress", "owners"), { recursive: true });
    await writeOwner(join(root, "progress", "owners", `${tc.entryName}.json`));

    const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
      root,
      gate: openGate,
      resolve: async () => ({ cli, version: "2.11.0-test" }),
      atlas,
    });
    t.after(() => runtime.close());
    const h = createRuntimeHarness(
      runtime.definitions as unknown as ServiceDef[],
    );
    const pubKey = sharedPublisherKey("04021", "County");

    await h.invoke("HarvestFleet", "studio", "reconcile");
    await h.invoke(
      "SharedPublisher",
      pubKey,
      "nudge",
      h.sent.find((s) => s.to === "SharedPublisher")!.input,
    );
    const st = await h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      pubKey,
      "status",
    );
    assert.equal(st.stage, "blocked", tc.name);
    assert.match(st.error ?? "", tc.match, tc.name);
    assert.equal(proposals.length, 0, tc.name);
  }
});

test("publishes three groups independently when one group fails and preserves unrelated Atlas groups", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-3grp-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n01234560A\n");

  const planReport = pinalPlanReport(
    COMMIT_A,
    ["County", "Tax", "Sales History"],
    "pinal",
  );
  const baseCli = fakePublishCli(planReport);
  const cli: Cli = async (args, timeout, env) => {
    if (
      args[0] === "hash" &&
      cliFlag(args, "--output-car").includes("-tax.car")
    )
      return { ok: false, report: { error: "simulated tax hash failure" } };
    return baseCli.cli(args, timeout, env);
  };
  const { atlas, proposals, pages, setPrStatus } = fakeAtlas();
  // Pre-populate an unrelated existing group (mortgage) on Atlas page.
  pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      mortgage: {
        cid: "baguexistingmortgage",
        schema: "bafkschemamortgage",
        tables: "bafktablesmortgage",
      },
    },
  });

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax", "Sales History"],
          sources: { assessor: { list: listPath, pacing } },
          publish: {
            enabled: true,
            dryRun: false,
            schedule: { cron: "0 * * * *", timeZone: "UTC" },
          },
        },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  const county: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };
  for (const [group, tid] of [
    ["County", "property"],
    ["Tax", "taxes"],
    ["Sales History", "sales"],
  ] as const) {
    await seedValidatedOutput({
      root,
      h,
      county,
      publicationGroup: group,
      configCommit: COMMIT_A,
      datasetId: "parcels",
      transformId: tid,
      runId: "run-1",
      recordKey: "01234560A",
      recordIndex: 1,
      payload: `payload-${tid}`,
    });
  }

  // Arm all 3 publishers, then advance past cron tick.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const armNudges = h.sent.filter((s) => s.to === "SharedPublisher");
  assert.equal(armNudges.length, 3);
  for (const n of armNudges) {
    await h.invoke("SharedPublisher", n.key, "nudge", n.input);
  }
  for (const d of h.sent.filter((s) => s.method === "sharedPublishDone")) {
    await h.invoke("HarvestFleet", "studio", "sharedPublishDone", d.input);
  }

  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const dueNudges = h.sent.filter((s) => s.to === "SharedPublisher");
  assert.equal(dueNudges.length, 3);

  // Run County, merge it; run Tax (fails); run Sales History, merge it.
  const byKey = new Map(dueNudges.map((n) => [n.key, n.input]));
  await h.invoke(
    "SharedPublisher",
    "04021~county",
    "nudge",
    byKey.get("04021~county"),
  );
  const countySt = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    "04021~county",
    "status",
  );
  assert.equal(countySt.stage, "published");
  setPrStatus(countySt.pending!.pr, "merged");

  await h.invoke(
    "SharedPublisher",
    "04021~tax",
    "nudge",
    byKey.get("04021~tax"),
  );
  const taxSt = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    "04021~tax",
    "status",
  );
  assert.equal(taxSt.stage, "failed");
  assert.match(taxSt.error ?? "", /simulated tax hash failure/);

  await h.invoke(
    "SharedPublisher",
    "04021~sales_history",
    "nudge",
    byKey.get("04021~sales_history"),
  );
  const salesSt = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    "04021~sales_history",
    "status",
  );
  assert.equal(salesSt.stage, "published");
  setPrStatus(salesSt.pending!.pr, "merged");

  // Unrelated mortgage group + County + Sales History are all preserved on counties/AZ/pinal.json.
  assert.equal(proposals.length, 2);
  const finalPage = pages.get("counties/AZ/pinal.json")!;
  assert.equal(finalPage.groups.mortgage.cid, "baguexistingmortgage");
  assert.ok(finalPage.groups.county.cid);
  assert.ok(finalPage.groups.sales_history.cid);
  assert.equal(finalPage.groups.tax, undefined);
});

test("combines two permit producers sharing recordKey, runId, and recordIndex into one Property Improvement publication and ignores unplanned producers", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-2permits-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const list1 = join(root, "s1.csv");
  const list5 = join(root, "s5.csv");
  await writeFile(list1, "OBJECTID\n1001\n");
  await writeFile(list5, "OBJECTID\n1001\n");

  const planReport = {
    command: "prepare",
    operation: "plan",
    input: {
      state: "CA",
      county: "sacramento",
      data_groups: ["Property Improvement"],
    },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      services1: { mode: "direct", host: "services1.arcgis.com" },
      services5: { mode: "direct", host: "services5.arcgis.com" },
    },
    datasets: {
      permits_s1: { sources: ["services1"] },
      permits_s5: { sources: ["services5"] },
    },
    transforms: {
      permits_services1: { dataset: "permits_s1" },
      permits_services5: { dataset: "permits_s5" },
    },
    publications: {
      "Property Improvement": ["permits_services1", "permits_services5"],
    },
  };
  const { cli } = fakePublishCli(planReport);
  const { atlas, proposals } = fakeAtlas();

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        sacramento: {
          enabled: true,
          owner: "studio",
          state: "CA",
          hosts: ["services1.arcgis.com", "services5.arcgis.com"],
          dataGroups: ["Property Improvement"],
          sources: {
            services1: { list: list1, pacing },
            services5: { list: list5, pacing },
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
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "sacramento.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  const county: CanonicalCounty = {
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
  };
  // Both producers share IDENTICAL runId, recordKey, and recordIndex!
  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "Property Improvement",
    configCommit: COMMIT_A,
    datasetId: "permits_s1",
    transformId: "permits_services1",
    sourceId: "services1",
    runId: "run-1",
    recordKey: "1001",
    recordIndex: 1,
    payload: "permit-BP-Alpha",
  });
  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "Property Improvement",
    configCommit: COMMIT_A,
    datasetId: "permits_s5",
    transformId: "permits_services5",
    sourceId: "services5",
    runId: "run-1",
    recordKey: "1001",
    recordIndex: 1,
    payload: "permit-BP-Beta",
  });
  // Unplanned producer output under same commit & handoff key -> must be ignored.
  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "Property Improvement",
    configCommit: COMMIT_A,
    datasetId: "permits_s1",
    transformId: "unplanned_extra",
    sourceId: "services1",
    runId: "run-1",
    recordKey: "9999",
    recordIndex: 2,
    payload: "permit-UNPLANNED",
  });

  const pubKey = sharedPublisherKey("06067", "Property Improvement");
  assert.equal(pubKey, "06067~property_improvement");

  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );

  assert.equal(proposals.length, 1);
  assert.equal(proposals[0].path, "counties/CA/sacramento.json");
  assert.equal(
    proposals[0].branch,
    "mining-node/property_improvement-ca-sacramento",
  );
  assert.match(proposals[0].title, /2 records/);
  const carText = await readFile(
    join(
      root,
      "publish-shared",
      "06067",
      "property_improvement",
      "out",
      "sacramento-property_improvement.car",
    ),
    "utf8",
  );
  assert.equal(carText.trim().split("\n").length, 2);
  assert.ok(carText.includes(sha256("permit-BP-Alpha")));
  assert.ok(carText.includes(sha256("permit-BP-Beta")));
  assert.ok(!carText.includes(sha256("permit-UNPLANNED")));
});

test("ingests in bounded pages with frozen high-water mark, picks up later arrivals on next pass, and does not scan on idle nudges", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-pages-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n1\n");

  const { cli } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County"], "pinal"),
  );
  const { atlas, proposals, setPrStatus } = fakeAtlas();
  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          sources: { assessor: { list: listPath, pacing } },
          publish: {
            enabled: true,
            dryRun: false,
            schedule: { cron: "0 * * * *", timeZone: "UTC" },
          },
        },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  let listOutputCalls = 0;
  let listSlotCalls = 0;
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
    {
      beforeInvoke(service, _key, method) {
        if (service === "PublicationHandoff" && method === "listOutputs")
          listOutputCalls++;
        if (service === "PublicationHandoff" && method === "listSlots")
          listSlotCalls++;
      },
    },
  );
  const pubKey = sharedPublisherKey("04021", "County");
  const county: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };

  // Seed 205 validated outputs (> 4 pages of 50 = 200 per turn).
  for (let i = 1; i <= 205; i++) {
    await seedValidatedOutput({
      root,
      h,
      county,
      publicationGroup: "County",
      configCommit: COMMIT_A,
      datasetId: "parcels",
      transformId: "property",
      runId: "run-1",
      recordKey: `parcel-${String(i).padStart(4, "0")}`,
      recordIndex: i,
      payload: `zip-${i}`,
    });
  }

  // Arm at 10:00 (idle -> ZERO listOutputs calls).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(listOutputCalls, 0);

  // Additional idle nudge at 10:05 -> still ZERO listOutputs calls.
  h.advanceClock(300000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(listOutputCalls, 0);

  // Advance to 11:00 -> Turn 1 ingests 4 pages (200 items), freezes high-water mark at 205, requests again: true.
  h.advanceClock(3300000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  const midStatus = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(midStatus.stage, "ingesting");
  assert.equal(midStatus.pinCursors[COMMIT_A], 200);
  assert.equal(listOutputCalls, 4);
  const done1 = h.sent.find((s) => s.method === "sharedPublishDone")!;
  assert.equal((done1.input as { again?: boolean }).again, true);
  await h.invoke("HarvestFleet", "studio", "sharedPublishDone", done1.input);

  // New arrivals #206 and #207 arrive MID-SNAPSHOT before Turn 2 finishes!
  for (let i = 206; i <= 207; i++) {
    await seedValidatedOutput({
      root,
      h,
      county,
      publicationGroup: "County",
      configCommit: COMMIT_A,
      datasetId: "parcels",
      transformId: "property",
      runId: "run-2",
      recordKey: `parcel-${String(i).padStart(4, "0")}`,
      recordIndex: i,
      payload: `zip-${i}`,
    });
  }

  // Turn 2 finishes ONLY up to frozen high-water mark 205 (excluding 206 and 207 from this publish!).
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(proposals.length, 1);
  assert.match(proposals[0].title, /205 records/);
  const afterPass1 = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(afterPass1.stage, "published");
  assert.equal(afterPass1.pinCursors[COMMIT_A], 205);
  assert.equal(listOutputCalls, 5); // 4 pages + 1 page (no rescan!)
  assert.equal(listSlotCalls, 0); // NEVER uses listSlots!

  // Merge PR #1, then advance to 12:00 -> next pass picks up 206 & 207 starting from offset 205!
  setPrStatus(afterPass1.pending!.pr, "merged");
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  assert.equal(proposals.length, 2);
  assert.match(proposals[1].title, /207 records/);
  assert.match(proposals[1].body, /207 \(2 added or updated\)/);
  assert.equal(listOutputCalls, 6); // ONLY 1 page call from offset 205!
});

test("replaces slots with unchanged counts, ignores late old-pin outputs after repin, retains previously published slots, and tracks retained works for slice 3.7", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-repin-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n200\n");

  const COMMIT_B = "b".repeat(40);
  let activePlanReport = pinalPlanReport(COMMIT_A, ["County"], "pinal");
  const baseCli = fakePublishCli(activePlanReport);
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: activePlanReport };
    return baseCli.cli(args, timeout, env);
  };
  const { atlas, proposals, setPrStatus } = fakeAtlas();

  const makeCfg = (generation: number) =>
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
            sources: { assessor: { list: listPath, pacing } },
            publish: {
              enabled: true,
              dryRun: false,
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

  let cfg = makeCfg(1);
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 1);

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const pubKey = sharedPublisherKey("04021", "County");
  const county: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };

  // Seed 2 slots under COMMIT_A.
  const wA1 = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-a1",
    recordKey: "100",
    recordIndex: 1,
    payload: "parcel-100-v1",
  });
  const wA2 = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-a1",
    recordKey: "200",
    recordIndex: 2,
    payload: "parcel-200-v1",
  });

  // Arm & publish PR #1 with 2 records.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(proposals.length, 1);

  // While PR #1 is STILL OPEN, replace parcel 100 with v2 (pending count stays 2!).
  const wA1v2 = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-a2",
    recordKey: "100",
    recordIndex: 1,
    payload: "parcel-100-v2",
  });
  assert.equal(wA1v2.slotId, wA1.slotId);
  assert.notEqual(wA1v2.workId, wA1.workId);

  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  // Replacement MUST update the pending PR even though count is still 2!
  assert.equal(proposals.length, 2);
  assert.match(proposals[1].title, /2 records/);
  const carV2 = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.ok(carV2.includes(sha256("parcel-100-v2")));
  assert.ok(carV2.includes(sha256("parcel-200-v1")));
  assert.ok(!carV2.includes(sha256("parcel-100-v1")));

  // Merge PR #1 (now holding parcel-100-v2 and parcel-200-v1).
  setPrStatus("https://github.com/elephant-xyz/atlas/pull/1", "merged");
  h.advanceClock(60000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  // Drain source worker before bumping generation so HarvestFleet can re-plan cleanly.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });

  // Shift pin COMMIT_A -> COMMIT_B (generation 2 triggers clean re-plan in HarvestFleet).
  activePlanReport = pinalPlanReport(COMMIT_B, ["County"], "pinal");
  cfg = makeCfg(2);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 2);

  // Under COMMIT_B, replace ONLY parcel 100 -> v3 (parcel 200 NOT re-produced under COMMIT_B).
  const wB1 = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_B,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-b1",
    recordKey: "100",
    recordIndex: 1,
    payload: "parcel-100-v3-commitB",
    generation: 2,
  });
  // A LATE output from old pin COMMIT_A arrives AFTER COMMIT_B! Must NOT override COMMIT_B!
  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-a-late",
    recordKey: "100",
    recordIndex: 1,
    payload: "parcel-100-LATE-OLD-PIN",
    generation: 1,
  });

  // Reconcile re-plans to COMMIT_B; advance past cron tick -> publishes { parcel-100-v3-commitB, parcel-200-v1 } (count still 2!).
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  assert.equal(proposals.length, 3);
  assert.match(proposals[2].title, /2 records/);
  assert.match(proposals[2].body, /2 \(1 added or updated\)/);
  assert.ok(proposals[2].body.includes(COMMIT_B));
  const carB = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.ok(carB.includes(sha256("parcel-100-v3-commitB")));
  assert.ok(carB.includes(sha256("parcel-200-v1"))); // previously published slot retained across repin!
  assert.ok(!carB.includes(sha256("parcel-100-LATE-OLD-PIN"))); // late old pin ignored!

  // While PR #3 is pending, listRetainedWorks retains BOTH wA1v2 (published), wA2 (published+pending), and wB1 (pending+staged)!
  const retainedPending = await h.invoke<{
    items: { workId: string; states: string[] }[];
    total: number;
  }>("SharedPublisher", pubKey, "listRetainedWorks");
  const byWork = new Map(
    retainedPending.items.map((item) => [item.workId, item.states]),
  );
  assert.deepEqual(byWork.get(wA1v2.workId), ["published"]);
  assert.deepEqual(byWork.get(wA2.workId), ["published", "pending"]);
  assert.deepEqual(byWork.get(wB1.workId), ["pending", "staged"]);
  assert.equal(byWork.has(wA1.workId), false); // already superseded & merged!

  // Once PR #3 merges, wA1v2 drops out of listRetainedWorks (ready for Slice 3.7 cleanup!).
  const pendingUrl = (
    await h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "status")
  ).pending!.pr;
  setPrStatus(pendingUrl, "merged");
  h.advanceClock(60000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  const retainedMerged = await h.invoke<{
    items: { workId: string; states: string[] }[];
    total: number;
  }>("SharedPublisher", pubKey, "listRetainedWorks");
  const afterMergeWorks = new Set(retainedMerged.items.map((i) => i.workId));
  assert.equal(afterMergeWorks.has(wA1v2.workId), false);
  assert.equal(afterMergeWorks.has(wA2.workId), true);
  assert.equal(afterMergeWorks.has(wB1.workId), true);
});

test("blocks foreign CID unless allowReplace is set, while allowing dry-run preview and own CIDs", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-foreign-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  const { cli, uploads } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County"], "pinal"),
  );
  const { atlas, proposals, pages } = fakeAtlas();
  pages.set("counties/AZ/pinal.json", {
    county: "pinal",
    state: "AZ",
    fips: "04021",
    groups: {
      county: {
        cid: "baguforeignnodecid",
        schema: "bafkschemacounty",
        tables: "bafktablesforeign",
      },
    },
  });

  const makeCfg = (dryRun: boolean, allowReplace: boolean) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County"],
            sources: { assessor: { list: listPath, pacing } },
            publish: {
              enabled: true,
              dryRun,
              allowReplace,
              schedule: { cron: "0 * * * *", timeZone: "UTC" },
            },
          },
        },
      }),
    );

  let cfg = makeCfg(false, false);
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const pubKey = sharedPublisherKey("04021", "County");
  await seedValidatedOutput({
    root,
    h,
    county: {
      state: "AZ",
      county: "pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-1",
    recordKey: "100",
    recordIndex: 1,
    payload: "zip-100",
  });

  // Arm, advance past cron -> live publish blocked by foreign CID (no uploads, no PR).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  const blocked = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error ?? "", /baguforeignnodecid|allowReplace/);
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  // Dry-run succeeds even with foreign CID and writes replaces note to pr.md.
  cfg = makeCfg(true, false);
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  const dry = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(dry.stage, "dry-run");
  assert.equal(uploads.length, 0);
  const prMd = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pr.md"),
    "utf8",
  );
  assert.match(prMd, /baguforeignnodecid/);

  // Enable allowReplace -> live publish succeeds and documents replaces in PR body.
  cfg = makeCfg(false, true);
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  assert.equal(uploads.length, 2);
  assert.equal(proposals.length, 1);
  assert.match(proposals[0].body, /replaces.*baguforeignnodecid/);
});

test("fences owner/generation/plan mid-flight and on delayed retries, and rejects ambiguous concurrent ownership including legacy config", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-fence-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  const { cli, uploads } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County"], "pinal"),
  );
  const { atlas, proposals } = fakeAtlas();

  const makeCfg = (opts?: {
    generation?: number;
    legacyConflict?: boolean;
    duplicateShared?: boolean;
    publishEnabled?: boolean;
  }): Config => {
    const counties: Record<string, unknown> = {
      pinal: {
        enabled: true,
        owner: "studio",
        generation: opts?.generation ?? 1,
        state: "AZ",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County"],
        sources: { assessor: { list: listPath, pacing } },
        publish: {
          enabled: opts?.publishEnabled ?? true,
          dryRun: false,
          schedule: { cron: "0 * * * *", timeZone: "UTC" },
        },
      },
    };
    if (opts?.legacyConflict) {
      counties["pinal-legacy"] = {
        // Even disabled legacy county with publish.enabled: true is a concurrent publisher conflict!
        enabled: false,
        owner: "studio",
        state: "AZ",
        fips: "04021",
        site: "legacy-pinal",
        dataGroup: "County",
        hosts: ["assessor.pinal.example.org"],
        docTypes: ["DEED"],
        packagePath: "/tmp/legacy.zip",
        sha256: "f".repeat(64),
        publish: {
          enabled: true,
          dryRun: false,
          schedule: { cron: "0 * * * *", timeZone: "UTC" },
        },
      };
    }
    if (opts?.duplicateShared) {
      counties["pinal-dup"] = {
        enabled: true,
        owner: "studio",
        state: "AZ",
        fips: "04021",
        hosts: ["assessor.pinal.example.org"],
        dataGroups: ["County"],
        sources: { assessor: { list: listPath, pacing } },
        publish: {
          enabled: true,
          dryRun: false,
          schedule: { cron: "0 * * * *", timeZone: "UTC" },
        },
      };
    }
    return readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties,
      }),
    );
  };

  let cfg = makeCfg();
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 1);

  let mutateAfterBuild = false;
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
    {
      async afterRun(service, _key, name) {
        if (
          service === "SharedPublisher" &&
          name === "build-snapshot" &&
          mutateAfterBuild
        ) {
          mutateAfterBuild = false;
          // Owner generation changes mid-flight right after build and BEFORE upload!
          cfg = makeCfg({ generation: 2 });
          await writeOwner(
            join(root, "progress", "owners", "pinal.json"),
            "studio",
            2,
          );
        }
      },
    },
  );
  const pubKey = sharedPublisherKey("04021", "County");
  await seedValidatedOutput({
    root,
    h,
    county: {
      state: "AZ",
      county: "pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-1",
    recordKey: "100",
    recordIndex: 1,
    payload: "zip-100",
  });

  // Arm at 10:00.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  // Mid-flight generation bump after build -> MUST abort before upload or PR!
  mutateAfterBuild = true;
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const dueNudge = h.sent.find((s) => s.to === "SharedPublisher")!;
  await h.invoke("SharedPublisher", pubKey, "nudge", dueNudge.input);
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  // Stale delayed retry with old generation 1 -> dropped cleanly with zero side effects!
  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
  });
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  // Ambiguous concurrent ownership with legacy config -> blocked!
  cfg = makeCfg({ generation: 1, legacyConflict: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 1);
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const legacyBlocked = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(legacyBlocked.stage, "blocked");
  assert.match(legacyBlocked.error ?? "", /legacy.*pinal-legacy/i);
  assert.equal(proposals.length, 0);

  // Ambiguous concurrent ownership across duplicate shared-input entries -> blocked!
  cfg = makeCfg({ generation: 1, duplicateShared: true });
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const dupBlocked = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(dupBlocked.stage, "blocked");
  assert.match(dupBlocked.error ?? "", /multiple county entries/i);
  assert.equal(proposals.length, 0);
});

test("preserves pending PR on partial failure, schedules fenced delayed retry, recovers after lost proposal response, and fails on corrupt artifact", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-recover-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n200\n");

  const { cli } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County"], "pinal"),
  );
  const baseAtlas = fakeAtlas();
  let dropNextProposalResponse = false;
  const droppedPages: { path: string; page: CountyPage }[] = [];
  const atlas: AtlasClient = {
    page: (repo, path) => baseAtlas.atlas.page(repo, path),
    status: (repo, url) => baseAtlas.atlas.status!(repo, url),
    propose: async (p) => {
      if (dropNextProposalResponse) {
        dropNextProposalResponse = false;
        // Simulate GitHub accepting the PR and someone merging it, while our HTTP response was lost!
        droppedPages.push({
          path: p.path,
          page: JSON.parse(p.content) as CountyPage,
        });
        throw Error("socket hang up after propose");
      }
      return baseAtlas.atlas.propose!(p);
    },
  };

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County"],
          sources: { assessor: { list: listPath, pacing } },
          publish: {
            enabled: true,
            dryRun: false,
            schedule: { cron: "0 * * * *", timeZone: "UTC" },
          },
        },
      },
    }),
  );
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "pinal.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const pubKey = sharedPublisherKey("04021", "County");
  const county: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };

  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-1",
    recordKey: "100",
    recordIndex: 1,
    payload: "zip-100",
  });

  // Arm & publish PR #1 (stays open).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );
  const pr1 = (
    await h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "status")
  ).pending!;
  assert.equal(pr1.pr, "https://github.com/elephant-xyz/atlas/pull/1");

  // Add parcel 200 and simulate lost proposal response (upload succeeds, propose throws after GitHub got it!).
  const w2 = await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-2",
    recordKey: "200",
    recordIndex: 2,
    payload: "zip-200",
  });
  dropNextProposalResponse = true;
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  // Pending PR #1 evidence MUST still be preserved; published state NOT advanced; CID of attempt 2 saved; delayed retry scheduled!
  const afterFail = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(afterFail.stage, "failed");
  assert.equal(afterFail.pending?.pr, pr1.pr);
  assert.equal(afterFail.counts.publishedSlots, 0);
  assert.equal(afterFail.cids.length, 2);
  const delayedRetry = h.sent.find(
    (s) => s.to === "SharedPublisher" && s.delayMs !== undefined,
  );
  assert.ok(delayedRetry, "expected delayed retry to be scheduled");
  const droppedPage = droppedPages.at(-1);
  assert.ok(droppedPage);

  // Now PR #1 (with the updated 2-record CID from the lost response!) is merged on Atlas!
  baseAtlas.setPrStatus(pr1.pr, "merged");
  baseAtlas.pages.set(droppedPage.path, droppedPage.page);

  // Fire the delayed retry after backoff -> MUST recognize our own CID (no foreign-CID block!), recover published state to 2 slots, and NOT re-propose!
  h.advanceClock(delayedRetry.delayMs!);
  const proposalsBefore = baseAtlas.proposals.length;
  await h.invoke("SharedPublisher", pubKey, "nudge", delayedRetry.input);
  const recovered = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(recovered.stage, "unchanged");
  assert.equal(recovered.pending, undefined);
  assert.equal(recovered.counts.publishedSlots, 2);
  assert.equal(recovered.last?.cid, droppedPage.page.groups.county.cid);
  assert.equal(baseAtlas.proposals.length, proposalsBefore);

  // Corrupt stored artifact bytes -> next publish fails integrity verification without advancing published state!
  await writeFile(join(root, w2.archive.location), "CORRUPTED");
  await seedValidatedOutput({
    root,
    h,
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    datasetId: "parcels",
    transformId: "property",
    runId: "run-3",
    recordKey: "300",
    recordIndex: 3,
    payload: "zip-300",
  });
  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await h.invoke(
    "SharedPublisher",
    pubKey,
    "nudge",
    h.sent.find((s) => s.to === "SharedPublisher")!.input,
  );
  const corruptStatus = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(corruptStatus.stage, "failed");
  assert.match(corruptStatus.error ?? "", /corrupt|integrity|mismatch/i);
  assert.equal(corruptStatus.counts.publishedSlots, 2);
});

test("publishes multi-source assembled dataset outputs identically and stays idempotent across replayed ingest steps", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-asm-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listA = join(root, "roll.csv");
  const listB = join(root, "sales.csv");
  await writeFile(listA, "parcel_id\nP-1\n");
  await writeFile(listB, "parcel_id\nP-1\n");

  const planReport = {
    command: "prepare",
    operation: "plan",
    input: { state: "FL", county: "duval", data_groups: ["County"] },
    version: 1,
    config_commit: COMMIT_A,
    sources: {
      roll: { mode: "direct", host: "roll.duval.example.org" },
      sales: { mode: "direct", host: "sales.duval.example.org" },
    },
    datasets: {
      dossier: { sources: ["roll", "sales"], assemble: "by_parcel" },
    },
    transforms: { property: { dataset: "dossier" } },
    publications: { County: ["property"] },
  };
  const { cli } = fakePublishCli(planReport);
  const { atlas, proposals } = fakeAtlas();

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        duval: {
          enabled: true,
          owner: "studio",
          state: "FL",
          hosts: ["roll.duval.example.org", "sales.duval.example.org"],
          dataGroups: ["County"],
          sources: {
            roll: { list: listA, pacing },
            sales: { list: listB, pacing },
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
  await mkdir(join(root, "progress", "owners"), { recursive: true });
  await writeOwner(join(root, "progress", "owners", "duval.json"));

  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );

  // Record an assembled-dataset validated output into PublicationHandoff.
  const artifacts = createArtifactStore({ provider: "filesystem", root });
  const county: CanonicalCounty = {
    state: "FL",
    county: "duval",
    scriptCounty: "duval",
    fips: "12031",
  };
  const inputArchiveId = assembledArchiveKey({
    fips: "12031",
    configCommit: COMMIT_A,
    datasetId: "dossier",
    runId: "asm-run-1",
    recordKey: "P-1",
  });
  const tmpOut = join(root, "asm-out.zip");
  await writeFile(tmpOut, "assembled-property-P-1");
  const committed = await artifacts.putTransformOutput(
    {
      fips: "12031",
      configCommit: COMMIT_A,
      datasetId: "dossier",
      transformId: "property",
      publicationGroup: "County",
      inputArchiveId,
    },
    tmpOut,
  );
  const pubKey = sharedPublisherKey("12031", "County");
  await h.invoke("PublicationHandoff", pubKey, "recordOutput", {
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    owner: "studio",
    generation: 1,
    archive: committed.archive,
    producer: {
      datasetId: "dossier",
      transformId: "property",
      scriptPath: "states/FL/duval/transforms/property/handler.js",
      scriptSha256: sha256("script:property"),
    },
    lineage: {
      inputArchiveId,
      inputKind: "assembled",
      assembler: "by_parcel",
      runId: "asm-run-1",
      recordKey: "P-1",
    },
    cliVersion: "2.11.0-test",
  });

  // Plan via HarvestFleet, then trigger via manual SharedPublisher.run (also tests replay if catalog already committed).
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const status1 = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(status1.stage, "published");
  assert.equal(status1.counts.ingestedWorks, 1);
  assert.equal(proposals.length, 1);
  assert.equal(proposals[0].path, "counties/FL/duval.json");
  assert.match(proposals[0].body, /dossier\/property/);

  // Simulate replay where a fresh Restate state re-ingests offset 0 against the already-committed disk catalog.
  const runtime2 = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({ cli, version: "2.11.0-test" }),
    atlas,
  });
  t.after(() => runtime2.close());
  const h2 = createRuntimeHarness(
    runtime2.definitions as unknown as ServiceDef[],
  );
  await h2.invoke("PublicationHandoff", pubKey, "recordOutput", {
    county,
    publicationGroup: "County",
    configCommit: COMMIT_A,
    owner: "studio",
    generation: 1,
    archive: committed.archive,
    producer: {
      datasetId: "dossier",
      transformId: "property",
      scriptPath: "states/FL/duval/transforms/property/handler.js",
      scriptSha256: sha256("script:property"),
    },
    lineage: {
      inputArchiveId,
      inputKind: "assembled",
      assembler: "by_parcel",
      runId: "asm-run-1",
      recordKey: "P-1",
    },
    cliVersion: "2.11.0-test",
  });
  await h2.invoke("HarvestFleet", "studio", "reconcile");
  const replayed = await h2.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(replayed.stage, "unchanged");
  assert.equal(replayed.counts.ingestedWorks, 1);
  assert.equal(proposals.length, 1);
});

const restateBinary = process.env.RESTATE_SERVER;
const realCliBinary = process.env.ELEPHANT_CLI_BIN;
const publishFixturesDir = process.env.ELEPHANT_PUBLISH_FIXTURES_DIR;

test(
  "real Restate server runs HarvestFleet -> SourceWorker -> TransformWorker -> PublicationHandoff -> SharedPublisher without SDK errors or deadlocks",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "shared-pub-restate-"));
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
    await writeFile(listPath, "parcel_id\n01234560A\n");
    const planReport = pinalPlanReport(COMMIT_A, ["County", "Tax"], "pinal");
    const baseCli = fakePublishCli(planReport);
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        return handleFakeFetch(args, (row) => `raw:${row}`);
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        const group = tid === "property" ? "County" : "Tax";
        await writeFile(cliFlag(args, "--output-zip"), `transformed:${tid}`);
        return fakeTransformReport({
          transform: tid,
          dataset: "parcels",
          dataGroup: group,
          state: "AZ",
          county: "pinal",
          commit: COMMIT_A,
        });
      }
      return baseCli.cli(args, timeout, env);
    };
    const { atlas, proposals, pages, setPrStatus } = fakeAtlas();

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County", "Tax"],
            sources: { assessor: { list: listPath, pacing } },
            publish: {
              enabled: true,
              dryRun: false,
              schedule: { cron: "* * * * *", timeZone: "UTC" },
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

    // Wait for both County and Tax transform outputs to land in PublicationHandoff.
    for (let i = 0; i < 80; i++) {
      const cStatus = await fetch(
        `${ingress}/PublicationHandoff/04021~county/status`,
        { method: "POST" },
      ).then((r) => (r.ok ? r.json() : null));
      const tStatus = await fetch(
        `${ingress}/PublicationHandoff/04021~tax/status`,
        { method: "POST" },
      ).then((r) => (r.ok ? r.json() : null));
      if (cStatus?.slotCount === 1 && tStatus?.slotCount === 1) break;
      await wait(150);
    }

    // Trigger both canonical publishers via public ingress `run` (proves zero deadlock on real Restate).
    const countyRes = (await fetch(
      `${ingress}/SharedPublisher/04021~county/run`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      },
    ).then((r) => r.json())) as SharedPublisherStatus;
    assert.equal(countyRes.stage, "published");
    assert.ok(countyRes.pending?.pr);
    setPrStatus(countyRes.pending!.pr, "merged");

    const taxRes = (await fetch(`${ingress}/SharedPublisher/04021~tax/run`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({}),
    }).then((r) => r.json())) as SharedPublisherStatus;
    assert.equal(taxRes.stage, "published");
    assert.ok(taxRes.pending?.pr);
    setPrStatus(taxRes.pending!.pr, "merged");

    const finalPage = pages.get("counties/AZ/pinal.json")!;
    assert.ok(finalPage.groups.county?.cid);
    assert.ok(finalPage.groups.tax?.cid);
    assert.equal(proposals.length, 2);

    const retained = (await fetch(
      `${ingress}/SharedPublisher/04021~county/listRetainedWorks`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      },
    ).then((r) => r.json())) as { total: number };
    assert.equal(retained.total, 1);
  },
);

test(
  "real Restate + real elephant-cli offline smoke publishes CA/Sacramento two-producer permits and AZ/Pinal three groups matching expected Atlas pages",
  {
    skip: !restateBinary || !realCliBinary || !publishFixturesDir,
    timeout: 120000,
  },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "shared-pub-smoke-"));
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      root,
    );
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });

    const pinalList = join(root, "pinal.csv");
    const sacS1List = join(root, "sac-s1.csv");
    const sacS5List = join(root, "sac-s5.csv");
    await writeFile(pinalList, "parcel_id\n01234560A\n");
    await writeFile(sacS1List, "OBJECTID\n1001\n");
    await writeFile(sacS5List, "OBJECTID\n1001\n");

    const pinalPlan = pinalPlanReport(
      COMMIT_A,
      ["County", "Tax", "Sales History"],
      "pinal",
    );
    const sacPlan = {
      command: "prepare",
      operation: "plan",
      input: {
        state: "CA",
        county: "sacramento",
        data_groups: ["Property Improvement"],
      },
      version: 1,
      config_commit: COMMIT_A,
      sources: {
        services1: { mode: "direct", host: "services1.arcgis.com" },
        services5: { mode: "direct", host: "services5.arcgis.com" },
      },
      datasets: {
        permits_s1: { sources: ["services1"] },
        permits_s5: { sources: ["services5"] },
      },
      transforms: {
        permits_services1: { dataset: "permits_s1" },
        permits_services5: { dataset: "permits_s5" },
      },
      publications: {
        "Property Improvement": ["permits_services1", "permits_services5"],
      },
    };

    const realCli = elephantCli(realCliBinary!);
    const uploads: string[] = [];
    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args.includes("--plan")) {
        const county = cliFlag(args, "--county").toLowerCase();
        return {
          ok: true,
          report: county === "pinal" ? pinalPlan : sacPlan,
        };
      }
      if (args[0] === "prepare" && args[1] === "fetch") {
        return handleFakeFetch(args, (row, src) => `raw:${src}:${row}`);
      }
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        const fixtureMap: Record<
          string,
          {
            file: string;
            dataset: string;
            group: string;
            state: string;
            county: string;
          }
        > = {
          property: {
            file: "property.zip",
            dataset: "parcels",
            group: "County",
            state: "AZ",
            county: "pinal",
          },
          taxes: {
            file: "taxes.zip",
            dataset: "parcels",
            group: "Tax",
            state: "AZ",
            county: "pinal",
          },
          sales: {
            file: "sales.zip",
            dataset: "parcels",
            group: "Sales History",
            state: "AZ",
            county: "pinal",
          },
          permits_services1: {
            file: "permits_services1.zip",
            dataset: "permits_s1",
            group: "Property Improvement",
            state: "CA",
            county: "sacramento",
          },
          permits_services5: {
            file: "permits_services5.zip",
            dataset: "permits_s5",
            group: "Property Improvement",
            state: "CA",
            county: "sacramento",
          },
        };
        const spec = fixtureMap[tid];
        assert.ok(spec, "unexpected transform " + tid);
        await copyFile(
          join(publishFixturesDir!, spec.file),
          cliFlag(args, "--output-zip"),
        );
        return fakeTransformReport({
          transform: tid,
          dataset: spec.dataset,
          dataGroup: spec.group,
          state: spec.state,
          county: spec.county,
          commit: COMMIT_A,
        });
      }
      if (args[0] === "upload") {
        // Stub ONLY upload (and Atlas PR via fakeAtlas).
        uploads.push(args[1]);
        await writeFile(
          cliFlag(args, "--output-json"),
          JSON.stringify({ ok: true }),
        );
        return { ok: true, report: { command: "upload", ok: true } };
      }
      // Run REAL elephant-cli for validate, hash, and export-tables offline!
      return realCli(args, timeout, {
        ...env,
        ELEPHANT_OFFLINE: "1",
      });
    };

    const { atlas, pages, setPrStatus } = fakeAtlas();
    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: ["County", "Tax", "Sales History"],
            sources: { assessor: { list: pinalList, pacing } },
            publish: {
              enabled: true,
              dryRun: false,
              schedule: { cron: "0 0 1 1 *", timeZone: "UTC" },
            },
          },
          sacramento: {
            enabled: true,
            owner: "studio",
            state: "CA",
            hosts: ["services1.arcgis.com", "services5.arcgis.com"],
            dataGroups: ["Property Improvement"],
            sources: {
              services1: { list: sacS1List, pacing },
              services5: { list: sacS5List, pacing },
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
        resolve: async () => ({ cli: hybridCli, version: "2.11.0-smoke" }),
        atlas,
      },
    });

    // Wait for all 4 handoffs (Pinal 3x1, Sacramento 1x2).
    const expectedHandoffs = [
      ["04021~county", 1],
      ["04021~tax", 1],
      ["04021~sales_history", 1],
      ["06067~property_improvement", 2],
    ] as const;
    for (let i = 0; i < 120; i++) {
      let ready = true;
      for (const [k, count] of expectedHandoffs) {
        const st = await fetch(`${ingress}/PublicationHandoff/${k}/status`, {
          method: "POST",
        }).then((r) => (r.ok ? r.json() : null));
        if (!st || st.slotCount < count) ready = false;
      }
      if (ready) break;
      await wait(150);
    }

    // Publish all 3 AZ/Pinal groups sequentially, merging each to confirm cross-group preservation on pinal.json.
    for (const k of ["04021~county", "04021~tax", "04021~sales_history"]) {
      const res = (await fetch(`${ingress}/SharedPublisher/${k}/run`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }).then((r) => r.json())) as SharedPublisherStatus;
      assert.equal(res.stage, "published", `${k}: ${res.error}`);
      setPrStatus(res.pending!.pr, "merged");
    }
    const expectedPinal = JSON.parse(
      await readFile(join(publishFixturesDir!, "pinal.json"), "utf8"),
    ) as CountyPage;
    assert.deepEqual(pages.get("counties/AZ/pinal.json"), expectedPinal);

    // Publish CA/Sacramento Property Improvement (2 permit producers sharing OBJECTID 1001 & parcel 00123456789012).
    const sacRes = (await fetch(
      `${ingress}/SharedPublisher/06067~property_improvement/run`,
      {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      },
    ).then((r) => r.json())) as SharedPublisherStatus;
    assert.equal(sacRes.stage, "published", sacRes.error);
    setPrStatus(sacRes.pending!.pr, "merged");

    const expectedSac = JSON.parse(
      await readFile(join(publishFixturesDir!, "sacramento.json"), "utf8"),
    ) as CountyPage;
    assert.deepEqual(pages.get("counties/CA/sacramento.json"), expectedSac);

    // Verify both distinct permit records appear in Sacramento's hash.csv matching publish-fixtures/permits.csv!
    const actualCsv = (
      await readFile(
        join(
          root,
          "publish-shared",
          "06067",
          "property_improvement",
          "out",
          "hash.csv",
        ),
        "utf8",
      )
    )
      .trim()
      .split("\n")
      .slice(1)
      .map((line) => line.split(",")[2])
      .sort();
    const expectedCsv = (
      await readFile(join(publishFixturesDir!, "permits.csv"), "utf8")
    )
      .trim()
      .split("\n")
      .slice(1)
      .map((line) => line.split(",")[2])
      .sort();
    assert.equal(actualCsv.length, 2);
    assert.deepEqual(actualCsv, expectedCsv);
    assert.equal(uploads.length, 8); // 4 groups x (CAR + tables)
  },
);
