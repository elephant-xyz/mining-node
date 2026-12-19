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
  sourceArchiveKey,
  sourceArtifactKey,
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
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  fakeTransformReport,
  handleFakeFetch,
  openGate,
  pacing,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
  writeOwner,
} from "./shared-input-harness.ts";

const PINAL: CanonicalCounty = {
  state: "AZ",
  county: "pinal",
  scriptCounty: "pinal",
  fips: "04021",
};
const HOURLY_LIVE = {
  enabled: true,
  dryRun: false,
  schedule: { cron: "0 * * * *", timeZone: "UTC" },
};

function fakePublishCli(planReport: unknown) {
  const uploads: string[] = [];
  const cli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: planReport };
    if (args[0] === "hash") {
      const dir = args[1];
      const files = (await readdir(dir)).sort();
      const contents: string[] = [];
      for (const f of files)
        contents.push(`${f}:${sha256(await readFile(join(dir, f)))}`);
      await writeFile(cliFlag(args, "--output-car"), contents.join("\n"));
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
    if (args[0] === "validate") return validateOk();
    if (args[0] === "export-tables") {
      const car = await readFile(args[1], "utf8");
      const cid =
        "bagu" + createHash("sha256").update(car).digest("hex").slice(0, 16);
      const atlasPagePath = cliFlag(args, "--atlas-page");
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
  return { cli, uploads };
}

function fakeAtlas() {
  const pages = new Map<string, CountyPage>();
  const proposals: Parameters<NonNullable<AtlasClient["propose"]>>[0][] = [];
  const prState = new Map<string, "open" | "closed" | "merged">();
  const prBranch = new Map<string, string>();
  let statusCalls = 0;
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
    status: async (_repo, url) => {
      statusCalls++;
      return prState.get(url) ?? "closed";
    },
  };
  return {
    atlas,
    pages,
    proposals,
    get statusCalls() {
      return statusCalls;
    },
    setPrStatus(url: string, state: "open" | "closed" | "merged") {
      prState.set(url, state);
      if (state === "merged") {
        const latest = [...proposals]
          .reverse()
          .find((p) => prBranch.get(p.branch) === url);
        if (latest)
          pages.set(latest.path, JSON.parse(latest.content) as CountyPage);
      }
    },
  };
}

function pinalPlanReport(configCommit = COMMIT_A, groups = ["County"]) {
  const transforms: Record<string, { dataset: string }> = {};
  const publications: Record<string, string[]> = {};
  const map: Record<string, string> = {
    County: "property",
    Tax: "taxes",
    "Sales History": "sales",
  };
  for (const g of groups) {
    transforms[map[g]] = { dataset: "parcels" };
    publications[g] = [map[g]];
  }
  return {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "pinal", data_groups: groups },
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

function sacPlanReport(configCommit = COMMIT_A) {
  return {
    command: "prepare",
    operation: "plan",
    input: {
      state: "CA",
      county: "sacramento",
      data_groups: ["Property Improvement"],
    },
    version: 1,
    config_commit: configCommit,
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
}

function pinalCountyCfg(
  list: string,
  publish: Record<string, unknown> = HOURLY_LIVE,
  extra: Record<string, unknown> = {},
) {
  return {
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County"],
    sources: { assessor: { list, pacing } },
    publish,
    ...extra,
  };
}

function sacCountyCfg(
  list1: string,
  list5: string,
  publish: Record<string, unknown> = HOURLY_LIVE,
) {
  return {
    state: "CA",
    hosts: ["services1.arcgis.com", "services5.arcgis.com"],
    dataGroups: ["Property Improvement"],
    sources: {
      services1: { list: list1, pacing },
      services5: { list: list5, pacing },
    },
    publish,
  };
}

async function seedValidatedOutput(params: {
  root: string;
  h: ReturnType<typeof createRuntimeHarness>;
  county?: CanonicalCounty;
  publicationGroup?: string;
  configCommit?: string;
  datasetId?: string;
  transformId?: string;
  sourceId?: string;
  runId: string;
  recordKey: string;
  recordIndex?: number;
  payload: string;
  owner?: string;
  generation?: number;
  seedSourceArchive?: boolean;
}) {
  const county = params.county ?? PINAL;
  const publicationGroup = params.publicationGroup ?? "County";
  const configCommit = params.configCommit ?? COMMIT_A;
  const datasetId = params.datasetId ?? "parcels";
  const transformId = params.transformId ?? "property";
  const sourceId = params.sourceId ?? "assessor";
  const recordIndex = params.recordIndex ?? 1;

  const artifacts = createArtifactStore({
    provider: "filesystem",
    root: params.root,
  });
  const tmpDir = join(params.root, ".tmp-seed");
  await mkdir(tmpDir, { recursive: true });
  const inputArchiveId = sourceArchiveKey({
    fips: county.fips,
    sourceId,
    configCommit,
    runId: params.runId,
    recordIndex,
  });
  let sourceArchivePath: string | undefined;
  if (params.seedSourceArchive) {
    const srcLocal = join(tmpDir, `src-${inputArchiveId}.zip`);
    await writeFile(srcLocal, `raw-source:${params.recordKey}`);
    const src = await artifacts.putSourceArchive(
      {
        fips: county.fips,
        sourceId,
        configCommit,
        runId: params.runId,
        recordIndex,
      },
      srcLocal,
    );
    sourceArchivePath = join(
      params.root,
      sourceArtifactKey({
        fips: county.fips,
        sourceId,
        configCommit,
        runId: params.runId,
        recordIndex,
      }),
    );
    assert.ok(src.archive.location);
  }
  const outLocal = join(
    tmpDir,
    `out-${transformId}-${params.recordKey}-${sha256(params.payload).slice(0, 8)}.zip`,
  );
  await writeFile(outLocal, params.payload);
  const committed = await artifacts.putTransformOutput(
    {
      fips: county.fips,
      configCommit,
      datasetId,
      transformId,
      publicationGroup,
      inputArchiveId,
    },
    outLocal,
  );
  const res = await params.h.invoke<{
    created: boolean;
    record: { workId: string; slotId: string };
  }>(
    "PublicationHandoff",
    publicationHandoffKey(county.fips, publicationGroup),
    "recordOutput",
    {
      county,
      publicationGroup,
      configCommit,
      owner: params.owner ?? "studio",
      generation: params.generation ?? 1,
      archive: committed.archive,
      producer: {
        datasetId,
        transformId,
        scriptPath: `states/${county.state}/${county.scriptCounty}/transforms/${transformId}/handler.js`,
        scriptSha256: sha256(`script:${transformId}`),
      },
      lineage: {
        inputArchiveId,
        inputKind: "source",
        sourceId,
        runId: params.runId,
        recordKey: params.recordKey,
        recordIndex,
      },
      cliVersion: "2.11.0-test",
    },
  );
  return { ...res.record, archive: committed.archive, sourceArchivePath };
}

async function tick(
  h: ReturnType<typeof createRuntimeHarness>,
  pubKey: string,
  advanceMs = 0,
) {
  if (advanceMs) h.advanceClock(advanceMs);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const nudge = h.sent.find(
    (s) => s.to === "SharedPublisher" && s.key === pubKey,
  );
  assert.ok(nudge, `expected nudge for ${pubKey}`);
  await h.invoke("SharedPublisher", pubKey, "nudge", nudge.input);
  const done = h.sent.find(
    (s) =>
      s.method === "sharedPublishDone" &&
      (s.input as { pubKey: string }).pubKey === pubKey,
  );
  if (done)
    await h.invoke("HarvestFleet", "studio", "sharedPublishDone", done.input);
  return h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "status");
}

function nodeCfg(root: string, counties: Record<string, unknown>): Config {
  return readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties,
    }),
  );
}

test("fleet schedules canonical SharedPublisher per (FIPS, group), completes PR lifecycle, supports custom entry slugs, avoids idle GitHub polling, and never deletes source archives", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-basic-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  const { cli, uploads } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["Sales History"]),
  );
  const atlasObj = fakeAtlas();
  const makeCounty = (dryRun: boolean) =>
    pinalCountyCfg(
      listPath,
      { ...HOURLY_LIVE, dryRun },
      { fips: "04021", dataGroups: ["Sales History"] },
    );

  let cfg = nodeCfg(root, {
    "pinal-custom-slug": {
      enabled: true,
      owner: "studio",
      ...makeCounty(true),
    },
  });
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal-custom-slug",
    makeCounty(true),
    cli,
    undefined,
    atlasObj.atlas,
    async () => cfg,
  );
  t.after(() => runtime.close());

  const pubKey = sharedPublisherKey("04021", "Sales History");
  assert.equal(pubKey, "04021~sales_history");
  const seeded = await seedValidatedOutput({
    root,
    h,
    publicationGroup: "Sales History",
    transformId: "sales",
    runId: "run-1",
    recordKey: "100-01",
    payload: "zip-sales-100-01",
    seedSourceArchive: true,
  });

  await tick(h, pubKey);
  assert.equal(uploads.length, 0);
  assert.equal((await tick(h, pubKey, 3600000)).stage, "dry-run");
  assert.equal(uploads.length, 0);
  assert.equal(atlasObj.proposals.length, 0);

  cfg = nodeCfg(root, {
    "pinal-custom-slug": {
      enabled: true,
      owner: "studio",
      ...makeCounty(false),
    },
  });
  const pending = await tick(h, pubKey, 3600000);
  assert.equal(pending.stage, "published");
  assert.equal(
    pending.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/1",
  );
  assert.equal(uploads.length, 2);
  assert.equal(atlasObj.proposals[0].path, "counties/AZ/pinal.json");
  assert.equal(
    atlasObj.proposals[0].branch,
    "mining-node/sales_history-az-pinal",
  );
  assert.match(
    atlasObj.proposals[0].title,
    /^AZ\/pinal: sales_history group, 1 records/,
  );

  // Idle nudges while PR #1 is open MUST NOT poll GitHub status (B3).
  const statusCallsBeforeIdle = atlasObj.statusCalls;
  await tick(h, pubKey, 60000);
  await tick(h, pubKey, 60000);
  assert.equal(atlasObj.statusCalls, statusCallsBeforeIdle);

  // Due run polls once, returns unchanged, no duplicate PR.
  assert.equal((await tick(h, pubKey, 3480000)).stage, "unchanged");
  assert.equal(atlasObj.statusCalls, statusCallsBeforeIdle + 1);
  assert.equal(atlasObj.proposals.length, 1);

  // Close PR #1 -> next due run re-proposes PR #2.
  atlasObj.setPrStatus(
    "https://github.com/elephant-xyz/atlas/pull/1",
    "closed",
  );
  const reproposed = await tick(h, pubKey, 3600000);
  assert.equal(
    reproposed.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/2",
  );
  assert.equal(atlasObj.proposals.length, 2);

  // Merge PR #2 -> next due run transitions pending -> last without deleting source archives.
  atlasObj.setPrStatus(
    "https://github.com/elephant-xyz/atlas/pull/2",
    "merged",
  );
  const merged = await tick(h, pubKey, 3600000);
  assert.equal(merged.pending, undefined);
  assert.equal(merged.last?.pr, "https://github.com/elephant-xyz/atlas/pull/2");
  assert.equal(merged.counts.publishedSlots, 1);
  assert.ok(
    atlasObj.pages.get("counties/AZ/pinal.json")?.groups[
      groupKey("Sales History")
    ],
  );
  assert.ok((await stat(seeded.sourceArchivePath!)).isFile());
});

test("adopts unambiguous legacy publish-runs preserving validated files, CID history, and pending PR without touching originals or importing unrelated counties", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-adopt-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100-01\n");

  const legacyDir = join(root, "publish-runs", "pinal", "county");
  await mkdir(join(legacyDir, "validated"), { recursive: true });
  await writeFile(join(legacyDir, "validated", "run1-0001.zip"), "legacy-1");
  await writeFile(join(legacyDir, "validated", "run1-0002.zip"), "legacy-2");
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

  const unrelatedDir = join(root, "publish-runs", "duval", "county");
  await mkdir(join(unrelatedDir, "validated"), { recursive: true });
  await writeFile(join(unrelatedDir, "validated", "duval-0001.zip"), "duval");
  await writeFile(
    join(unrelatedDir, "state.json"),
    JSON.stringify({ cids: ["baguduvalcid"], published: ["duval-0001.zip"] }),
  );

  const { cli } = fakePublishCli(pinalPlanReport());
  const atlasObj = fakeAtlas();
  atlasObj.pages.set("counties/AZ/pinal.json", {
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
  atlasObj.setPrStatus("https://github.com/elephant-xyz/atlas/pull/99", "open");

  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    undefined,
    atlasObj.atlas,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");

  const afterAdopt = await tick(h, pubKey);
  assert.equal(
    afterAdopt.pending?.pr,
    "https://github.com/elephant-xyz/atlas/pull/99",
  );
  assert.equal(afterAdopt.counts.legacyRecords, 2);

  atlasObj.setPrStatus(
    "https://github.com/elephant-xyz/atlas/pull/99",
    "merged",
  );
  atlasObj.pages.set("counties/AZ/pinal.json", {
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
  const afterMerge = await tick(h, pubKey, 3600000);
  assert.equal(afterMerge.pending, undefined);
  assert.equal(afterMerge.last?.cid, "bagulegacycid0002");
  assert.equal(
    await readFile(join(legacyDir, "validated", "run1-0001.zip"), "utf8"),
    "legacy-1",
  );
  assert.equal(
    await readFile(join(legacyDir, "validated", "run1-0002.zip"), "utf8"),
    "legacy-2",
  );

  await seedValidatedOutput({
    root,
    h,
    runId: "run-shared-1",
    recordKey: "100-01",
    payload: "shared-3",
  });
  await tick(h, pubKey, 3600000);
  assert.equal(atlasObj.proposals.length, 1);
  assert.match(atlasObj.proposals[0].title, /3 records/);
  assert.match(atlasObj.proposals[0].body, /3 \(1 added or updated\)/);
  const carText = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.equal(carText.trim().split("\n").length, 3);
  assert.ok(carText.includes(sha256("legacy-1")));
  assert.ok(carText.includes(sha256("legacy-2")));
  assert.ok(carText.includes(sha256("shared-3")));
  assert.ok(!carText.includes(sha256("duval")));

  const retained = await h.invoke<{ total: number }>(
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
    const { cli } = fakePublishCli(pinalPlanReport());
    const { atlas, proposals } = fakeAtlas();
    const { h, runtime } = await setupSharedNode(
      root,
      tc.entryName,
      pinalCountyCfg(listPath, HOURLY_LIVE, { fips: "04021" }),
      cli,
      undefined,
      atlas,
    );
    t.after(() => runtime.close());
    const st = await tick(h, sharedPublisherKey("04021", "County"));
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

  const baseCli = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["County", "Tax", "Sales History"]),
  );
  const cli: Cli = async (args, timeout, env) => {
    if (
      args[0] === "hash" &&
      cliFlag(args, "--output-car").includes("-tax.car")
    )
      return { ok: false, report: { error: "simulated tax hash failure" } };
    return baseCli.cli(args, timeout, env);
  };
  const atlasObj = fakeAtlas();
  atlasObj.pages.set("counties/AZ/pinal.json", {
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

  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath, HOURLY_LIVE, {
      dataGroups: ["County", "Tax", "Sales History"],
    }),
    cli,
    undefined,
    atlasObj.atlas,
  );
  t.after(() => runtime.close());
  for (const [group, tid] of [
    ["County", "property"],
    ["Tax", "taxes"],
    ["Sales History", "sales"],
  ] as const) {
    await seedValidatedOutput({
      root,
      h,
      publicationGroup: group,
      transformId: tid,
      runId: "run-1",
      recordKey: "01234560A",
      payload: `payload-${tid}`,
    });
  }

  await h.invoke("HarvestFleet", "studio", "reconcile");
  for (const n of h.sent.filter((s) => s.to === "SharedPublisher"))
    await h.invoke("SharedPublisher", n.key, "nudge", n.input);
  for (const d of h.sent.filter((s) => s.method === "sharedPublishDone"))
    await h.invoke("HarvestFleet", "studio", "sharedPublishDone", d.input);

  h.advanceClock(3600000);
  h.sent.length = 0;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const byKey = new Map(
    h.sent
      .filter((s) => s.to === "SharedPublisher")
      .map((n) => [n.key, n.input]),
  );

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
  atlasObj.setPrStatus(countySt.pending!.pr, "merged");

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
  atlasObj.setPrStatus(salesSt.pending!.pr, "merged");

  assert.equal(atlasObj.proposals.length, 2);
  const finalPage = atlasObj.pages.get("counties/AZ/pinal.json")!;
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

  const { cli } = fakePublishCli(sacPlanReport());
  const { atlas, proposals } = fakeAtlas();
  const { h, runtime } = await setupSharedNode(
    root,
    "sacramento",
    sacCountyCfg(list1, list5),
    cli,
    undefined,
    atlas,
  );
  t.after(() => runtime.close());

  const sac: CanonicalCounty = {
    state: "CA",
    county: "sacramento",
    scriptCounty: "sacramento",
    fips: "06067",
  };
  await seedValidatedOutput({
    root,
    h,
    county: sac,
    publicationGroup: "Property Improvement",
    datasetId: "permits_s1",
    transformId: "permits_services1",
    sourceId: "services1",
    runId: "run-1",
    recordKey: "1001",
    payload: "permit-BP-Alpha",
  });
  await seedValidatedOutput({
    root,
    h,
    county: sac,
    publicationGroup: "Property Improvement",
    datasetId: "permits_s5",
    transformId: "permits_services5",
    sourceId: "services5",
    runId: "run-1",
    recordKey: "1001",
    payload: "permit-BP-Beta",
  });
  await seedValidatedOutput({
    root,
    h,
    county: sac,
    publicationGroup: "Property Improvement",
    datasetId: "permits_s1",
    transformId: "unplanned_extra",
    sourceId: "services1",
    runId: "run-1",
    recordKey: "9999",
    recordIndex: 2,
    payload: "permit-UNPLANNED",
  });

  const pubKey = sharedPublisherKey("06067", "Property Improvement");
  await tick(h, pubKey);
  await tick(h, pubKey, 3600000);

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

test("ingests in bounded pages with frozen high-water mark, preserves dryRun across continuation and failed-retry turns, picks up later arrivals, and does not scan on idle nudges", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-pages-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n1\n");

  const baseCli = fakePublishCli(pinalPlanReport());
  let failHashOnce = true;
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "hash" && failHashOnce) {
      failHashOnce = false;
      return { ok: false, report: { error: "transient hash blip" } };
    }
    return baseCli.cli(args, timeout, env);
  };
  const atlasObj = fakeAtlas();
  let listOutputCalls = 0;
  let listSlotCalls = 0;
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    {
      beforeInvoke(service, _key, method) {
        if (service === "PublicationHandoff" && method === "listOutputs")
          listOutputCalls++;
        if (service === "PublicationHandoff" && method === "listSlots")
          listSlotCalls++;
      },
    },
    atlasObj.atlas,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");

  for (let i = 1; i <= 205; i++) {
    await seedValidatedOutput({
      root,
      h,
      runId: "run-1",
      recordKey: `parcel-${String(i).padStart(4, "0")}`,
      recordIndex: i,
      payload: `zip-${i}`,
    });
  }

  // Idle arm + idle nudge -> ZERO listOutputs calls.
  await tick(h, pubKey);
  await tick(h, pubKey, 300000);
  assert.equal(listOutputCalls, 0);

  // Manual run({ dryRun: true }) with > 200 items must stay dry-run across continuation AND delayed retry after build failure!
  h.sent.length = 0;
  const dryTurn1 = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    { dryRun: true },
  );
  assert.equal(dryTurn1.stage, "ingesting");
  assert.equal(dryTurn1.pinCursor, 200);
  assert.equal(listOutputCalls, 4);
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  // Arrivals #206 and #207 land mid-snapshot before Turn 2 finishes.
  for (let i = 206; i <= 207; i++) {
    await seedValidatedOutput({
      root,
      h,
      runId: "run-2",
      recordKey: `parcel-${String(i).padStart(4, "0")}`,
      recordIndex: i,
      payload: `zip-${i}`,
    });
  }

  // Turn 2 finishes frozen high-water mark 205, hits transient hash error, schedules delayed retry.
  const dryFailed = await tick(h, pubKey);
  assert.equal(dryFailed.stage, "failed");
  assert.equal(dryFailed.pinCursor, 205);
  assert.equal(baseCli.uploads.length, 0);
  assert.equal(atlasObj.proposals.length, 0);
  const delayedRetry = h.sent.find(
    (s) => s.to === "SharedPublisher" && s.delayMs !== undefined,
  );
  assert.ok(delayedRetry);

  // Firing the delayed retry MUST still be dry-run (0 uploads, 0 proposals)!
  h.advanceClock(delayedRetry.delayMs!);
  await h.invoke("SharedPublisher", pubKey, "nudge", delayedRetry.input);
  const dryRecovered = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(dryRecovered.stage, "dry-run");
  assert.equal(dryRecovered.pinCursor, 207);
  assert.equal(baseCli.uploads.length, 0);
  assert.equal(atlasObj.proposals.length, 0);
  assert.equal(listSlotCalls, 0);

  // Next scheduled live pass publishes live (only 1 empty tail check from cursor 207).
  const callsBeforeLive = listOutputCalls;
  const live = await tick(h, pubKey, 3300000);
  assert.equal(live.stage, "published");
  assert.equal(atlasObj.proposals.length, 1);
  assert.match(atlasObj.proposals[0].title, /207 records/);
  assert.equal(listOutputCalls, callsBeforeLive + 1);
});

test("replaces slots with unchanged counts, ignores late old-pin outputs, retains published slots across repin, recovers on A->B->A rollback, and tracks retained works for slice 3.7", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-repin-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n200\n");

  let activePlanReport = pinalPlanReport(COMMIT_A);
  const baseCli = fakePublishCli(activePlanReport);
  const cli: Cli = async (args, timeout, env) =>
    args[0] === "prepare" && args.includes("--plan")
      ? { ok: true, report: activePlanReport }
      : baseCli.cli(args, timeout, env);
  const atlasObj = fakeAtlas();

  let cfg = nodeCfg(root, {
    pinal: {
      enabled: true,
      owner: "studio",
      generation: 1,
      ...pinalCountyCfg(listPath),
    },
  });
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    undefined,
    atlasObj.atlas,
    async () => cfg,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");

  const wA1 = await seedValidatedOutput({
    root,
    h,
    runId: "run-a1",
    recordKey: "100",
    payload: "parcel-100-v1",
  });
  const wA2 = await seedValidatedOutput({
    root,
    h,
    runId: "run-a1",
    recordKey: "200",
    recordIndex: 2,
    payload: "parcel-200-v1",
  });

  await tick(h, pubKey);
  await tick(h, pubKey, 3600000);
  assert.equal(atlasObj.proposals.length, 1);

  const wA1v2 = await seedValidatedOutput({
    root,
    h,
    runId: "run-a2",
    recordKey: "100",
    payload: "parcel-100-v2",
  });
  assert.equal(wA1v2.slotId, wA1.slotId);
  await tick(h, pubKey, 3600000);
  assert.equal(atlasObj.proposals.length, 2);
  const carV2 = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.ok(carV2.includes(sha256("parcel-100-v2")));
  assert.ok(!carV2.includes(sha256("parcel-100-v1")));

  atlasObj.setPrStatus(
    "https://github.com/elephant-xyz/atlas/pull/1",
    "merged",
  );
  await tick(h, pubKey, 3600000);
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });

  activePlanReport = pinalPlanReport(COMMIT_B);
  cfg = nodeCfg(root, {
    pinal: {
      enabled: true,
      owner: "studio",
      generation: 2,
      ...pinalCountyCfg(listPath),
    },
  });
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 2);

  const wB1 = await seedValidatedOutput({
    root,
    h,
    configCommit: COMMIT_B,
    runId: "run-b1",
    recordKey: "100",
    payload: "parcel-100-v3-commitB",
    generation: 2,
  });
  await seedValidatedOutput({
    root,
    h,
    runId: "run-a-late",
    recordKey: "100",
    payload: "parcel-100-LATE-OLD-PIN",
  });

  const repinStatus = await tick(h, pubKey, 3600000);
  assert.equal(repinStatus.stage, "published");
  assert.equal(atlasObj.proposals.length, 3);
  const carB = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.ok(carB.includes(sha256("parcel-100-v3-commitB")));
  assert.ok(carB.includes(sha256("parcel-200-v1")));
  assert.ok(!carB.includes(sha256("parcel-100-LATE-OLD-PIN")));

  const retainedPending = await h.invoke<{
    items: { workId: string; states: string[] }[];
  }>("SharedPublisher", pubKey, "listRetainedWorks");
  const byWork = new Map(
    retainedPending.items.map((i) => [i.workId, i.states]),
  );
  assert.deepEqual(byWork.get(wA1v2.workId), ["published"]);
  assert.deepEqual(byWork.get(wA2.workId), ["published", "pending"]);
  assert.deepEqual(byWork.get(wB1.workId), ["pending", "staged"]);
  assert.equal(byWork.has(wA1.workId), false);

  atlasObj.setPrStatus(repinStatus.pending!.pr, "merged");
  await tick(h, pubKey, 3600000);
  const retainedMerged = await h.invoke<{ items: { workId: string }[] }>(
    "SharedPublisher",
    pubKey,
    "listRetainedWorks",
  );
  assert.deepEqual(
    new Set(retainedMerged.items.map((i) => i.workId)),
    new Set([wA2.workId, wB1.workId]),
  );

  // Pin rollback COMMIT_B -> COMMIT_A resets cursor and re-ingests COMMIT_A outputs (B1).
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  activePlanReport = pinalPlanReport(COMMIT_A);
  cfg = nodeCfg(root, {
    pinal: {
      enabled: true,
      owner: "studio",
      generation: 3,
      ...pinalCountyCfg(listPath),
    },
  });
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 3);
  const rolledBack = await tick(h, pubKey, 3600000);
  assert.equal(rolledBack.stage, "published");
  const carRollback = await readFile(
    join(root, "publish-shared", "04021", "county", "out", "pinal-county.car"),
    "utf8",
  );
  assert.ok(carRollback.includes(sha256("parcel-100-LATE-OLD-PIN")));
  assert.ok(carRollback.includes(sha256("parcel-200-v1")));
});

test("blocks foreign CID across idle ticks unless allowReplace is set, while allowing dry-run preview", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-foreign-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  const { cli, uploads } = fakePublishCli(pinalPlanReport());
  const atlasObj = fakeAtlas();
  atlasObj.pages.set("counties/AZ/pinal.json", {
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
    nodeCfg(root, {
      pinal: {
        enabled: true,
        owner: "studio",
        ...pinalCountyCfg(listPath, { ...HOURLY_LIVE, dryRun, allowReplace }),
      },
    });
  let cfg = makeCfg(false, false);
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    undefined,
    atlasObj.atlas,
    async () => cfg,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");
  await seedValidatedOutput({
    root,
    h,
    runId: "run-1",
    recordKey: "100",
    payload: "zip-100",
  });

  await tick(h, pubKey);
  const blocked = await tick(h, pubKey, 3600000);
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error ?? "", /baguforeignnodecid|allowReplace/);
  assert.equal(uploads.length, 0);
  assert.equal(atlasObj.proposals.length, 0);

  // Idle nudge 60s later MUST preserve non-fence blocked status and error!
  const stillBlocked = await tick(h, pubKey, 60000);
  assert.equal(stillBlocked.stage, "blocked");
  assert.match(stillBlocked.error ?? "", /baguforeignnodecid|allowReplace/);

  cfg = makeCfg(true, false);
  assert.equal((await tick(h, pubKey, 3540000)).stage, "dry-run");
  assert.match(
    await readFile(
      join(root, "publish-shared", "04021", "county", "out", "pr.md"),
      "utf8",
    ),
    /baguforeignnodecid/,
  );

  cfg = makeCfg(false, true);
  assert.equal((await tick(h, pubKey, 3600000)).stage, "published");
  assert.equal(uploads.length, 2);
  assert.match(atlasObj.proposals[0].body, /replaces.*baguforeignnodecid/);
});

test("fences owner/generation/plan mid-flight and on delayed retries, rejects ambiguous concurrent ownership including legacy config, and clears fence-blocked status once resolved", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-fence-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n");

  const { cli, uploads } = fakePublishCli(pinalPlanReport());
  const { atlas, proposals } = fakeAtlas();

  const makeCfg = (opts?: {
    generation?: number;
    legacyConflict?: boolean;
    duplicateShared?: boolean;
  }): Config => {
    const counties: Record<string, unknown> = {
      pinal: {
        enabled: true,
        owner: "studio",
        generation: opts?.generation ?? 1,
        ...pinalCountyCfg(listPath),
      },
    };
    if (opts?.legacyConflict) {
      counties["pinal-legacy"] = {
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
        publish: HOURLY_LIVE,
      };
    }
    if (opts?.duplicateShared) {
      counties["pinal-dup"] = {
        enabled: true,
        owner: "studio",
        ...pinalCountyCfg(listPath, HOURLY_LIVE, { fips: "04021" }),
      };
    }
    return nodeCfg(root, counties);
  };

  let cfg = makeCfg();
  let mutateAfterBuild = false;
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    {
      async afterRun(service, _key, name) {
        if (
          service === "SharedPublisher" &&
          name === "build-snapshot" &&
          mutateAfterBuild
        ) {
          mutateAfterBuild = false;
          cfg = makeCfg({ generation: 2 });
          await writeOwner(
            join(root, "progress", "owners", "pinal.json"),
            "studio",
            2,
          );
        }
      },
    },
    atlas,
    async () => cfg,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");
  await seedValidatedOutput({
    root,
    h,
    runId: "run-1",
    recordKey: "100",
    payload: "zip-100",
  });

  await tick(h, pubKey);
  mutateAfterBuild = true;
  await tick(h, pubKey, 3600000);
  assert.equal(uploads.length, 0);
  assert.equal(proposals.length, 0);

  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
  });
  assert.equal(uploads.length, 0);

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

  cfg = makeCfg({ generation: 1, duplicateShared: true });
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const dupBlocked = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.equal(dupBlocked.stage, "blocked");
  assert.match(dupBlocked.error ?? "", /multiple county entries/i);

  // Fence-originated block clears once config conflict resolves.
  cfg = makeCfg({ generation: 1 });
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const cleared = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "status",
  );
  assert.notEqual(cleared.stage, "blocked");
  assert.equal(cleared.error, undefined);
});

test("preserves pending PR on partial failure, schedules fenced delayed retry, recovers after lost proposal response, and fails on corrupt artifact", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "shared-pub-recover-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, "parcel_id\n100\n200\n");

  const { cli } = fakePublishCli(pinalPlanReport());
  const baseAtlas = fakeAtlas();
  let dropNextProposalResponse = false;
  const droppedPages: { path: string; page: CountyPage }[] = [];
  const atlas: AtlasClient = {
    page: (repo, path) => baseAtlas.atlas.page(repo, path),
    status: (repo, url) => baseAtlas.atlas.status!(repo, url),
    propose: async (p) => {
      if (dropNextProposalResponse) {
        dropNextProposalResponse = false;
        droppedPages.push({
          path: p.path,
          page: JSON.parse(p.content) as CountyPage,
        });
        throw Error("socket hang up after propose");
      }
      return baseAtlas.atlas.propose!(p);
    },
  };

  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    undefined,
    atlas,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");
  await seedValidatedOutput({
    root,
    h,
    runId: "run-1",
    recordKey: "100",
    payload: "zip-100",
  });

  await tick(h, pubKey);
  const pr1 = (await tick(h, pubKey, 3600000)).pending!;
  assert.equal(pr1.pr, "https://github.com/elephant-xyz/atlas/pull/1");

  const w2 = await seedValidatedOutput({
    root,
    h,
    runId: "run-2",
    recordKey: "200",
    recordIndex: 2,
    payload: "zip-200",
  });
  dropNextProposalResponse = true;
  const afterFail = await tick(h, pubKey, 3600000);
  assert.equal(afterFail.stage, "failed");
  assert.equal(afterFail.pending?.pr, pr1.pr);
  assert.equal(afterFail.counts.publishedSlots, 0);
  const delayedRetry = h.sent.find(
    (s) => s.to === "SharedPublisher" && s.delayMs !== undefined,
  );
  assert.ok(delayedRetry);
  const droppedPage = droppedPages.at(-1)!;
  assert.ok(droppedPage);

  baseAtlas.setPrStatus(pr1.pr, "merged");
  baseAtlas.pages.set(droppedPage.path, droppedPage.page);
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

  await writeFile(join(root, w2.archive.location), "CORRUPTED");
  await seedValidatedOutput({
    root,
    h,
    runId: "run-3",
    recordKey: "300",
    recordIndex: 3,
    payload: "zip-300",
  });
  const corruptStatus = await tick(h, pubKey, 3600000);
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

  const { cli } = fakePublishCli({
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
  });
  const { atlas, proposals } = fakeAtlas();
  const duvalCfg = {
    state: "FL",
    hosts: ["roll.duval.example.org", "sales.duval.example.org"],
    dataGroups: ["County"],
    sources: {
      roll: { list: listA, pacing },
      sales: { list: listB, pacing },
    },
    publish: HOURLY_LIVE,
  };
  const { h, runtime } = await setupSharedNode(
    root,
    "duval",
    duvalCfg,
    cli,
    undefined,
    atlas,
  );
  t.after(() => runtime.close());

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
  const handoffPayload = {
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
      inputKind: "assembled" as const,
      assembler: "by_parcel",
      runId: "asm-run-1",
      recordKey: "P-1",
    },
    cliVersion: "2.11.0-test",
  };
  await h.invoke("PublicationHandoff", pubKey, "recordOutput", handoffPayload);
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

  const { h: h2, runtime: r2 } = await setupSharedNode(
    root,
    "duval",
    duvalCfg,
    cli,
    undefined,
    atlas,
  );
  t.after(() => r2.close());
  await h2.invoke("PublicationHandoff", pubKey, "recordOutput", handoffPayload);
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
    const baseCli = fakePublishCli(
      pinalPlanReport(COMMIT_A, ["County", "Tax"]),
    );
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row) => `raw:${row}`);
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
        await writeFile(cliFlag(args, "--output-zip"), `transformed:${tid}`);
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
            ...pinalCountyCfg(
              listPath,
              {
                enabled: true,
                dryRun: false,
                schedule: { cron: "* * * * *", timeZone: "UTC" },
              },
              { dataGroups: ["County", "Tax"] },
            ),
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

    for (const k of ["04021~county", "04021~tax"]) {
      const res = (await fetch(`${ingress}/SharedPublisher/${k}/run`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }).then((r) => r.json())) as SharedPublisherStatus;
      assert.equal(res.stage, "published");
      setPrStatus(res.pending!.pr, "merged");
    }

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

    const pinalPlan = pinalPlanReport(COMMIT_A, [
      "County",
      "Tax",
      "Sales History",
    ]);
    const sacPlan = sacPlanReport();

    const realCli = elephantCli(realCliBinary!);
    const uploads: string[] = [];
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

    const hybridCli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args.includes("--plan"))
        return {
          ok: true,
          report:
            cliFlag(args, "--county").toLowerCase() === "pinal"
              ? pinalPlan
              : sacPlan,
        };
      if (args[0] === "prepare" && args[1] === "fetch")
        return handleFakeFetch(args, (row, src) => `raw:${src}:${row}`);
      if (args[0] === "transform") {
        const tid = cliFlag(args, "--transform");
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
        uploads.push(args[1]);
        await writeFile(
          cliFlag(args, "--output-json"),
          JSON.stringify({ ok: true }),
        );
        return { ok: true, report: { command: "upload", ok: true } };
      }
      return realCli(args, timeout, { ...env, ELEPHANT_OFFLINE: "1" });
    };

    const { atlas, pages, setPrStatus } = fakeAtlas();
    const configPath = join(root, "config.yaml");
    const manualSchedule = {
      enabled: true,
      dryRun: false,
      schedule: { cron: "0 0 1 1 *", timeZone: "UTC" },
    };
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            ...pinalCountyCfg(pinalList, manualSchedule, {
              dataGroups: ["County", "Tax", "Sales History"],
            }),
          },
          sacramento: {
            enabled: true,
            owner: "studio",
            ...sacCountyCfg(sacS1List, sacS5List, manualSchedule),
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

    for (const k of ["04021~county", "04021~tax", "04021~sales_history"]) {
      const res = (await fetch(`${ingress}/SharedPublisher/${k}/run`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      }).then((r) => r.json())) as SharedPublisherStatus;
      assert.equal(res.stage, "published", `${k}: ${res.error}`);
      setPrStatus(res.pending!.pr, "merged");
    }
    assert.deepEqual(
      pages.get("counties/AZ/pinal.json"),
      JSON.parse(
        await readFile(join(publishFixturesDir!, "pinal.json"), "utf8"),
      ),
    );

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
    assert.deepEqual(
      pages.get("counties/CA/sacramento.json"),
      JSON.parse(
        await readFile(join(publishFixturesDir!, "sacramento.json"), "utf8"),
      ),
    );

    const dataCids = async (csvPath: string) =>
      (await readFile(csvPath, "utf8"))
        .trim()
        .split("\n")
        .slice(1)
        .map((line) => line.split(",")[2])
        .sort();
    const actualCsv = await dataCids(
      join(
        root,
        "publish-shared",
        "06067",
        "property_improvement",
        "out",
        "hash.csv",
      ),
    );
    assert.equal(actualCsv.length, 2);
    assert.deepEqual(
      actualCsv,
      await dataCids(join(publishFixturesDir!, "permits.csv")),
    );
    assert.equal(uploads.length, 8);
  },
);
