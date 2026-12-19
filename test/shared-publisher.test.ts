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
import { test, type TestContext } from "node:test";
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

function sacPlanReport() {
  return {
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
  assembler?: string;
  runId: string;
  recordKey: string;
  recordIndex?: number;
  payload: string;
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
  const inputArchiveId = params.assembler
    ? assembledArchiveKey({
        fips: county.fips,
        configCommit,
        datasetId,
        runId: params.runId,
        recordKey: params.recordKey,
      })
    : sourceArchiveKey({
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
      owner: "studio",
      generation: params.generation ?? 1,
      archive: committed.archive,
      producer: {
        datasetId,
        transformId,
        scriptPath: `states/${county.state}/${county.scriptCounty}/transforms/${transformId}/handler.js`,
        scriptSha256: sha256(`script:${transformId}`),
      },
      lineage: params.assembler
        ? {
            inputArchiveId,
            inputKind: "assembled",
            assembler: params.assembler,
            runId: params.runId,
            recordKey: params.recordKey,
          }
        : {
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

async function tmpRoot(t: TestContext, tag: string, csv = "parcel_id\n100\n") {
  const root = await mkdtemp(join(tmpdir(), `shared-pub-${tag}-`));
  t.after(() => rm(root, { recursive: true, force: true }));
  const listPath = join(root, "ids.csv");
  await writeFile(listPath, csv);
  return { root, listPath };
}

const readCar = (root: string, fips: string, gKey: string, county = "pinal") =>
  readFile(
    join(root, "publish-shared", fips, gKey, "out", `${county}-${gKey}.car`),
    "utf8",
  );

const statusOf = (h: ReturnType<typeof createRuntimeHarness>, pubKey: string) =>
  h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "status");

const pinalPage = (gKey: string, cid: string): CountyPage => ({
  county: "pinal",
  state: "AZ",
  fips: "04021",
  groups: {
    [gKey]: { cid, schema: "bafkschema" + gKey, tables: "bafktables" + cid },
  },
});

const post = <T = unknown>(ingress: string, path: string, body?: unknown) =>
  fetch(`${ingress}/${path}`, {
    method: "POST",
    ...(body !== undefined
      ? {
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body),
        }
      : {}),
  }).then((r) => (r.ok ? (r.json() as Promise<T>) : null));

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
  return statusOf(h, pubKey);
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
  const { root, listPath } = await tmpRoot(t, "basic", "parcel_id\n100-01\n");

  const { cli, uploads } = fakePublishCli(
    pinalPlanReport(COMMIT_A, ["Sales History"]),
  );
  const atlasObj = fakeAtlas();
  const cfgWith = (dryRun: boolean) =>
    nodeCfg(root, {
      "pinal-custom-slug": {
        enabled: true,
        owner: "studio",
        ...pinalCountyCfg(
          listPath,
          { ...HOURLY_LIVE, dryRun },
          { fips: "04021", dataGroups: ["Sales History"] },
        ),
      },
    });
  let cfg = cfgWith(true);
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal-custom-slug",
    cfg.counties["pinal-custom-slug"],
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

  cfg = cfgWith(false);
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
  const { root, listPath } = await tmpRoot(t, "adopt", "parcel_id\n100-01\n");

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
  atlasObj.pages.set(
    "counties/AZ/pinal.json",
    pinalPage("county", "bagulegacycid0001"),
  );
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
  atlasObj.pages.set(
    "counties/AZ/pinal.json",
    pinalPage("county", "bagulegacycid0002"),
  );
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
  const carText = await readCar(root, "04021", "county");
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
    const { root, listPath } = await tmpRoot(
      t,
      "adopt-bad",
      "parcel_id\n100-01\n",
    );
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
  const { root, listPath } = await tmpRoot(t, "3grp", "parcel_id\n01234560A\n");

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
  atlasObj.pages.set(
    "counties/AZ/pinal.json",
    pinalPage("mortgage", "baguexistingmortgage"),
  );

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

  const st: Record<string, SharedPublisherStatus> = {};
  for (const key of ["04021~county", "04021~tax", "04021~sales_history"]) {
    await h.invoke("SharedPublisher", key, "nudge", byKey.get(key));
    st[key] = await statusOf(h, key);
    if (st[key].pending) atlasObj.setPrStatus(st[key].pending.pr, "merged");
  }
  assert.equal(st["04021~county"].stage, "published");
  assert.equal(st["04021~tax"].stage, "failed");
  assert.match(st["04021~tax"].error ?? "", /simulated tax hash failure/);
  assert.equal(st["04021~sales_history"].stage, "published");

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
  const carText = await readCar(
    root,
    "06067",
    "property_improvement",
    "sacramento",
  );
  assert.equal(carText.trim().split("\n").length, 2);
  assert.ok(carText.includes(sha256("permit-BP-Alpha")));
  assert.ok(carText.includes(sha256("permit-BP-Beta")));
  assert.ok(!carText.includes(sha256("permit-UNPLANNED")));
});

test("ingests in bounded pages with frozen high-water mark, preserves dryRun across continuation and failed-retry turns, picks up later arrivals, and does not scan on idle nudges", async (t) => {
  const { root, listPath } = await tmpRoot(t, "pages", "parcel_id\n1\n");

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
  const dryRecovered = await statusOf(h, pubKey);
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
  const { root, listPath } = await tmpRoot(t, "repin", "parcel_id\n100\n200\n");

  let activePlanReport = pinalPlanReport(COMMIT_A);
  const baseCli = fakePublishCli(activePlanReport);
  const cli: Cli = async (args, timeout, env) =>
    args[0] === "prepare" && args.includes("--plan")
      ? { ok: true, report: activePlanReport }
      : baseCli.cli(args, timeout, env);
  const atlasObj = fakeAtlas();

  const cfgAt = (generation: number) =>
    nodeCfg(root, {
      pinal: {
        enabled: true,
        owner: "studio",
        generation,
        ...pinalCountyCfg(listPath),
      },
    });
  let cfg = cfgAt(1);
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
  const carV2 = await readCar(root, "04021", "county");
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
  cfg = cfgAt(2);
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
  const carB = await readCar(root, "04021", "county");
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
  cfg = cfgAt(3);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 3);
  const rolledBack = await tick(h, pubKey, 3600000);
  assert.equal(rolledBack.stage, "published");
  const carRollback = await readCar(root, "04021", "county");
  assert.ok(carRollback.includes(sha256("parcel-100-LATE-OLD-PIN")));
  assert.ok(carRollback.includes(sha256("parcel-200-v1")));
});

test("preserves unsuperseded open pending and published records across repins while honoring closed/merged PR semantics", async (t) => {
  const { root, listPath } = await tmpRoot(
    t,
    "repin-open-pr",
    "parcel_id\n100\n200\n",
  );

  let activePlanReport = pinalPlanReport(COMMIT_A);
  const baseCli = fakePublishCli(activePlanReport);
  const cli: Cli = async (args, timeout, env) =>
    args[0] === "prepare" && args.includes("--plan")
      ? { ok: true, report: activePlanReport }
      : baseCli.cli(args, timeout, env);
  const atlasObj = fakeAtlas();

  const cfgAt = (generation: number) =>
    nodeCfg(root, {
      pinal: {
        enabled: true,
        owner: "studio",
        generation,
        ...pinalCountyCfg(listPath),
      },
    });
  let cfg = cfgAt(1);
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
  const pr1Status = await tick(h, pubKey, 3600000);
  assert.equal(pr1Status.stage, "published");
  assert.equal(pr1Status.pending?.slotCount, 2);
  assert.equal(atlasObj.proposals.length, 1);

  // Repin A -> B while PR #1 is STILL OPEN.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  activePlanReport = pinalPlanReport(COMMIT_B);
  cfg = cfgAt(2);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 2);

  // Before B produces anything (or while B records are missing/failing), open PR #1 stays unchanged.
  const idleRepin = await tick(h, pubKey, 3600000);
  assert.equal(idleRepin.stage, "unchanged");
  assert.equal(idleRepin.pending?.pr, pr1Status.pending!.pr);
  assert.equal(atlasObj.proposals.length, 1);

  // B replaces only slot 100; slot 200 has no output on B; late old-pin A output also arrives.
  const wB1 = await seedValidatedOutput({
    root,
    h,
    configCommit: COMMIT_B,
    runId: "run-b1",
    recordKey: "100",
    payload: "parcel-100-v2-commitB",
    generation: 2,
  });
  await seedValidatedOutput({
    root,
    h,
    runId: "run-a-late",
    recordKey: "100",
    payload: "parcel-100-LATE-OLD-PIN",
  });

  const updated = await tick(h, pubKey, 3600000);
  assert.equal(updated.stage, "published");
  assert.equal(updated.pending?.pr, pr1Status.pending!.pr);
  assert.equal(updated.pending?.slotCount, 2);
  assert.equal(atlasObj.proposals.length, 2);

  const carB = await readCar(root, "04021", "county");
  assert.ok(carB.includes(sha256("parcel-100-v2-commitB")));
  assert.ok(carB.includes(sha256("parcel-200-v1")));
  assert.ok(!carB.includes(sha256("parcel-100-v1")));
  assert.ok(!carB.includes(sha256("parcel-100-LATE-OLD-PIN")));

  const retainedOpen = await h.invoke<{
    items: { workId: string; states: string[] }[];
  }>("SharedPublisher", pubKey, "listRetainedWorks");
  const openMap = new Map(retainedOpen.items.map((i) => [i.workId, i.states]));
  assert.deepEqual(openMap.get(wA2.workId), ["pending"]);
  assert.deepEqual(openMap.get(wB1.workId), ["pending", "staged"]);
  assert.equal(openMap.has(wA1.workId), false);

  // If open PR #1 is closed (rejected, never merged), unmerged old-pin wA2 is NOT carried into PR #2.
  atlasObj.setPrStatus(pr1Status.pending!.pr, "closed");
  const afterClose = await tick(h, pubKey, 3600000);
  assert.equal(afterClose.stage, "published");
  assert.notEqual(afterClose.pending?.pr, pr1Status.pending!.pr);
  assert.equal(afterClose.pending?.slotCount, 1);
  const carAfterClose = await readCar(root, "04021", "county");
  assert.ok(carAfterClose.includes(sha256("parcel-100-v2-commitB")));
  assert.ok(!carAfterClose.includes(sha256("parcel-200-v1")));
});

test("blocks foreign CID across idle ticks unless allowReplace is set, while allowing dry-run preview", async (t) => {
  const { root, listPath } = await tmpRoot(t, "foreign");

  const { cli, uploads } = fakePublishCli(pinalPlanReport());
  const atlasObj = fakeAtlas();
  atlasObj.pages.set(
    "counties/AZ/pinal.json",
    pinalPage("county", "baguforeignnodecid"),
  );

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

test("fences publish.allowReplace revocation before each upload and before Atlas proposal", async (t) => {
  for (const revokeAt of ["hash", "first-upload", "pre-propose"] as const) {
    const { root, listPath } = await tmpRoot(t, `revoke-${revokeAt}`);
    const baseCli = fakePublishCli(pinalPlanReport());
    const atlasObj = fakeAtlas();
    atlasObj.pages.set(
      "counties/AZ/pinal.json",
      pinalPage("county", "baguforeignnodecid"),
    );

    let allowReplace = true;
    const load = async () =>
      nodeCfg(root, {
        pinal: {
          enabled: true,
          owner: "studio",
          ...pinalCountyCfg(listPath, { ...HOURLY_LIVE, allowReplace }),
        },
      });
    const cli: Cli = async (args, timeout, env) => {
      if (revokeAt === "hash" && args[0] === "hash") allowReplace = false;
      const res = await baseCli.cli(args, timeout, env);
      if (
        revokeAt === "first-upload" &&
        args[0] === "upload" &&
        baseCli.uploads.length === 1
      )
        allowReplace = false;
      if (
        revokeAt === "pre-propose" &&
        args[0] === "upload" &&
        baseCli.uploads.length === 2
      )
        allowReplace = false;
      return res;
    };

    const { h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalCountyCfg(listPath),
      cli,
      undefined,
      atlasObj.atlas,
      load,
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
    const result = await tick(h, pubKey, 3600000);
    assert.equal(allowReplace, false, revokeAt);
    assert.equal(result.stage, "blocked", revokeAt);
    assert.match(
      result.error ?? "",
      /baguforeignnodecid|allowReplace/,
      revokeAt,
    );
    assert.equal(atlasObj.proposals.length, 0, revokeAt);
    const expectedUploads =
      revokeAt === "hash" ? 0 : revokeAt === "first-upload" ? 1 : 2;
    assert.equal(baseCli.uploads.length, expectedUploads, revokeAt);
  }
});

test("fences owner/generation/plan mid-flight and on delayed retries, rejects ambiguous concurrent ownership including legacy config, and clears fence-blocked status once resolved", async (t) => {
  const { root, listPath } = await tmpRoot(t, "fence");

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
  const legacyBlocked = await statusOf(h, pubKey);
  assert.equal(legacyBlocked.stage, "blocked");
  assert.match(legacyBlocked.error ?? "", /legacy.*pinal-legacy/i);

  cfg = makeCfg({ generation: 1, duplicateShared: true });
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const dupBlocked = await statusOf(h, pubKey);
  assert.equal(dupBlocked.stage, "blocked");
  assert.match(dupBlocked.error ?? "", /multiple county entries/i);

  // Fence-originated block clears once config conflict resolves.
  cfg = makeCfg({ generation: 1 });
  await h.invoke("SharedPublisher", pubKey, "nudge", {});
  const cleared = await statusOf(h, pubKey);
  assert.notEqual(cleared.stage, "blocked");
  assert.equal(cleared.error, undefined);
});

test("preserves pending PR on partial failure, schedules fenced delayed retry, recovers after lost proposal response, and fails on corrupt artifact", async (t) => {
  const { root, listPath } = await tmpRoot(
    t,
    "recover",
    "parcel_id\n100\n200\n",
  );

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
  const recovered = await statusOf(h, pubKey);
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

test("reconciles lost proposal updates across repins, handles concurrent merge/close during propose, and never wrongly acknowledges mismatched merged PRs", async (t) => {
  // Part 1: Lost proposal update response -> PR merges with updated CID -> repin A->B preserves slot 200.
  {
    const { root, listPath } = await tmpRoot(
      t,
      "lost-upd-repin",
      "parcel_id\n100\n200\n",
    );
    let activePlanReport = pinalPlanReport(COMMIT_A);
    const baseCli = fakePublishCli(activePlanReport);
    const cli: Cli = async (args, timeout, env) =>
      args[0] === "prepare" && args.includes("--plan")
        ? { ok: true, report: activePlanReport }
        : baseCli.cli(args, timeout, env);
    const baseAtlas = fakeAtlas();
    let dropNext = false;
    let droppedPage: { path: string; page: CountyPage } | undefined;
    const atlas: AtlasClient = {
      page: (repo, path) => baseAtlas.atlas.page(repo, path),
      status: (repo, url) => baseAtlas.atlas.status!(repo, url),
      propose: async (p) => {
        if (dropNext) {
          dropNext = false;
          droppedPage = {
            path: p.path,
            page: JSON.parse(p.content) as CountyPage,
          };
          throw Error("lost response after pushing update");
        }
        return baseAtlas.atlas.propose!(p);
      },
    };
    const cfgAt = (generation: number) =>
      nodeCfg(root, {
        pinal: {
          enabled: true,
          owner: "studio",
          generation,
          ...pinalCountyCfg(listPath),
        },
      });
    let cfg = cfgAt(1);
    const { h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalCountyCfg(listPath),
      cli,
      undefined,
      atlas,
      async () => cfg,
    );
    t.after(() => runtime.close());
    const pubKey = sharedPublisherKey("04021", "County");

    await seedValidatedOutput({
      root,
      h,
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await tick(h, pubKey);
    const pr1 = (await tick(h, pubKey, 3600000)).pending!;

    await seedValidatedOutput({
      root,
      h,
      runId: "run-a2",
      recordKey: "200",
      recordIndex: 2,
      payload: "parcel-200-a",
    });
    dropNext = true;
    const failedUpdate = await tick(h, pubKey, 3600000);
    assert.equal(failedUpdate.stage, "failed");
    assert.equal(failedUpdate.pending?.cid, pr1.cid);
    assert.ok(droppedPage);

    // PR #1 merges with the lost update (containing both 100 and 200), AND operator repins A->B.
    baseAtlas.setPrStatus(pr1.pr, "merged");
    baseAtlas.pages.set(droppedPage.path, droppedPage.page);
    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
      h,
      configCommit: COMMIT_B,
      runId: "run-b1",
      recordKey: "100",
      payload: "parcel-100-b",
      generation: 2,
    });

    const repinned = await tick(h, pubKey, 3600000);
    assert.equal(repinned.stage, "published");
    assert.equal(repinned.counts.publishedSlots, 2);
    assert.equal(repinned.last?.cid, droppedPage.page.groups.county.cid);
    assert.equal(repinned.pending?.slotCount, 2);
    const car = await readCar(root, "04021", "county");
    assert.ok(car.includes(sha256("parcel-100-b")));
    assert.ok(car.includes(sha256("parcel-200-a")));
  }

  // Part 2: Concurrent merge of PR #1 during propose-pr returning PR #2 preserves PR #1's published slots even if PR #2 is closed.
  {
    const { root, listPath } = await tmpRoot(
      t,
      "concurrent-merge",
      "parcel_id\n100\n200\n",
    );
    let activePlanReport = pinalPlanReport(COMMIT_A);
    const baseCli = fakePublishCli(activePlanReport);
    const cli: Cli = async (args, timeout, env) =>
      args[0] === "prepare" && args.includes("--plan")
        ? { ok: true, report: activePlanReport }
        : baseCli.cli(args, timeout, env);
    const baseAtlas = fakeAtlas();
    let mergePr1OnPropose: string | null = null;
    const atlas: AtlasClient = {
      page: (repo, path) => baseAtlas.atlas.page(repo, path),
      status: (repo, url) => baseAtlas.atlas.status!(repo, url),
      propose: async (p) => {
        if (mergePr1OnPropose) {
          baseAtlas.setPrStatus(mergePr1OnPropose, "merged");
          mergePr1OnPropose = null;
        }
        return baseAtlas.atlas.propose!(p);
      },
    };
    const cfgAt = (generation: number) =>
      nodeCfg(root, {
        pinal: {
          enabled: true,
          owner: "studio",
          generation,
          ...pinalCountyCfg(listPath),
        },
      });
    let cfg = cfgAt(1);
    const { h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalCountyCfg(listPath),
      cli,
      undefined,
      atlas,
      async () => cfg,
    );
    t.after(() => runtime.close());
    const pubKey = sharedPublisherKey("04021", "County");

    await seedValidatedOutput({
      root,
      h,
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await seedValidatedOutput({
      root,
      h,
      runId: "run-a1",
      recordKey: "200",
      recordIndex: 2,
      payload: "parcel-200-a",
    });
    await tick(h, pubKey);
    const pr1 = (await tick(h, pubKey, 3600000)).pending!;

    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
      h,
      configCommit: COMMIT_B,
      runId: "run-b1",
      recordKey: "100",
      payload: "parcel-100-b",
      generation: 2,
    });

    // PR #1 merges right as atlas.propose runs, so atlas.propose creates PR #2!
    mergePr1OnPropose = pr1.pr;
    const pr2Status = await tick(h, pubKey, 3600000);
    assert.equal(pr2Status.stage, "published");
    assert.notEqual(pr2Status.pending?.pr, pr1.pr);
    assert.equal(pr2Status.last?.pr, pr1.pr);
    assert.equal(pr2Status.last?.cid, pr1.cid);
    assert.equal(pr2Status.counts.publishedSlots, 2);

    // Now close PR #2 -> PR #1's merged record 200 MUST still be published and retained in PR #3!
    baseAtlas.setPrStatus(pr2Status.pending!.pr, "closed");
    const pr3Status = await tick(h, pubKey, 3600000);
    assert.equal(pr3Status.stage, "published");
    assert.equal(pr3Status.counts.publishedSlots, 2);
    assert.equal(pr3Status.pending?.slotCount, 2);
    const car3 = await readCar(root, "04021", "county");
    assert.ok(car3.includes(sha256("parcel-100-b")));
    assert.ok(car3.includes(sha256("parcel-200-a")));
  }

  // Part 3: Merged PR whose Atlas page has not propagated or has a foreign CID is NOT wrongly acknowledged.
  {
    const { root, listPath } = await tmpRoot(
      t,
      "merged-mismatch",
      "parcel_id\n100\n",
    );
    const { cli } = fakePublishCli(pinalPlanReport());
    const baseAtlas = fakeAtlas();
    let overridePage: CountyPage | null | undefined = undefined;
    const atlas: AtlasClient = {
      page: async (repo, path) =>
        overridePage !== undefined
          ? structuredClone(overridePage)
          : baseAtlas.atlas.page(repo, path),
      status: (repo, url) => baseAtlas.atlas.status!(repo, url),
      propose: (p) => baseAtlas.atlas.propose!(p),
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
      payload: "parcel-100",
    });
    await tick(h, pubKey);
    const pr1 = (await tick(h, pubKey, 3600000)).pending!;

    // PR #1 reports merged, but Atlas page is still null (stale CDN lag).
    baseAtlas.setPrStatus(pr1.pr, "merged");
    overridePage = null;
    const lagging = await tick(h, pubKey, 3600000);
    assert.equal(lagging.stage, "failed");
    assert.equal(lagging.pending?.pr, pr1.pr);
    assert.equal(lagging.counts.publishedSlots, 0);

    // Atlas page shows a foreign CID instead of PR #1's CID -> clear pending WITHOUT acknowledging, block on foreign CID.
    overridePage = pinalPage("county", "baguforeignoverride");
    const foreign = await tick(h, pubKey, 3600000);
    assert.equal(foreign.stage, "blocked");
    assert.equal(foreign.pending, undefined);
    assert.equal(foreign.counts.publishedSlots, 0);
    assert.equal(foreign.last, undefined);
    assert.match(foreign.error ?? "", /baguforeignoverride|allowReplace/);
  }

  // Part 4: Concurrent close of PR #1 during upload (before propose) reconciles cleanly and drops closed-PR-only old-pin records on rebuild.
  {
    const { root, listPath } = await tmpRoot(
      t,
      "concurrent-close",
      "parcel_id\n100\n200\n",
    );
    let activePlanReport = pinalPlanReport(COMMIT_A);
    const baseCli = fakePublishCli(activePlanReport);
    const baseAtlas = fakeAtlas();
    let closePrOnUpload: string | null = null;
    const cli: Cli = async (args, timeout, env) => {
      if (args[0] === "prepare" && args.includes("--plan"))
        return { ok: true, report: activePlanReport };
      const res = await baseCli.cli(args, timeout, env);
      if (args[0] === "upload" && closePrOnUpload) {
        baseAtlas.setPrStatus(closePrOnUpload, "closed");
        closePrOnUpload = null;
      }
      return res;
    };
    const cfgAt = (generation: number) =>
      nodeCfg(root, {
        pinal: {
          enabled: true,
          owner: "studio",
          generation,
          ...pinalCountyCfg(listPath),
        },
      });
    let cfg = cfgAt(1);
    const { h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalCountyCfg(listPath),
      cli,
      undefined,
      baseAtlas.atlas,
      async () => cfg,
    );
    t.after(() => runtime.close());
    const pubKey = sharedPublisherKey("04021", "County");

    await seedValidatedOutput({
      root,
      h,
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await seedValidatedOutput({
      root,
      h,
      runId: "run-a1",
      recordKey: "200",
      recordIndex: 2,
      payload: "parcel-200-a",
    });
    await tick(h, pubKey);
    const pr1 = (await tick(h, pubKey, 3600000)).pending!;

    await h.invoke("HarvestFleet", "studio", "sourceDone", {
      name: "pinal",
      sourceId: "assessor",
      again: false,
    });
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
      h,
      configCommit: COMMIT_B,
      runId: "run-b1",
      recordKey: "100",
      payload: "parcel-100-b",
      generation: 2,
    });

    closePrOnUpload = pr1.pr;
    const proposalsBefore = baseAtlas.proposals.length;
    const afterCloseDetect = await tick(h, pubKey, 3600000);
    assert.equal(afterCloseDetect.pending, undefined);
    assert.equal(afterCloseDetect.last, undefined);
    assert.equal(afterCloseDetect.counts.publishedSlots, 0);
    assert.equal(baseAtlas.proposals.length, proposalsBefore);

    // Follow-up pass (triggered via again) rebuilds cleanly with only B's staged record 100.
    const rebuilt = await tick(h, pubKey);
    assert.equal(rebuilt.stage, "published");
    assert.equal(rebuilt.pending?.slotCount, 1);
    assert.equal(rebuilt.counts.publishedSlots, 0);
    const car = await readCar(root, "04021", "county");
    assert.ok(car.includes(sha256("parcel-100-b")));
    assert.ok(!car.includes(sha256("parcel-200-a")));
  }
});

test("blocks instead of resetting when catalog is missing, truncated, or corrupted after prior Restate progress", async (t) => {
  for (const fault of ["deleted", "truncated", "corrupted"] as const) {
    const { root, listPath } = await tmpRoot(t, `cat-${fault}`);
    const { cli } = fakePublishCli(pinalPlanReport());
    const atlasObj = fakeAtlas();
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
    await seedValidatedOutput({
      root,
      h,
      runId: "run-1",
      recordKey: "100",
      payload: "parcel-100",
    });
    await tick(h, pubKey);
    const published = await tick(h, pubKey, 3600000);
    assert.equal(published.stage, "published", fault);

    const workDir = join(root, "publish-shared", "04021", "county");
    const dbPath = join(workDir, "catalog.sqlite");
    assert.equal(
      await stat(join(workDir, "catalog.json")).catch(() => null),
      null,
      fault,
    );
    assert.ok((await stat(dbPath)).isFile(), fault);

    if (fault === "deleted") {
      await rm(dbPath, { force: true });
      await rm(dbPath + "-wal", { force: true });
      await rm(dbPath + "-shm", { force: true });
    } else if (fault === "truncated") {
      await rm(dbPath + "-wal", { force: true });
      await rm(dbPath + "-shm", { force: true });
      await writeFile(dbPath, "");
    } else {
      await rm(dbPath + "-wal", { force: true });
      await rm(dbPath + "-shm", { force: true });
      await writeFile(dbPath, "not-a-valid-sqlite-database");
    }

    await assert.rejects(
      () => h.invoke("SharedPublisher", pubKey, "listRetainedWorks"),
      /missing|truncated|corrupt/i,
      fault,
    );

    const blocked = await tick(h, pubKey, 3600000);
    assert.equal(blocked.stage, "blocked", fault);
    assert.match(blocked.error ?? "", /missing|truncated|corrupt/i, fault);
    assert.equal(atlasObj.proposals.length, 1, fault);
  }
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

  const duval: CanonicalCounty = {
    state: "FL",
    county: "duval",
    scriptCounty: "duval",
    fips: "12031",
  };
  const seedDuval = (harness: ReturnType<typeof createRuntimeHarness>) =>
    seedValidatedOutput({
      root,
      h: harness,
      county: duval,
      datasetId: "dossier",
      assembler: "by_parcel",
      runId: "asm-run-1",
      recordKey: "P-1",
      payload: "assembled-property-P-1",
    });
  const pubKey = sharedPublisherKey("12031", "County");
  await seedDuval(h);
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
  await seedDuval(h2);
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
      const cStatus = await post<{ slotCount: number }>(
        ingress,
        "PublicationHandoff/04021~county/status",
      );
      const tStatus = await post<{ slotCount: number }>(
        ingress,
        "PublicationHandoff/04021~tax/status",
      );
      if (cStatus?.slotCount === 1 && tStatus?.slotCount === 1) break;
      await wait(150);
    }

    for (const k of ["04021~county", "04021~tax"]) {
      const res = (await post<SharedPublisherStatus>(
        ingress,
        `SharedPublisher/${k}/run`,
        {},
      ))!;
      assert.equal(res.stage, "published");
      setPrStatus(res.pending!.pr, "merged");
    }

    const finalPage = pages.get("counties/AZ/pinal.json")!;
    assert.ok(finalPage.groups.county?.cid);
    assert.ok(finalPage.groups.tax?.cid);
    assert.equal(proposals.length, 2);

    const retained = (await post<{ total: number }>(
      ingress,
      "SharedPublisher/04021~county/listRetainedWorks",
      {},
    ))!;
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
    const smokePlans = [pinalPlan, sacPlan];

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
        const ownerPlan = smokePlans.find((p) => tid in p.transforms);
        assert.ok(ownerPlan, "unexpected transform " + tid);
        const dataset =
          ownerPlan.transforms[tid as keyof typeof ownerPlan.transforms]
            .dataset;
        const dataGroup = Object.entries(ownerPlan.publications).find(([, t]) =>
          t.includes(tid),
        )![0];
        await copyFile(
          join(publishFixturesDir!, `${tid}.zip`),
          cliFlag(args, "--output-zip"),
        );
        return fakeTransformReport({
          transform: tid,
          dataset,
          dataGroup,
          state: ownerPlan.input.state,
          county: ownerPlan.input.county,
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
        const st = await post<{ slotCount: number }>(
          ingress,
          `PublicationHandoff/${k}/status`,
        );
        if (!st || st.slotCount < count) ready = false;
      }
      if (ready) break;
      await wait(150);
    }

    for (const k of ["04021~county", "04021~tax", "04021~sales_history"]) {
      const res = (await post<SharedPublisherStatus>(
        ingress,
        `SharedPublisher/${k}/run`,
        {},
      ))!;
      assert.equal(res.stage, "published", `${k}: ${res.error}`);
      setPrStatus(res.pending!.pr, "merged");
    }
    assert.deepEqual(
      pages.get("counties/AZ/pinal.json"),
      JSON.parse(
        await readFile(join(publishFixturesDir!, "pinal.json"), "utf8"),
      ),
    );

    const sacRes = (await post<SharedPublisherStatus>(
      ingress,
      "SharedPublisher/06067~property_improvement/run",
      {},
    ))!;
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
