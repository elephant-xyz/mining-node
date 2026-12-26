import assert from "node:assert/strict";
import {
  copyFile,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  stat,
  truncate,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import { Worker } from "node:worker_threads";
import { readConfig, type Config } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { county, publications } from "../src/county-schema.ts";
import { type CanonicalCounty } from "../src/input-state.ts";
import { start } from "../src/main.ts";
import { services } from "../src/services.ts";
import {
  elephantCli,
  groupKey,
  lock,
  lockOwnerAlive,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "../src/mortgage-publish.ts";
import {
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import { SharedPublisherCatalog } from "../src/shared-publisher-catalog.ts";
import {
  moveRowsNext,
  addUnplanned,
  cliFlag,
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  fakeAtlas,
  fakePublishCli,
  fakeTransformReport,
  handleFakeFetch,
  HOURLY_LIVE,
  markMigrated,
  openGate,
  type ServiceDef,
  PINAL,
  pacing,
  pinalCountyCfg,
  pinalPlanReport,
  seedValidatedOutput,
  setupSharedNode,
  sha256,
  startRestate,
  watchSyncs,
  writeOwner,
  type HarnessHooks,
} from "./shared-input-harness.ts";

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
  // The page can have changed meanwhile, and nothing new would propose again.
  const [{ cid, mayReplaceForeign, ...refreshed }, ...rest] =
    atlasObj.refreshed;
  assert.deepEqual(refreshed, {
    repo: "elephant-xyz/atlas",
    url: "https://github.com/elephant-xyz/atlas/pull/1",
    path: "counties/AZ/pinal.json",
    group: "sales_history",
    mayAdd: "yes",
  });
  assert.ok(atlasObj.proposals[0].content.includes(String(cid)));
  assert.match(String(mayReplaceForeign), /replaceGroups does not name/);
  assert.equal(rest.length, 0);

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

test("an adopted record is left out once its named newer version is published, and only then", async (t) => {
  const { root, run, add, setPrStatus } = await pinalPublisher(t, "old", []);
  const legacyDir = join(root, "publish-runs", "pinal", "county", "validated");
  await mkdir(legacyDir, { recursive: true });
  for (const name of ["old-1", "old-2", "old-3"])
    await writeFile(join(legacyDir, name + ".zip"), name);
  const first = await add("1");
  const work = join(root, "publish-shared", "04021", "county");
  const publish = async () => {
    const { stage, error, pending } = await run();
    assert.equal(stage, "published", error);
    setPrStatus(pending!.pr, "merged");
    const car = await readCar(root, "04021", "county");
    const kept = ["old-1", "old-2", "old-3", "parcel-1", "parcel-2"].filter(
      (payload) => car.includes(sha256(payload)),
    );
    assert.equal(pending!.slotCount, kept.length);
    return kept;
  };
  const name = (newer: Record<string, string>) =>
    writeFile(join(work, "replaced-legacy.json"), JSON.stringify(newer));

  await mkdir(work, { recursive: true });
  await name({ "old-1.zip": first.slotId, "old-2.zip": "o-rejected" });
  assert.deepEqual(await publish(), ["old-1", "old-2", "old-3", "parcel-1"]);
  // Nothing new arrived, but the newer version is on Atlas now.
  assert.deepEqual(await publish(), ["old-2", "old-3", "parcel-1"]);

  const second = await add("2");
  assert.deepEqual(await publish(), ["old-2", "old-3", "parcel-1", "parcel-2"]);
  const all = {
    "old-1.zip": first.slotId,
    "old-2.zip": second.slotId,
    "old-3.zip": second.slotId,
  };
  await name(all);
  assert.deepEqual(await publish(), ["parcel-1", "parcel-2"]);
  assert.equal((await run()).pending, undefined);
  // If the group gets an identity, no old version is merged as a new one.
  const catalog = (await SharedPublisherCatalog.open(work))!;
  assert.equal(await catalog.changedInputs(), 0);
  await catalog.close();
  // A mistake can be corrected: the old ZIPs are still there.
  await name({ ...all, "old-3.zip": "o-rejected" });
  assert.deepEqual(await publish(), ["old-3", "parcel-1", "parcel-2"]);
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
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    {
      beforeInvoke(service) {
        assert.notEqual(service, "PublicationHandoff");
      },
    },
    atlasObj.atlas,
  );
  t.after(() => runtime.close());
  const pubKey = sharedPublisherKey("04021", "County");

  const seed = (i: number) =>
    seedValidatedOutput({
      root,
      runId: "run-1",
      recordKey: `parcel-${i}`,
      recordIndex: i,
      payload: `zip-${i}`,
    });
  // More outputs than one turn takes. All but five belong to a transform that
  // is no longer planned, so they need no ZIP.
  for (const i of [1, 2, 3]) await seed(i);
  addUnplanned(root, await seed(4));
  await seed(5);

  // Idle arm + idle nudge read no outputs.
  await tick(h, pubKey);
  assert.equal((await tick(h, pubKey, 300000)).pinCursor, 0);

  // A manual dry run that needs a second turn must stay a dry run there and in the delayed retry after a build failure.
  h.sent.length = 0;
  const dryTurn1 = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    { dryRun: true },
  );
  assert.equal(dryTurn1.stage, "ingesting");
  assert.equal(dryTurn1.pinCursor, 100_000);
  await h.invoke(
    "HarvestFleet",
    "studio",
    "sharedPublishDone",
    h.sent.find((s) => s.method === "sharedPublishDone")!.input,
  );

  const checks = t.mock.method(SharedPublisherCatalog.prototype, "checkTaken");
  // Two more arrive before the second turn, which still stops at 100,005.
  await seed(6);
  await seed(7);

  const dryFailed = await tick(h, pubKey);
  // It goes on where the first one stopped, so nothing can be lost.
  assert.equal(checks.mock.callCount(), 0);
  assert.equal(dryFailed.stage, "failed");
  assert.equal(dryFailed.pinCursor, 100_005);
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
  assert.equal(dryRecovered.pinCursor, 100_007);
  assert.equal(checks.mock.callCount(), 1);
  assert.equal(baseCli.uploads.length, 0);
  assert.equal(atlasObj.proposals.length, 0);

  // The next scheduled pass publishes the planned outputs.
  const live = await tick(h, pubKey, 3300000);
  assert.equal(live.stage, "published");
  assert.equal(atlasObj.proposals.length, 1);
  assert.match(atlasObj.proposals[0].title, /7 records/);
});

/** A node whose County group has the given outputs waiting. */
async function pinalPublisher(
  t: TestContext,
  tag: string,
  recordKeys: string[],
  hooks?: HarnessHooks,
  migrated = true,
) {
  const { root, listPath } = await tmpRoot(t, tag);
  const { cli } = fakePublishCli(pinalPlanReport());
  const { atlas, proposals, setPrStatus } = fakeAtlas();
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath),
    cli,
    hooks,
    atlas,
  );
  t.after(() => runtime.close());
  for (const [i, recordKey] of recordKeys.entries())
    await seedValidatedOutput({
      root,
      runId: "run-1",
      recordKey,
      recordIndex: i + 1,
      payload: `parcel-${recordKey}`,
    });
  const pubKey = sharedPublisherKey("04021", "County");
  if (!migrated) await rm(join(root, "counties"), { recursive: true });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const run = () =>
    h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "run", null);
  const add = (recordKey: string, transformId?: string) =>
    seedValidatedOutput({
      root,
      runId: "run-2",
      recordKey,
      recordIndex: Number(recordKey),
      transformId,
      payload: `parcel-${recordKey}`,
    });
  return { root, h, pubKey, proposals, setPrStatus, run, add };
}

test("leaves a county alone until its old progress has been moved", async (t) => {
  const { root, h, pubKey, proposals, run } = await pinalPublisher(
    t,
    "unmigrated",
    [],
    undefined,
    false,
  );

  assert.equal((await run()).stage, "idle");
  const nudge = h.sent.find((s) => s.method === "nudge")!;
  await h.invoke("SharedPublisher", pubKey, "nudge", nudge.input);
  // The nudge still reports back, or the fleet would count it as busy forever.
  assert.ok(h.sent.some((s) => s.method === "sharedPublishDone"));
  assert.equal(await stat(join(root, "counties")).catch(() => null), null);
  assert.equal(proposals.length, 0);
});

test("takes each output once when the node stops between reading a page and saving the cursor", async (t) => {
  let crash = true;
  const { root, proposals, run } = await pinalPublisher(
    t,
    "crash",
    ["100", "200"],
    {
      afterRun: (_service, _key, name) => {
        if (!crash || !name.startsWith("ingest-page:")) return;
        crash = false;
        throw Error("node stopped");
      },
    },
  );
  await assert.rejects(run, /node stopped/);
  const status = await run();
  assert.equal(status.stage, "published", status.error);
  assert.equal(status.pinCursor, 2);
  assert.equal(status.counts.ingestedWorks, 2);
  assert.match(proposals[0].title, /2 records/);
  assert.equal(proposals.length, 1);
  const car = await readCar(root, "04021", "county");
  assert.ok(car.includes(sha256("parcel-100")));
  assert.ok(car.includes(sha256("parcel-200")));
});

/** Calls back before a catalog's thread is asked to read the list. */
function beforeReads(t: TestContext, callback: () => void) {
  const { postMessage } = Worker.prototype;
  t.mock.method(
    Worker.prototype,
    "postMessage",
    function (this: Worker, message: { method?: string } | null) {
      if (message?.method === "ingestOutputs") callback();
      return postMessage.call(this, message);
    },
  );
}

test("leaves the list to a new configuration that takes it just before the catalog's thread reads it", async (t) => {
  const { root, run } = await pinalPublisher(t, "taken", ["100", "200"]);
  let reads = 0;
  beforeReads(t, () => {
    reads++;
    const db = openCountyDb(root, "04021");
    db.update(county).set({ configCommit: COMMIT_B }).run();
    db.update(publications).set({ listedUnder: COMMIT_B }).run();
    db.$client.close();
  });
  const status = await run();
  assert.equal(reads, 1);
  assert.equal(status.stage, "idle", status.error);
  assert.equal(status.pinCursor, 0);
});

test("stops instead of skipping outputs when the database lost some", async (t) => {
  const { root, proposals, run, add } = await pinalPublisher(t, "lost", [
    "100",
    "200",
    "300",
  ]);
  const drop = (where: string) => {
    const db = openCountyDb(root, "04021");
    db.$client.exec(`DELETE FROM publications WHERE ${where}`);
    db.$client.close();
  };
  drop("position = 1");
  let reads = 0;
  beforeReads(t, () => reads++);
  const gap = await run();
  assert.equal(gap.stage, "blocked");
  assert.match(gap.error ?? "", /found 2/);
  assert.equal(gap.pinCursor, 0);
  // What fills the gap later would not be in the sync before the read.
  assert.equal(reads, 0);

  // An older copy of the database: outputs taken before are not in it.
  await add("400");
  const db = openCountyDb(root, "04021");
  db.$client.exec("UPDATE publications SET position = 1 WHERE position = 3");
  db.$client.close();
  assert.equal((await run()).pinCursor, 3);
  drop("position > 0");
  const behind = await run();
  assert.equal(behind.stage, "blocked");
  assert.match(behind.error ?? "", /1 outputs of County, but 3/);
  assert.equal(proposals.length, 1);
});

test("takes outputs only after the county database is safely on disk", async (t) => {
  let failSync = false;
  let failOnce = true;
  let walSyncs = 0;
  watchSyncs(
    t,
    () => {
      walSyncs++;
    },
    () => {
      if (failSync) throw Error("sync failed");
    },
  );
  const { root, run } = await pinalPublisher(t, "flush", ["100"], {
    beforeRun: (service, _key, name) => {
      if (
        service === "SharedPublisher" &&
        name === "ingest-page:0" &&
        failOnce
      ) {
        failOnce = false;
        failSync = true;
      }
    },
  });
  const failed = await run();
  assert.equal(failed.stage, "failed");
  assert.match(failed.error ?? "", /sync failed/);
  assert.equal(failed.pinCursor, 0);
  assert.equal(failed.counts.ingestedWorks, 0);

  failSync = false;
  walSyncs = 0;
  // An open reader does not keep it from being flushed.
  const reader = openCountyDb(root, "04021");
  t.after(() => reader.$client.close());
  reader.$client.exec("BEGIN");
  reader.select().from(publications).all();
  const done = await run();
  assert.equal(done.stage, "published", done.error);
  assert.equal(done.pinCursor, 1);
  assert.ok(walSyncs > 0);
});

/** Takes the last `count` outputs away, as a power cut or an old backup would. */
function rollBack(root: string, count: number) {
  const db = openCountyDb(root, "04021");
  db.$client.exec(`DELETE FROM publications WHERE position >=
    (SELECT max(position) + 1 - ${count} FROM publications)`);
  db.$client.close();
}

test("stops when new outputs took the places of lost ones", async (t) => {
  const { root, proposals, run, add } = await pinalPublisher(t, "refilled", [
    "100",
    "200",
  ]);
  assert.equal((await run()).pinCursor, 2);

  rollBack(root, 1);
  await add("300");
  const sameCount = await run();
  assert.equal(sameCount.stage, "blocked");
  assert.match(sameCount.error ?? "", /lost outputs/);

  await add("400");
  // A newer version of it that was not taken either is no excuse.
  await seedValidatedOutput({
    root,
    runId: "run-3",
    recordKey: "300",
    payload: "parcel-300-v2",
  });
  const more = await run();
  assert.equal(more.stage, "blocked");
  assert.equal(more.pinCursor, 2);
  assert.equal(proposals.length, 1);
});

test("stops when outputs came back in another order, unless none was skipped", async (t) => {
  const { root, run, add } = await pinalPublisher(t, "reordered", [
    "100",
    "200",
    "300",
  ]);
  assert.equal((await run()).pinCursor, 3);

  const db = openCountyDb(root, "04021");
  t.after(() => db.$client.close());
  await add("400");
  const [first, second, third, fourth] = db
    .select()
    .from(publications)
    .orderBy(publications.position)
    .all();
  const restore = (...outputs: (typeof first)[]) => {
    const values = outputs.map((o, position) => ({ ...o, position }));
    db.delete(publications).run();
    db.insert(publications).values(values).run();
  };
  restore(third, first, second);
  const kept = await run();
  assert.equal(kept.stage, "unchanged", kept.error);

  restore(fourth, first, second, third);
  assert.equal((await run()).stage, "blocked");
});

test("goes on after an output was replaced by a later one", async (t) => {
  const { root, run, add } = await pinalPublisher(t, "replaced", ["100"]);
  await seedValidatedOutput({
    root,
    runId: "run-3",
    recordKey: "100",
    payload: "parcel-100-v2",
  });
  assert.equal((await run()).pinCursor, 2);
  await add("200");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.pinCursor, 3);
});

test("outputs of transforms that are no longer planned do not stop the publisher", async (t) => {
  const { root, run, add } = await pinalPublisher(t, "unplanned", ["100"]);
  await add("200", "unplanned");
  assert.equal((await run()).pinCursor, 2);
  await add("300");
  const next = await run();
  assert.equal(next.stage, "published", next.error);
  assert.equal(next.pinCursor, 3);

  rollBack(root, 2);
  await add("400");
  await add("500", "unplanned");
  assert.equal((await run()).stage, "blocked");
});

test("stops when an interior position before the cursor is missing", async (t) => {
  const { root, proposals, run, add } = await pinalPublisher(
    t,
    "interior-gap",
    ["100", "200"],
  );
  assert.equal((await run()).pinCursor, 2);

  // Drop position 0 while leaving max(position) >= pinCursor intact.
  const db = openCountyDb(root, "04021");
  db.$client.exec("DELETE FROM publications WHERE position = 0");
  db.$client.close();
  await add("300");

  const blocked = await run();
  assert.equal(blocked.stage, "blocked");
  assert.match(blocked.error ?? "", /missing outputs/);
  assert.equal(proposals.length, 1);
});

test("revalidates the consumed prefix when resuming an interrupted ingest after rollback and refill", async (t) => {
  let failSync = false;
  let failOnce = true;
  watchSyncs(
    t,
    () => {},
    () => {
      if (failSync) {
        failSync = false;
        throw Error("sync interrupted");
      }
    },
  );
  const { root, proposals, run, add } = await pinalPublisher(
    t,
    "resume-refill",
    ["100", "200"],
    {
      beforeRun: (service, _key, name) => {
        if (
          service === "SharedPublisher" &&
          name === "ingest-page:2" &&
          failOnce
        ) {
          failOnce = false;
          failSync = true;
        }
      },
    },
  );
  assert.equal((await run()).pinCursor, 2);
  assert.equal(proposals.length, 1);

  // Second pass counts 3 outputs, keeps inFlightIngest, and fails ingest-page:2.
  await add("300");
  const failed = await run();
  assert.equal(failed.stage, "failed");
  assert.equal(failed.pinCursor, 2);

  // County DB rolls back below the cursor and refills positions 1 and 2.
  rollBack(root, 2);
  await add("400");
  await add("500");

  const resumed = await run();
  assert.equal(resumed.stage, "blocked");
  assert.match(resumed.error ?? "", /lost outputs/);
  assert.equal(resumed.pinCursor, 2);
  assert.equal(proposals.length, 1);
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
    runId: "run-a1",
    recordKey: "100",
    payload: "parcel-100-v1",
  });
  const wA2 = await seedValidatedOutput({
    root,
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

  moveRowsNext(root, "04021");
  activePlanReport = pinalPlanReport(COMMIT_B);
  cfg = cfgAt(2);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 2);

  await tick(h, pubKey);
  const wB1 = await seedValidatedOutput({
    root,
    configCommit: COMMIT_B,
    runId: "run-b1",
    recordKey: "100",
    payload: "parcel-100-v3-commitB",
    generation: 2,
  });
  await seedValidatedOutput({
    root,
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
  assert.deepEqual(byWork.get(wA2.workId), ["published", "pending", "staged"]);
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

  // Pin rollback COMMIT_B -> COMMIT_A reads the list again: the newest output of either counts.
  await h.invoke("HarvestFleet", "studio", "sourceDone", {
    name: "pinal",
    sourceId: "assessor",
    again: false,
  });
  moveRowsNext(root, "04021");
  activePlanReport = pinalPlanReport(COMMIT_A);
  cfg = cfgAt(3);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 3);
  const rolledBack = await tick(h, pubKey, 3600000);
  assert.equal(rolledBack.stage, "published");
  const carRollback = await readCar(root, "04021", "county");
  assert.ok(carRollback.includes(sha256("parcel-100-LATE-OLD-PIN")));
  assert.ok(carRollback.includes(sha256("parcel-200-v1")));
});

for (const moment of ["count-outputs", "ingest-page:0"])
  test(`a configuration change just before ${moment} ends the pass without an error`, async (t) => {
    const { root, listPath } = await tmpRoot(t, "mid-move");
    let moving = true;
    const { h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalCountyCfg(listPath),
      fakePublishCli(pinalPlanReport()).cli,
      {
        beforeRun: (service, _key, name) => {
          if (service !== "SharedPublisher" || name !== moment || !moving)
            return;
          db.update(county).set({ configCommit: COMMIT_B }).run();
          db.update(publications).set({ listedUnder: COMMIT_B }).run();
        },
      },
      fakeAtlas().atlas,
    );
    t.after(() => runtime.close());
    const pubKey = sharedPublisherKey("04021", "County");
    await seedValidatedOutput({
      root,
      runId: "run-1",
      recordKey: "100",
      payload: "parcel-100",
    });
    const db = openCountyDb(root, "04021");
    t.after(() => db.$client.close());
    await h.invoke("HarvestFleet", "studio", "reconcile");
    const run = () =>
      h.invoke<SharedPublisherStatus>("SharedPublisher", pubKey, "run", {});

    const stopped = await run();
    assert.equal(stopped.stage, "idle");
    assert.equal(stopped.error, undefined);
    assert.equal(stopped.pinCursor, 0);

    moving = false;
    db.update(county).set({ configCommit: COMMIT_A }).run();
    db.update(publications).set({ listedUnder: COMMIT_A }).run();
    assert.equal((await run()).stage, "published");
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
    runId: "run-a1",
    recordKey: "100",
    payload: "parcel-100-v1",
  });
  const wA2 = await seedValidatedOutput({
    root,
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
  moveRowsNext(root, "04021");
  activePlanReport = pinalPlanReport(COMMIT_B);
  cfg = cfgAt(2);
  await writeOwner(join(root, "progress", "owners", "pinal.json"), "studio", 2);

  // Before B produces anything (or while B records are missing/failing), open PR #1 stays unchanged.
  let reads = 0;
  beforeReads(t, () => reads++);
  const idleRepin = await tick(h, pubKey, 3600000);
  assert.equal(idleRepin.stage, "unchanged");
  // B has the same list, so there is nothing to read again.
  assert.equal(reads, 0);
  assert.equal(idleRepin.pinCursor, 2);
  assert.equal(idleRepin.counts.uploadedSlots, 0);
  assert.equal(idleRepin.pending?.pr, pr1Status.pending!.pr);
  assert.equal(atlasObj.proposals.length, 1);

  // B replaces only slot 100 and keeps slot 200; late old-pin A output also arrives.
  const wB1 = await seedValidatedOutput({
    root,
    configCommit: COMMIT_B,
    runId: "run-b1",
    recordKey: "100",
    payload: "parcel-100-v2-commitB",
    generation: 2,
  });
  await seedValidatedOutput({
    root,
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
  assert.deepEqual(openMap.get(wA2.workId), ["pending", "staged"]);
  assert.deepEqual(openMap.get(wB1.workId), ["pending", "staged"]);
  assert.equal(openMap.has(wA1.workId), false);

  // If open PR #1 is closed (rejected, never merged), PR #2 has what both versions made.
  atlasObj.setPrStatus(pr1Status.pending!.pr, "closed");
  const afterClose = await tick(h, pubKey, 3600000);
  assert.equal(afterClose.stage, "published");
  assert.notEqual(afterClose.pending?.pr, pr1Status.pending!.pr);
  assert.equal(afterClose.pending?.slotCount, 2);
  const carAfterClose = await readCar(root, "04021", "county");
  assert.ok(carAfterClose.includes(sha256("parcel-100-v2-commitB")));
  assert.ok(carAfterClose.includes(sha256("parcel-200-v1")));
});

test("blocks foreign CID until allowReplace", (t) =>
  checkForeignGroup(t, false));
test("blocks foreign CID until isolated draft verification", (t) =>
  checkForeignGroup(t, true));

async function checkForeignGroup(t: TestContext, draft: boolean) {
  const { root, listPath } = await tmpRoot(t, "foreign");

  const { cli, uploads } = fakePublishCli(pinalPlanReport());
  const atlasObj = fakeAtlas();
  atlasObj.pages.set(
    "counties/AZ/pinal.json",
    pinalPage("county", "baguforeignnodecid"),
  );

  const makeCfg = (
    dryRun: boolean,
    allowReplace: boolean,
    verificationId?: string,
  ) =>
    nodeCfg(root, {
      pinal: {
        enabled: true,
        owner: "studio",
        ...pinalCountyCfg(listPath, {
          ...HOURLY_LIVE,
          dryRun,
          allowReplace,
          verificationId,
        }),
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

  cfg = draft ? makeCfg(false, false, "pinal-check") : makeCfg(false, true);
  assert.equal((await tick(h, pubKey, 3600000)).stage, "published");
  assert.equal(uploads.length, 2);
  assert.match(atlasObj.proposals[0].body, /replaces.*baguforeignnodecid/);
}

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
    runId: "run-1",
    recordKey: "100",
    payload: "zip-100",
  });

  await tick(h, pubKey);
  const pr1 = (await tick(h, pubKey, 3600000)).pending!;
  assert.equal(pr1.pr, "https://github.com/elephant-xyz/atlas/pull/1");

  const w2 = await seedValidatedOutput({
    root,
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
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await tick(h, pubKey);
    const pr1 = (await tick(h, pubKey, 3600000)).pending!;

    await seedValidatedOutput({
      root,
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
    moveRowsNext(root, "04021");
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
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
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await seedValidatedOutput({
      root,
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
    moveRowsNext(root, "04021");
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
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

  // Part 4: Concurrent close of PR #1 during upload (before propose) reconciles cleanly, and the rebuild has what both versions made.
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
      runId: "run-a1",
      recordKey: "100",
      payload: "parcel-100-a",
    });
    await seedValidatedOutput({
      root,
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
    moveRowsNext(root, "04021");
    activePlanReport = pinalPlanReport(COMMIT_B);
    cfg = cfgAt(2);
    await writeOwner(
      join(root, "progress", "owners", "pinal.json"),
      "studio",
      2,
    );
    await seedValidatedOutput({
      root,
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

    // Follow-up pass (triggered via again) rebuilds cleanly.
    const rebuilt = await tick(h, pubKey);
    assert.equal(rebuilt.stage, "published");
    assert.equal(rebuilt.pending?.slotCount, 2);
    assert.equal(rebuilt.counts.publishedSlots, 0);
    const car = await readCar(root, "04021", "county");
    assert.ok(car.includes(sha256("parcel-100-b")));
    assert.ok(car.includes(sha256("parcel-200-a")));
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
  const seedDuval = () =>
    seedValidatedOutput({
      root,
      county: duval,
      datasetId: "dossier",
      assembler: "by_parcel",
      runId: "asm-run-1",
      recordKey: "P-1",
      payload: "assembled-property-P-1",
    });
  const pubKey = sharedPublisherKey("12031", "County");
  await seedDuval();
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
  await seedDuval();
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

test("SharedPublisher hardlinks shared-storage and legacy-validated ZIPs into group/, preserves originals after cleanup, and blocks on corrupted/missing legacy ZIP", async (t) => {
  const { root, listPath } = await tmpRoot(t, "hardlink-group");
  const legacySrcDir = join(
    root,
    "publish-runs",
    "pinal",
    "county",
    "validated",
  );
  await mkdir(legacySrcDir, { recursive: true });
  await writeFile(join(legacySrcDir, "run1-0001.zip"), "legacy-zip-payload");

  const storedBySlot = new Map<string, { path: string; payload: string }>();
  const COUNT = 20;
  for (let i = 0; i < COUNT; i++) {
    const payload = `slot-zip-payload-${i}`;
    const seeded = await seedValidatedOutput({
      root,
      runId: "run-hl",
      recordKey: String(1000 + i),
      recordIndex: i + 1,
      payload,
    });
    storedBySlot.set(seeded.slotId, {
      path: join(root, seeded.archive.location),
      payload,
    });
  }

  const work = join(root, "publish-shared", "04021", "county");
  const adoptedLegacyPath = join(work, "legacy-validated", "run1-0001.zip");
  let checkedHashInputs = 0;

  const base = fakePublishCli(pinalPlanReport());
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "hash") {
      const groupDir = args[1];
      for (const [slotId, { path: storedPath }] of storedBySlot) {
        const [groupSt, storedSt] = await Promise.all([
          lstat(join(groupDir, `${slotId}.zip`), { bigint: true }),
          lstat(storedPath, { bigint: true }),
        ]);
        assert.equal(
          groupSt.ino,
          storedSt.ino,
          `expected hardlink for slot ${slotId}`,
        );
        assert.equal(groupSt.nlink, 2n);
        checkedHashInputs++;
      }
      const [legacyGroupSt, legacyStoredSt] = await Promise.all([
        lstat(join(groupDir, "l-run1-0001.zip"), { bigint: true }),
        lstat(adoptedLegacyPath, { bigint: true }),
      ]);
      assert.equal(
        legacyGroupSt.ino,
        legacyStoredSt.ino,
        "expected hardlink for adopted legacy ZIP",
      );
      assert.equal(legacyGroupSt.nlink, 2n);
      checkedHashInputs++;
    }
    return base.cli(args, timeout, env);
  };

  const { atlas } = fakeAtlas();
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
  await h.invoke("HarvestFleet", "studio", "reconcile");

  const status = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(status.stage, "published", status.error);
  assert.equal(checkedHashInputs, COUNT + 1);

  // group/ was cleaned up, and every underlying file stays intact with nlink === 1.
  await assert.rejects(stat(join(work, "group")), { code: "ENOENT" });
  for (const { path: storedPath, payload } of storedBySlot.values()) {
    const st = await lstat(storedPath, { bigint: true });
    assert.equal(st.nlink, 1n);
    assert.equal(await readFile(storedPath, "utf8"), payload);
  }
  const legacyAfter = await lstat(adoptedLegacyPath, { bigint: true });
  assert.equal(legacyAfter.nlink, 1n);
  assert.equal(await readFile(adoptedLegacyPath, "utf8"), "legacy-zip-payload");

  // Size-corrupted adopted legacy ZIP still blocks publication.
  await writeFile(adoptedLegacyPath, "bad");
  await seedValidatedOutput({
    root,
    runId: "run-hl-2",
    recordKey: "9999",
    recordIndex: COUNT + 1,
    payload: "slot-zip-payload-extra",
  });
  const blockedCorrupt = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(blockedCorrupt.stage, "blocked");
  assert.match(blockedCorrupt.error ?? "", /corrupt/i);

  // Missing adopted legacy ZIP still blocks publication.
  await rm(adoptedLegacyPath);
  const blockedMissing = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(blockedMissing.stage, "blocked");
  assert.match(blockedMissing.error ?? "", /missing/i);
});

const restateBinary = process.env.RESTATE_SERVER;
const realCliBinary = process.env.ELEPHANT_CLI_BIN;
const publishFixturesDir = process.env.ELEPHANT_PUBLISH_FIXTURES_DIR;

test(
  "outputs reach the publication exactly once when the node restarts while publishing, on a real Restate server",
  { skip: !restateBinary, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "shared-pub-restart-"));
    const { port, ingress, admin } = await startRestate(
      t,
      restateBinary!,
      root,
    );
    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\n100\n");
    const publishing = fakePublishCli(pinalPlanReport());
    // Fetches fail, so the seeded outputs are the only ones.
    const cli: Cli = async (args, timeout, env) =>
      args[1] === "fetch"
        ? { ok: false, report: { error: "site offline" } }
        : publishing.cli(args, timeout, env);
    const { atlas, proposals } = fakeAtlas();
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
            ...pinalCountyCfg(listPath),
          },
        },
      }),
    );
    const startNode = (nodeCli: Cli) =>
      start({
        config: configPath,
        admin,
        ingress,
        port: port + 3,
        interval: 250,
        serviceOptions: {
          root,
          gate: openGate,
          resolve: async () => ({ cli: nodeCli, version: "2.11.0-restate" }),
          atlas,
        },
      });
    const seed = (recordIndex: number) =>
      seedValidatedOutput({
        root,
        runId: "run-1",
        recordKey: `parcel-${recordIndex}`,
        recordIndex,
        payload: `parcel-${recordIndex}`,
      });
    await seed(1);
    await seed(2);

    // Stop the node while its first build is running.
    let building = false;
    let stopBuild!: (e: Error) => void;
    const stopped = new Promise<never>((_, reject) => (stopBuild = reject));
    stopped.catch(() => {});
    let app = await startNode(async (args, timeout, env) => {
      if (args[0] !== "hash") return cli(args, timeout, env);
      building = true;
      return stopped;
    });
    t.after(() => app.close());
    // Runs do nothing until the fleet has assigned the county.
    while (!building) {
      await post(ingress, "SharedPublisher/04021~county/run/send", {});
      await wait(250);
    }
    const closed = app.close();
    stopBuild(Error("node stopped"));
    await closed;
    assert.equal(proposals.length, 0);

    app = await startNode(cli);
    const run = async () => {
      const status = await post<SharedPublisherStatus>(
        ingress,
        "SharedPublisher/04021~county/run",
        {},
      );
      assert.match(status!.stage, /^(published|unchanged)$/, status!.error);
      return status!;
    };
    assert.equal((await run()).pinCursor, 2);
    assert.equal(proposals.length, 1);
    assert.match(proposals[0].title, /2 records/);

    await seed(3);
    const next = await run();
    assert.equal(next.pinCursor, 3);
    assert.equal(next.counts.ingestedWorks, 3);
    assert.equal(proposals.length, 2);
    assert.match(proposals[1].title, /3 records/);
  },
);

test(
  "real Restate server runs HarvestFleet -> SourceWorker -> transforms -> SharedPublisher without SDK errors or deadlocks",
  {
    skip: !restateBinary,
    timeout: 90000,
  },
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
    markMigrated(root, PINAL);

    const listPath = join(root, "pinal.csv");
    await writeFile(listPath, "parcel_id\n01234560A\n");
    const baseCli = fakePublishCli({
      ...pinalPlanReport(COMMIT_A, ["County", "Tax"]),
      publication_identities: { County: ["parcel_identifier"] },
    });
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

    const db = openCountyDb(root, "04021");
    t.after(() => db.$client.close());
    for (let i = 0; i < 80; i++) {
      if ((await db.$count(publications)) === 2) break;
      await wait(150);
    }

    for (const k of ["04021~county", "04021~tax"]) {
      const res = (await post<SharedPublisherStatus>(
        ingress,
        `SharedPublisher/${k}/run`,
        {},
      ))!;
      assert.equal(res.stage, "published", res.error);
      // Only County declared a manifest identity. Tax still uses full ZIP builds.
      assert.equal(
        res.lastBuild?.records,
        k === "04021~county" ? 1 : undefined,
      );
      setPrStatus(res.pending!.pr, "merged");
    }

    const confirmed = await post<SharedPublisherStatus>(
      ingress,
      "SharedPublisher/04021~county/run",
      {},
    );
    assert.equal(confirmed?.stage, "unchanged", confirmed?.error);
    assert.equal(confirmed?.lastBuild?.records, 1);
    const cache = join(
      root,
      "publish-shared",
      "04021",
      "county",
      "cars",
      confirmed!.last!.cid + ".car",
    );
    assert.ok((await stat(cache)).isFile());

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
    markMigrated(root, PINAL);
    markMigrated(root, {
      state: "CA",
      county: "sacramento",
      scriptCounty: "sacramento",
      fips: "06067",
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

/** A plan in which one dataset feeds a transform for each of `groups`. */
const groupsPlanReport = (groups: string[]) => ({
  ...pinalPlanReport(COMMIT_A, groups),
  transforms: Object.fromEntries(
    groups.map((g) => [groupKey(g), { dataset: "parcels" }]),
  ),
  publications: Object.fromEntries(groups.map((g) => [g, [groupKey(g)]])),
});

test("in-process publishConcurrency caps simultaneous SharedPublisher builds across direct runs (default 6, override, reload, false) without holding work locks or blocking unchanged runs", async (t) => {
  const { root, listPath } = await tmpRoot(
    t,
    "pub-limiter",
    "parcel_id\n100\n",
  );
  const groups = [
    "County",
    "Tax",
    "Sales History",
    "Permit",
    "Property Improvement",
    "Mortgage",
    "Business",
    "Hoa",
  ];
  const baseFake = fakePublishCli(groupsPlanReport(groups));
  const pinal: CanonicalCounty = {
    state: "AZ",
    county: "pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };

  let activeBuilds = 0;
  let maxActiveBuilds = 0;
  const gates: (() => void)[] = [];
  const waitForBuilds = async (count: number) => {
    for (let i = 0; i < 1000 && gates.length < count; i++) await wait(10);
    assert.equal(gates.length, count, `expected ${count} builds in flight`);
  };
  const releaseAll = () => {
    while (gates.length) gates.shift()!();
  };
  const gatedCli: Cli = async (args, timeout, env) => {
    if (args[0] === "hash") {
      activeBuilds++;
      maxActiveBuilds = Math.max(maxActiveBuilds, activeBuilds);
      try {
        await new Promise<void>((resolve) => {
          gates.push(resolve);
        });
        return await baseFake.cli(args, timeout, env);
      } finally {
        activeBuilds--;
      }
    }
    return baseFake.cli(args, timeout, env);
  };

  const makeCfg = (publishConcurrency?: number | false) =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root },
        garbageCollection: { enabled: false },
        ...(publishConcurrency !== undefined ? { publishConcurrency } : {}),
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            state: "AZ",
            fips: "04021",
            hosts: ["assessor.pinal.example.org"],
            dataGroups: groups,
            sources: { assessor: { list: listPath } },
            publish: { ...HOURLY_LIVE, dryRun: true },
          },
        },
      }),
    );

  let cfg = makeCfg();
  // A group reads the configuration while it looks at its outputs under its
  // lock. That is the last thing before it needs a slot.
  const hasLooked = new Set<string>();
  const load = async () => {
    for (const g of groups)
      if (stageOf(g) === "building" && isLocked(g)) hasLooked.add(g);
    return cfg;
  };
  const runtime = services(cfg, "http://127.0.0.1:18080", load, {
    root,
    gate: openGate,
    resolve: async () => ({ cli: gatedCli, version: "2.11.0-test" }),
    atlas: fakeAtlas().atlas,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(
    runtime.definitions as unknown as ServiceDef[],
  );
  const stageOf = (g: string) =>
    (
      h.stores
        .get("SharedPublisher::" + sharedPublisherKey("04021", g))
        ?.get("status") as SharedPublisherStatus | undefined
    )?.stage;
  // Its file is gone a moment before the lock itself is free.
  const isLocked = (g: string) =>
    lockOwnerAlive(
      join(root, "publish-shared", "04021", groupKey(g), ".lock"),
      process.pid,
    );
  markMigrated(root, pinal);
  await h.invoke("HarvestFleet", "studio", "reconcile");

  const keys = groups.map((g) => sharedPublisherKey("04021", g));
  const seedGroups = async (runId: string, subset = groups) => {
    for (const g of subset)
      await seedValidatedOutput({
        root,
        county: pinal,
        publicationGroup: g,
        transformId: groupKey(g),
        runId,
        recordKey: `p-${runId}`,
        payload: `zip-${g}-${runId}`,
      });
  };
  const runAll = (targetKeys = keys) =>
    Promise.all(
      targetKeys.map((k) =>
        h.invoke<SharedPublisherStatus>("SharedPublisher", k, "run", {}),
      ),
    );

  // 1. Omitted publishConcurrency defaults to 6 across 8 concurrent direct runs.
  await seedGroups("run-1");
  const defaultRuns = runAll();
  await waitForBuilds(6);
  await wait(30);
  assert.equal(maxActiveBuilds, 6);
  gates.shift()!();
  await waitForBuilds(6);
  gates.shift()!();
  await waitForBuilds(6);
  assert.equal(maxActiveBuilds, 6);
  releaseAll();
  assert.deepEqual(
    (await defaultRuns).map((s) => s.stage),
    Array(8).fill("dry-run"),
  );

  // 2. Explicit publishConcurrency: 2 caps runs at 2, releases work locks while queued,
  //    leaves unchanged runs unblocked, and wakes queued builds when raised via reload.
  cfg = makeCfg(2);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  maxActiveBuilds = 0;
  hasLooked.clear();
  const capped = groups.slice(0, 4);
  await seedGroups("run-2", capped);

  const cappedRuns = runAll(keys.slice(0, 4));
  await waitForBuilds(2);
  // The other two still look at their outputs, and need their locks for that.
  const areQueued = () =>
    hasLooked.size === 4 && capped.filter(isLocked).length === 2;
  for (let i = 0; i < 1000 && !areQueued(); i++) await wait(10);
  assert.ok(areQueued(), "two groups wait for a slot without their locks");
  await wait(30);
  assert.equal(maxActiveBuilds, 2);

  // Queued groups must not hold their work-directory lock while waiting for a slot:
  // only the 2 active builds should hold locks across the 4 running groups.
  let locked = 0;
  for (const g of capped) {
    const work = join(root, "publish-shared", "04021", groupKey(g));
    try {
      const unlock = await lock(work);
      await unlock();
    } catch {
      locked++;
    }
  }
  assert.equal(locked, 2);

  // Unchanged 5th group completes immediately without waiting for busy slots.
  const unchangedRes = await h.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    keys[4],
    "run",
    {},
  );
  assert.equal(unchangedRes.stage, "unchanged");
  assert.equal(activeBuilds, 2);

  // Raising publishConcurrency via config reload immediately wakes queued builds.
  cfg = makeCfg(4);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  await waitForBuilds(4);
  assert.equal(maxActiveBuilds, 4);
  releaseAll();
  assert.deepEqual(
    (await cappedRuns).map((s) => s.stage),
    Array(4).fill("dry-run"),
  );

  // 3. Opt-out (publishConcurrency: false) runs all 8 direct builds concurrently.
  cfg = makeCfg(false);
  await h.invoke("HarvestFleet", "studio", "reconcile");
  maxActiveBuilds = 0;
  await seedGroups("run-3");
  const uncappedRuns = runAll();
  await waitForBuilds(8);
  assert.equal(maxActiveBuilds, 8);
  releaseAll();
  assert.deepEqual(
    (await uncappedRuns).map((s) => s.stage),
    Array(8).fill("dry-run"),
  );
});

test("the next group builds while the ZIPs of a finished build are deleted, which still comes before the upload", async (t) => {
  const { root, listPath } = await tmpRoot(t, "pub-delete-outside");
  const groups = ["County", "Tax", "Sales History"];
  const { cli: fake, uploads } = fakePublishCli({
    ...groupsPlanReport([...groups, "Permit"]),
    publication_identities: Object.fromEntries(
      groups.map((g) => [g, ["parcel_identifier"]]),
    ),
  });
  let built = 0;
  let busy = 0;
  let mostBusy = 0;
  const cli: Cli = async (args, timeout, env) => {
    const heavy = ["hash", "export-tables"].includes(args[0]);
    if (heavy) {
      mostBusy = Math.max(mostBusy, ++busy);
      await wait(200);
    }
    const result = await fake(args, timeout, env);
    if (heavy) busy--;
    if (args[0] === "hash") built++;
    return result;
  };
  let deleting = 0;
  let mostDeleting = 0;
  let go!: () => void;
  const released = new Promise<void>((resolve) => (go = resolve));
  const retire = SharedPublisherCatalog.prototype.retireTakenZips;
  t.mock.method(
    SharedPublisherCatalog.prototype,
    "retireTakenZips",
    async function (
      this: SharedPublisherCatalog,
      ...args: Parameters<typeof retire>
    ) {
      mostDeleting = Math.max(mostDeleting, ++deleting);
      await released;
      return retire.apply(this, args).finally(() => deleting--);
    },
  );
  const { h, runtime } = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath, HOURLY_LIVE, {
      dataGroups: [...groups, "Permit"],
    }),
    cli,
    undefined,
    fakeAtlas().atlas,
    undefined,
    undefined,
    { publishConcurrency: 1 },
  );
  t.after(() => runtime.close());
  const runs: Promise<unknown>[] = [];
  const pass = async () => {
    h.sent.length = 0;
    await h.invoke("HarvestFleet", "studio", "reconcile");
    for (const { to, key, method, input } of h.sent.splice(0))
      if (to === "SharedPublisher")
        runs.push(
          h.invoke("SharedPublisher", key, method, input).then(() =>
            method === "nudge"
              ? h.invoke("HarvestFleet", "studio", "sharedPublishDone", {
                  pubKey: key,
                  again: false,
                })
              : h.invoke("HarvestFleet", "studio", "sharedCompactDone", {
                  pubKey: key,
                  lease: (input as { lease: number }).lease,
                }),
          ),
        );
  };
  // The first nudge of a group only starts its schedule.
  for (const _ of groups) {
    await pass();
    await Promise.all(runs);
  }
  h.advanceClock(2 * 3_600_000);
  const seed = async (g: string) => {
    const { archive } = await seedValidatedOutput({
      root,
      county: PINAL,
      publicationGroup: g,
      transformId: groupKey(g),
      runId: "run-1",
      recordKey: "p-1",
      payload: `zip-${g}`,
    });
    return join(root, archive.location);
  };
  const zips = await Promise.all(groups.map(seed));
  for (let n = 0; n < 300 && (built < groups.length || !deleting); n++) {
    h.advanceClock(60_000);
    await pass();
    await wait(50);
  }
  assert.equal(built, groups.length);
  assert.deepEqual(uploads, []);
  for (const zip of zips) assert.ok((await stat(zip)).isFile());

  // A dry run deletes nothing, so it does not wait for the others.
  await seed("Permit");
  const key = `${PINAL.fips}~permit`;
  const dry = h.invoke("SharedPublisher", key, "run", { dryRun: true });
  const stage = dry.then((s) => (s as { stage: string }).stage);
  assert.equal(
    await Promise.race([stage, wait(5_000, undefined, { ref: false })]),
    "dry-run",
  );

  go();
  await Promise.all(runs);
  assert.equal(mostDeleting, 1);
  // The tables, which come after the deletion, need a place again.
  assert.equal(mostBusy, 1);
  for (const zip of zips) await assert.rejects(stat(zip), { code: "ENOENT" });
  assert.equal(uploads.length, 2 * groups.length);
});

test("uploads go one large and one small CAR at a time, and never keep builds waiting", async (t) => {
  const { root, listPath } = await tmpRoot(t, "pub-upload-lanes");
  const large = ["Mortgage", "Permit"];
  const small = ["County", "Tax", "Sales History"];
  const groups = [...large, ...small];
  const baseFake = fakePublishCli(groupsPlanReport(groups));
  const built: string[] = [];
  const uploading = new Map<string, () => void>();
  const groupOf = (path: string) =>
    groups.map(groupKey).find((g) => path.includes(`/${g}/`))!;
  const cli: Cli = async (args, timeout, env) => {
    if (args[0] === "upload" && args[1].endsWith(".car")) {
      const g = groupOf(args[1]);
      await new Promise<void>((resolve) => uploading.set(g, resolve));
      uploading.delete(g);
    }
    const result = await baseFake.cli(args, timeout, env);
    if (args[0] === "export-tables") {
      const g = groupOf(args[1]);
      // Sparse, but above the size boundary.
      if (large.map(groupKey).includes(g)) await truncate(args[1], 6e9);
      built.push(g);
    }
    return result;
  };
  const node = await setupSharedNode(
    root,
    "pinal",
    pinalCountyCfg(listPath, HOURLY_LIVE, { dataGroups: groups }),
    cli,
    undefined,
    fakeAtlas().atlas,
    async () => cfg,
    undefined,
    // One build at a time: any upload that took its place would show.
    { publishConcurrency: 1, garbageCollection: { enabled: false } },
  );
  let { cfg } = node;
  const { h, runtime } = node;
  t.after(() => runtime.close());
  // One pass of the fleet, with the publishers it starts left running.
  const runs = new Map<string, Promise<void>>();
  const pass = async () => {
    h.sent.length = 0;
    await h.invoke("HarvestFleet", "studio", "reconcile");
    for (const { to, key, input } of h.sent.splice(0))
      if (to === "SharedPublisher")
        runs.set(
          key,
          h.invoke("SharedPublisher", key, "nudge", input).then(() =>
            h.invoke("HarvestFleet", "studio", "sharedPublishDone", {
              pubKey: key,
              again: false,
            }),
          ),
        );
  };
  // The first nudge of a group only starts its schedule.
  for (const _ of groups) {
    await pass();
    await Promise.all(runs.values());
  }
  assert.equal(runs.size, groups.length);
  h.advanceClock(2 * 3_600_000);
  for (const g of groups)
    await seedValidatedOutput({
      root,
      county: PINAL,
      publicationGroup: g,
      transformId: groupKey(g),
      runId: "run-1",
      recordKey: "p-1",
      payload: `zip-${g}`,
    });
  const until = (done: () => boolean, what: string) =>
    t.waitFor(() => assert.ok(done(), what), { interval: 10, timeout: 3000 });
  for (const [i, g] of groups.entries()) {
    for (let n = 0; n < 300 && built.length <= i; n++) {
      await pass();
      await wait(10);
    }
    assert.equal(built.length, i + 1, `${g} waited for an upload`);
  }
  await until(() => uploading.size === 2, "no large and small upload");
  await wait(30);
  assert.deepEqual([...uploading.keys()], ["mortgage", "county"]);

  // The small files follow each other while the first large one is uploading.
  uploading.get("county")!();
  await until(() => uploading.has("tax"), "tax waited for the large file");
  uploading.get("tax")!();
  await until(() => uploading.has("sales_history"), "sales history waited");
  uploading.get("sales_history")!();
  await wait(30);
  assert.deepEqual([...uploading.keys()], ["mortgage"]);

  // The opt-out frees the uploads as well.
  cfg = { ...cfg, publishConcurrency: false };
  await pass();
  await until(() => uploading.size === 2, "the second large file waited");
  uploading.get("mortgage")!();
  uploading.get("permit")!();
  await Promise.all(runs.values());
  for (const key of runs.keys()) {
    const status = await h.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      key,
      "status",
    );
    assert.equal(status.stage, "published");
  }
});
