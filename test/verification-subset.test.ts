import assert from "node:assert/strict";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import AdmZip from "adm-zip";
import {
  isSharedInputCounty,
  readConfig,
  resolveAssemblyConfig,
  resolveSourceConfig,
  type Config,
  type SharedInputCountyConfig,
} from "../src/config.ts";
import {
  planFingerprint,
  validatePlannedCounty,
  type CountyPlan,
} from "../src/county-plan.ts";
import { datasetTrackerKey } from "../src/input-state.ts";
import type { AtlasClient, Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import {
  ownerKey,
  ownerMarker,
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  cliFlag,
  createRuntimeHarness,
  fakeAssembleReport,
  fakeAtlas,
  fakePublishCli,
  openGate,
  seedValidatedOutput,
  sha256,
  type HarnessHooks,
  type ServiceDef,
} from "./shared-input-harness.ts";

const makeConfig = (
  counties: Record<string, unknown>,
  storageRoot = "/tmp/verification-subset-test",
): Config =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: storageRoot },
      counties,
    }),
  );

const sharedCounty = (overrides: Record<string, unknown> = {}) => ({
  enabled: true,
  owner: "studio",
  state: "FL",
  hosts: ["services.example.org", "downloads.example.org"],
  dataGroups: ["County", "Tax"],
  ...overrides,
});

function assertThrowsClean(fn: () => unknown, match: RegExp, forbid: RegExp) {
  assert.throws(fn, (err: unknown) => {
    assert.ok(err instanceof Error);
    assert.match(err.message, match);
    assert.doesNotMatch(err.message, forbid);
    return true;
  });
}

function bulkAssembledPlan(
  county: string,
  fips: string,
  sources: Record<string, { mode: "bulk"; host: string }>,
): CountyPlan {
  return {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county,
    scriptCounty: county.toLowerCase(),
    fips,
    dataGroups: ["County", "Tax"],
    sources,
    datasets: {
      parcels: { sources: Object.keys(sources), assemble: "by_parcel" },
    },
    transforms: { county: { dataset: "parcels" }, tax: { dataset: "parcels" } },
    publications: { County: ["county"], Tax: ["tax"] },
  };
}

function makePlanReport(plan: CountyPlan) {
  return {
    command: "prepare",
    operation: "plan",
    input: {
      state: plan.state,
      county: plan.scriptCounty,
      data_groups: plan.dataGroups,
    },
    version: 1,
    config_commit: plan.configCommit,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
  };
}

function zipBytes(name: string, body: string): Buffer {
  const z = new AdmZip();
  z.addFile(name, Buffer.from(body));
  return z.toBuffer();
}

function boot(opts: {
  initial: Config;
  load?: () => Promise<Config>;
  root: string;
  cli: Cli;
  version?: string;
  atlas?: AtlasClient;
  hooks?: HarnessHooks;
}) {
  return createRuntimeHarness(
    services(
      opts.initial,
      "http://127.0.0.1:18080",
      opts.load ?? (async () => opts.initial),
      {
        root: opts.root,
        gate: openGate,
        resolve: async () => ({
          cli: opts.cli,
          version: opts.version ?? "2.11.0-test",
        }),
        atlas: opts.atlas,
      },
    ).definitions as unknown as ServiceDef[],
    opts.hooks,
  );
}

const fleetCounties = async (h: ReturnType<typeof createRuntimeHarness>) =>
  (
    await h.invoke<{ counties: Record<string, string> }>(
      "HarvestFleet",
      "studio",
      "status",
    )
  ).counties;

test("validates bounded verification_ids centrally, requires explicit dry-run, preserves selectors, and never leaks raw IDs in errors", () => {
  // 1. Assembly-only subset (full ZIP inputs filtered in assembly) with explicit publish.dryRun: true.
  const duvalIds = ["000001", "A1B2c3", "9".repeat(32)];
  const assemblyOnlyCfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcels: { params: { tax_year: 2026, verification_ids: duvalIds } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });
  const duval = assemblyOnlyCfg.counties.duval;
  assert.ok(isSharedInputCounty(duval));
  assert.deepEqual(resolveAssemblyConfig(duval, "parcels").params, {
    tax_year: 2026,
    verification_ids: duvalIds,
  });
  assert.equal(
    resolveSourceConfig(duval, "zip_a").params.verification_ids,
    undefined,
  );
  assert.deepEqual(
    readConfig(JSON.stringify(assemblyOnlyCfg)),
    assemblyOnlyCfg,
  );

  // 2. Matching sources + assembly sets (different order allowed; exact arrays preserved; unfiltered sibling allowed).
  const maxIds = Array.from({ length: 25 }, (_, i) => `ID${i + 1}`);
  const reversedMaxIds = [...maxIds].reverse();
  const matchedCfg = makeConfig({
    hillsborough: sharedCounty({
      sources: {
        layer_a: { params: { layer: 1, verification_ids: reversedMaxIds } },
        layer_b: { params: { layer: 2, verification_ids: maxIds } },
        full_zip: {
          params: { url: "https://downloads.example.org/sales.zip" },
        },
      },
      assembly: { parcels: { params: { verification_ids: maxIds } } },
      publish: { enabled: false, dryRun: true },
    }),
  });
  const hillsborough = matchedCfg.counties.hillsborough;
  assert.ok(isSharedInputCounty(hillsborough));
  assert.deepEqual(
    resolveSourceConfig(hillsborough, "layer_a").params.verification_ids,
    reversedMaxIds,
  );
  assert.deepEqual(
    resolveSourceConfig(hillsborough, "layer_b").params.verification_ids,
    maxIds,
  );
  assert.equal(
    resolveSourceConfig(hillsborough, "full_zip").params.verification_ids,
    undefined,
  );
  assert.deepEqual(
    resolveAssemblyConfig(hillsborough, "parcels").params.verification_ids,
    maxIds,
  );

  // 3. Normal county without verification_ids remains unchanged.
  const normal = makeConfig({
    duval: sharedCounty({
      assembly: { parcels: { params: { tax_year: 2026 } } },
      publish: { enabled: true, dryRun: false, allowReplace: true },
    }),
  });
  assert.equal(normal.counties.duval.publish?.dryRun, false);
  assert.equal(normal.counties.duval.publish?.allowReplace, true);

  // 4. Reject ambiguous county-level params.verification_ids.
  assertThrowsClean(
    () =>
      makeConfig({
        duval: sharedCounty({
          enabled: false,
          params: { verification_ids: ["SECRETID1"] },
          assembly: {
            parcels: { params: { verification_ids: ["SECRETID1"] } },
          },
          publish: { enabled: true, dryRun: true },
        }),
      }),
    /county params/i,
    /SECRETID1/,
  );

  // 5. Reject source verification_ids with no matching assembly verification_ids.
  assertThrowsClean(
    () =>
      makeConfig({
        hillsborough: sharedCounty({
          sources: { layer_a: { params: { verification_ids: ["SECRETID2"] } } },
          publish: { enabled: true, dryRun: true },
        }),
      }),
    /matching assembly/i,
    /SECRETID2/,
  );

  // 6. Reject mismatched sets across sources and assembly without leaking raw IDs.
  assertThrowsClean(
    () =>
      makeConfig({
        hillsborough: sharedCounty({
          sources: {
            layer_a: {
              params: { verification_ids: ["SECRETALPHA", "SECRETBETA"] },
            },
          },
          assembly: {
            parcels: {
              params: { verification_ids: ["SECRETALPHA", "SECRETGAMMA"] },
            },
          },
          publish: { enabled: true, dryRun: true },
        }),
      }),
    /identical/i,
    /SECRETALPHA|SECRETBETA|SECRETGAMMA/,
  );

  // 7. Reject malformed selector arrays without leaking raw values.
  const invalidValues: unknown[] = [
    null,
    "SECRETRAW",
    123,
    {},
    [],
    Array.from({ length: 26 }, (_, i) => `ID${i + 1}`),
    ["DUP01", "DUP01"],
    [""],
    ["A".repeat(33)],
    ["BAD-DASH"],
    ["BAD_UNDER"],
    ["BAD SPACE"],
    ["BAD.DOT"],
    ["BAD\nNL"],
    ["café1"],
    [12345],
  ];
  for (const bad of invalidValues) {
    assertThrowsClean(
      () =>
        makeConfig({
          duval: sharedCounty({
            assembly: { parcels: { params: { verification_ids: bad } } },
            publish: { enabled: true, dryRun: true },
          }),
        }),
      /verification_ids/i,
      /SECRETRAW|DUP01|BAD-DASH|BAD_UNDER|BAD SPACE|BAD\.DOT|café1/,
    );
  }

  // 8. Require explicit publish.dryRun: true and forbid publish.allowReplace: true.
  for (const extra of [
    {},
    { publish: { enabled: true } },
    { publish: { enabled: false } },
    { publish: { enabled: true, dryRun: false } },
    { publish: { enabled: false, dryRun: false } },
    { publish: { enabled: true, dryRun: true, allowReplace: true } },
    { publish: { enabled: false, dryRun: true, allowReplace: true } },
  ]) {
    assertThrowsClean(
      () =>
        makeConfig({
          duval: sharedCounty({
            enabled: false,
            assembly: {
              parcels: { params: { verification_ids: ["PARCEL1"] } },
            },
            ...extra,
          }),
        }),
      /dryRun/i,
      /PARCEL1/,
    );
  }
});

test("binds verification subset digest into planFingerprint without raw selectors and enforces planned assembly alignment", async () => {
  const normalCfg = makeConfig({
    duval: sharedCounty({ publish: { enabled: true, dryRun: true } }),
  });
  const normalFp = planFingerprint(
    "duval",
    normalCfg.counties.duval as SharedInputCountyConfig,
  );
  assert.deepEqual(JSON.parse(normalFp), [
    "FL",
    "duval",
    "12031",
    ["County", "Tax"],
    1,
  ]);

  const subsetCfgFor = (ids: string[]) =>
    makeConfig({
      duval: sharedCounty({
        assembly: { parcels: { params: { verification_ids: ids } } },
        publish: { enabled: true, dryRun: true },
      }),
    });
  const subsetACfg = subsetCfgFor(["SECRET01", "SECRET02"]);
  const fpA = planFingerprint(
    "duval",
    subsetACfg.counties.duval as SharedInputCountyConfig,
  );
  const fpAReordered = planFingerprint(
    "duval",
    subsetCfgFor(["SECRET02", "SECRET01"]).counties
      .duval as SharedInputCountyConfig,
  );
  const fpB = planFingerprint(
    "duval",
    subsetCfgFor(["SECRET01", "SECRET03"]).counties
      .duval as SharedInputCountyConfig,
  );

  assert.notEqual(fpA, normalFp);
  assert.equal(fpA, fpAReordered);
  assert.notEqual(fpA, fpB);
  assert.doesNotMatch(fpA, /SECRET01|SECRET02/);
  const parsedFpA = JSON.parse(fpA) as unknown[];
  assert.equal(parsedFpA.length, 6);
  assert.match(String(parsedFpA[5]), /^[0-9a-f]{64}$/);

  const duvalPlan = bulkAssembledPlan("Duval", "12031", {
    zip_a: { mode: "bulk", host: "downloads.example.org" },
    zip_b: { mode: "bulk", host: "downloads.example.org" },
    zip_c: { mode: "bulk", host: "downloads.example.org" },
  });
  await validatePlannedCounty(
    subsetACfg,
    "duval",
    subsetACfg.counties.duval as SharedInputCountyConfig,
    duvalPlan,
  );

  const hillsCfg = makeConfig({
    hillsborough: sharedCounty({
      sources: {
        layer_a: { params: { verification_ids: ["SECRET02", "SECRET01"] } },
        layer_b: { params: { verification_ids: ["SECRET01", "SECRET02"] } },
        sales_zip: {
          params: { url: "https://downloads.example.org/sales.zip" },
        },
      },
      assembly: {
        parcels: { params: { verification_ids: ["SECRET01", "SECRET02"] } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });
  const hillsPlan = bulkAssembledPlan("Hillsborough", "12057", {
    layer_a: { mode: "bulk", host: "services.example.org" },
    layer_b: { mode: "bulk", host: "services.example.org" },
    sales_zip: { mode: "bulk", host: "downloads.example.org" },
  });
  await validatePlannedCounty(
    hillsCfg,
    "hillsborough",
    hillsCfg.counties.hillsborough as SharedInputCountyConfig,
    hillsPlan,
  );

  const typoAssemblyCfg = makeConfig({
    duval: sharedCounty({
      assembly: { parcel: { params: { verification_ids: ["SECRET01"] } } },
      publish: { enabled: true, dryRun: true },
    }),
  });
  await assert.rejects(
    () =>
      validatePlannedCounty(
        typoAssemblyCfg,
        "duval",
        typoAssemblyCfg.counties.duval as SharedInputCountyConfig,
        duvalPlan,
      ),
    /assembled dataset/i,
  );

  const unknownSourceCfg = makeConfig({
    hillsborough: sharedCounty({
      sources: {
        missing_layer: { params: { verification_ids: ["SECRET01"] } },
      },
      assembly: { parcels: { params: { verification_ids: ["SECRET01"] } } },
      publish: { enabled: true, dryRun: true },
    }),
  });
  await assert.rejects(
    () =>
      validatePlannedCounty(
        unknownSourceCfg,
        "hillsborough",
        unknownSourceCfg.counties.hillsborough as SharedInputCountyConfig,
        hillsPlan,
      ),
    /planned assembly/i,
  );

  const mixedPlan: CountyPlan = {
    ...bulkAssembledPlan("Hillsborough", "12057", {
      layer_a: { mode: "bulk", host: "services.example.org" },
      layer_b: { mode: "bulk", host: "services.example.org" },
    }),
    datasets: {
      raw_pass: { sources: ["layer_a"] },
      parcels: { sources: ["layer_a", "layer_b"], assemble: "by_parcel" },
    },
    transforms: {
      county: { dataset: "raw_pass" },
      tax: { dataset: "parcels" },
    },
  };
  await assert.rejects(
    () =>
      validatePlannedCounty(
        hillsCfg,
        "hillsborough",
        hillsCfg.counties.hillsborough as SharedInputCountyConfig,
        mixedPlan,
      ),
    /planned assembly/i,
  );
});

test("binds subset scope into ownerMarker and fails closed across reload, restart, rename, and mid-execution flips while passing selectors unchanged", async (t) => {
  const tmp = await mkdtemp(join(tmpdir(), "mining-node-verify-subset-"));
  t.after(() => rm(tmp, { recursive: true, force: true }));
  const storageRoot = join(tmp, "storage");
  const workRoot = join(tmp, "work");
  const rawIds = ["RAW001", "RAW002"];

  const normalCfg = makeConfig(
    {
      hillsborough: sharedCounty({ publish: { enabled: true, dryRun: false } }),
    },
    storageRoot,
  );
  const subsetCfg = makeConfig(
    {
      hillsborough: sharedCounty({
        sources: {
          layer_a: { params: { verification_ids: rawIds } },
          sales_zip: {
            params: { url: "https://downloads.example.org/sales.zip" },
          },
        },
        assembly: { parcels: { params: { verification_ids: rawIds } } },
        publish: { enabled: true, dryRun: true },
      }),
    },
    storageRoot,
  );

  // 1. ownerMarker stays byte-for-byte unchanged for normal counties and stores only a digest for subset counties.
  const normalMarker = ownerMarker(normalCfg.counties.hillsborough);
  const subsetMarker = ownerMarker(subsetCfg.counties.hillsborough);
  assert.equal(
    normalMarker.toString("utf8"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  assert.notEqual(subsetMarker.toString("utf8"), normalMarker.toString("utf8"));
  assert.doesNotMatch(subsetMarker.toString("utf8"), /RAW001|RAW002/);
  const parsedMarker = JSON.parse(subsetMarker.toString("utf8")) as {
    verificationSubset?: string;
  };
  assert.match(parsedMarker.verificationSubset ?? "", /^[0-9a-f]{64}$/);

  const hillsPlan = bulkAssembledPlan("Hillsborough", "12057", {
    layer_a: { mode: "bulk", host: "services.example.org" },
    sales_zip: { mode: "bulk", host: "downloads.example.org" },
  });

  const observedPrepareParams: Record<string, unknown> = {};
  let observedAssembleParams: unknown;
  const fakeCli: Cli = async (args) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: makePlanReport(hillsPlan) };
    if (args[0] === "prepare" && args[1] === "fetch") {
      const sourceId = cliFlag(args, "--source");
      const paramsIdx = args.indexOf("--params");
      observedPrepareParams[sourceId] =
        paramsIdx >= 0
          ? JSON.parse(await readFile(args[paramsIdx + 1], "utf8"))
          : {};
      await writeFile(
        cliFlag(args, "--output-zip"),
        zipBytes(`${sourceId}.json`, `{"src":"${sourceId}"}`),
      );
      return { ok: true, report: { command: "prepare", fetched: 1 } };
    }
    if (args[0] === "prepare" && args[1] === "assemble") {
      const paramsIdx = args.indexOf("--params");
      observedAssembleParams =
        paramsIdx >= 0
          ? JSON.parse(await readFile(args[paramsIdx + 1], "utf8"))
          : {};
      const outDir = cliFlag(args, "--output");
      const inputsPath = cliFlag(args, "--inputs");
      const recKey = "parcel-RAW001";
      const digest = sha256(recKey);
      const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
      const payload = zipBytes("parcel.json", `{"id":"RAW001"}`);
      await mkdir(join(outDir, "records", digest.slice(0, 2)), {
        recursive: true,
      });
      await writeFile(join(outDir, rel), payload);
      const manifest = JSON.parse(await readFile(inputsPath, "utf8")) as {
        inputs: {
          source_id: string;
          key: string;
          ref?: string;
          sha256: string;
        }[];
      };
      await writeFile(
        join(outDir, "index.jsonl"),
        JSON.stringify({
          record_key: recKey,
          archive: rel,
          archive_sha256: sha256(payload),
          captures: manifest.inputs.length,
          sources: manifest.inputs.map((i) => ({
            source_id: i.source_id,
            key: i.key,
            ref: i.ref ?? null,
            sha256: i.sha256,
          })),
        }) + "\n",
      );
      return fakeAssembleReport({
        state: "FL",
        county: "hillsborough",
        dataset: "parcels",
        assembler: "by_parcel",
        inputsPath,
        outDir,
        commit: COMMIT_A,
        count: 1,
        sources: { layer_a: 1, sales_zip: 1 },
      });
    }
    throw Error("Unexpected CLI call: " + args.join(" "));
  };

  let activeCfg = subsetCfg;
  const h = boot({
    initial: activeCfg,
    load: async () => activeCfg,
    root: workRoot,
    cli: fakeCli,
    version: "0.2.0",
  });

  // 2. Reconcile, acquire both bulk sources, and assemble — selectors pass verbatim.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const diskOwner = await readFile(
    join(storageRoot, ownerKey("hillsborough")),
    "utf8",
  );
  assert.equal(diskOwner, subsetMarker.toString("utf8"));
  assert.doesNotMatch(diskOwner, /RAW001|RAW002/);

  const sourceMsgs = h.sent.filter((m) => m.to === "SourceWorker");
  assert.equal(sourceMsgs.length, 2);
  for (const m of sourceMsgs) await h.invoke(m.to, m.key, m.method, m.input);
  assert.deepEqual(observedPrepareParams.layer_a, { verification_ids: rawIds });
  assert.deepEqual(observedPrepareParams.sales_zip, {
    url: "https://downloads.example.org/sales.zip",
  });

  const asmKey = datasetTrackerKey("12057", "parcels", COMMIT_A);
  for (let i = 0; i < 12; i++) {
    const asmMsg = h.sent.find((m) => m.to === "DatasetAssembler");
    if (!asmMsg) break;
    h.sent.splice(h.sent.indexOf(asmMsg), 1);
    await h.invoke(asmMsg.to, asmMsg.key, asmMsg.method, asmMsg.input);
  }
  assert.deepEqual(observedAssembleParams, { verification_ids: rawIds });
  assert.equal(
    (await h.invoke<{ phase?: string }>("DatasetAssembler", asmKey, "status"))
      ?.phase,
    "done",
  );
  const cleanupMsgs = h.sent.filter((m) => m.to === "InputCleanup");
  assert.ok(cleanupMsgs.length > 0);

  // 3a. Live reload removing verification_ids fails closed without overwriting pinnedPlan.
  h.sent.length = 0;
  activeCfg = normalCfg;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.match(
    (await fleetCounties(h)).hillsborough,
    /^config error:.*verification subset/i,
  );
  assert.equal(h.sent.length, 0);
  const pinnedAfterRemove = await h.invoke<{ fingerprint: string } | null>(
    "HarvestFleet",
    "studio",
    "pinnedPlan",
    "hillsborough",
  );
  assert.equal(
    pinnedAfterRemove?.fingerprint,
    planFingerprint(
      "hillsborough",
      subsetCfg.counties.hillsborough as SharedInputCountyConfig,
    ),
  );

  // 3b. Changing selected IDs fails closed without leaking IDs.
  activeCfg = makeConfig(
    {
      hillsborough: sharedCounty({
        sources: {
          layer_a: { params: { verification_ids: ["RAW001", "RAW999"] } },
          sales_zip: {
            params: { url: "https://downloads.example.org/sales.zip" },
          },
        },
        assembly: {
          parcels: { params: { verification_ids: ["RAW001", "RAW999"] } },
        },
        publish: { enabled: true, dryRun: true },
      }),
    },
    storageRoot,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const afterChange = (await fleetCounties(h)).hillsborough;
  assert.match(afterChange, /^config error:.*verification subset/i);
  assert.doesNotMatch(afterChange, /RAW001|RAW002|RAW999/);
  assert.equal(h.sent.length, 0);

  // 3c. Even if county entry is renamed and owner marker deleted, same Restate fails closed by canonical FIPS.
  await rm(join(storageRoot, ownerKey("hillsborough")), { force: true });
  activeCfg = makeConfig(
    {
      "hillsborough-full": sharedCounty({
        fips: "12057",
        publish: { enabled: true, dryRun: false },
      }),
    },
    storageRoot,
  );
  await h.invoke("HarvestFleet", "studio", "reconcile");
  assert.match(
    (await fleetCounties(h))["hillsborough-full"],
    /^config error:.*verification subset/i,
  );
  assert.equal(h.sent.length, 0);

  // 3d. Fresh Restate restart pointing at storage with subset owner marker fails closed on owner mismatch.
  await writeFile(join(storageRoot, ownerKey("hillsborough")), subsetMarker);
  const hRestart = boot({
    initial: normalCfg,
    root: workRoot,
    cli: fakeCli,
    version: "0.2.0",
  });
  await hRestart.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal((await fleetCounties(hRestart)).hillsborough, "owner mismatch");
  assert.equal(hRestart.sent.length, 0);

  // 3e. Reverse: county-wide run rejects adding verification_ids on same Restate and on fresh Restate with same storage.
  const normalStorage = join(tmp, "normal-storage");
  const normalWork = join(tmp, "normal-work");
  let normalActive = makeConfig(
    {
      hillsborough: sharedCounty({ publish: { enabled: true, dryRun: false } }),
    },
    normalStorage,
  );
  const hNormal = boot({
    initial: normalActive,
    load: async () => normalActive,
    root: normalWork,
    cli: fakeCli,
    version: "0.2.0",
  });
  await hNormal.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    await readFile(join(normalStorage, ownerKey("hillsborough")), "utf8"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  hNormal.sent.length = 0;
  normalActive = makeConfig(
    {
      hillsborough: sharedCounty({
        assembly: { parcels: { params: { verification_ids: rawIds } } },
        publish: { enabled: true, dryRun: true },
      }),
    },
    normalStorage,
  );
  await hNormal.invoke("HarvestFleet", "studio", "reconcile");
  assert.match(
    (await fleetCounties(hNormal)).hillsborough,
    /^config error:.*verification subset/i,
  );
  assert.equal(hNormal.sent.length, 0);

  const hFreshSubset = boot({
    initial: normalActive,
    root: normalWork,
    cli: fakeCli,
    version: "0.2.0",
  });
  await hFreshSubset.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    (await fleetCounties(hFreshSubset)).hillsborough,
    "owner mismatch",
  );
  assert.equal(hFreshSubset.sent.length, 0);

  // 4. Flip during execution: abort InputCleanup on scope flip even if owner marker was rewritten.
  await writeFile(join(storageRoot, ownerKey("hillsborough")), normalMarker);
  activeCfg = normalCfg;
  const cleanupRes = await h.invoke<{ outcome: string }>(
    cleanupMsgs[0].to,
    cleanupMsgs[0].key,
    cleanupMsgs[0].method,
    cleanupMsgs[0].input,
  );
  assert.equal(cleanupRes.outcome, "owner_changed");

  // 5. Storage read errors during verifyCleanupOwner propagate for retry instead of returning owner_changed.
  activeCfg = subsetCfg;
  await rm(join(storageRoot, ownerKey("hillsborough")), { force: true });
  await mkdir(join(storageRoot, ownerKey("hillsborough")), { recursive: true });
  await assert.rejects(() =>
    h.invoke(
      cleanupMsgs[0].to,
      cleanupMsgs[0].key,
      cleanupMsgs[0].method,
      cleanupMsgs[0].input,
    ),
  );
});

test("SharedPublisher locks verification subsets to dry-run, blocks scope promotion across workdir reuse/restart, and aborts live side effects on mid-run flip", async (t) => {
  const tmp = await mkdtemp(join(tmpdir(), "mining-node-verify-pub-"));
  t.after(() => rm(tmp, { recursive: true, force: true }));
  const storageA = join(tmp, "storage-a");
  const workDir = join(tmp, "work");
  const rawIds = ["VERIF100", "VERIF200"];
  const duvalPlan = bulkAssembledPlan("Duval", "12031", {
    zip_a: { mode: "bulk", host: "downloads.example.org" },
    zip_b: { mode: "bulk", host: "downloads.example.org" },
    zip_c: { mode: "bulk", host: "downloads.example.org" },
  });
  const planReport = makePlanReport(duvalPlan);
  const duvalCounty = {
    state: "FL",
    county: "duval",
    scriptCounty: "duval",
    fips: "12031",
  };
  const pubKey = sharedPublisherKey("12031", "County");
  const duvalCfg = (storageRoot: string, overrides: Record<string, unknown>) =>
    makeConfig({ duval: sharedCounty(overrides) }, storageRoot);
  const seed = (
    root: string,
    h: ReturnType<typeof createRuntimeHarness>,
    recordKey: string,
    payload: string,
  ) =>
    seedValidatedOutput({
      root,
      h,
      county: duvalCounty,
      publicationGroup: "County",
      datasetId: "parcels",
      transformId: "county",
      assembler: "by_parcel",
      runId: "asm-1",
      recordKey,
      payload,
    });

  // 1. Subset dry-run builds locally; manual SharedPublisher.run({ dryRun: false }) never uploads or opens an Atlas PR.
  const subsetCfg = duvalCfg(storageA, {
    assembly: { parcels: { params: { verification_ids: rawIds } } },
    publish: { enabled: true, dryRun: true },
  });
  const pubCli1 = fakePublishCli(planReport);
  const atlas1 = fakeAtlas();
  const h1 = boot({
    initial: subsetCfg,
    root: workDir,
    cli: pubCli1.cli,
    atlas: atlas1.atlas,
  });
  await h1.invoke("HarvestFleet", "studio", "reconcile");
  await seed(storageA, h1, "parcel-VERIF100", "sampled-record-1");
  const dryStatus = await h1.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    { dryRun: false },
  );
  assert.equal(dryStatus.stage, "dry-run");
  assert.equal(pubCli1.uploads.length, 0);
  assert.equal(atlas1.proposals.length, 0);

  const scopeRaw = await readFile(
    join(
      workDir,
      "publish-shared",
      "12031",
      "county",
      "verification-scope.json",
    ),
    "utf8",
  );
  assert.doesNotMatch(scopeRaw, /VERIF100|VERIF200/);
  assert.match(
    (JSON.parse(scopeRaw) as { verificationSubset?: string })
      .verificationSubset ?? "",
    /^[0-9a-f]{64}$/,
  );

  // 2. Fresh Restate + fresh storage reusing workDir without verification_ids (dryRun: false) fails closed.
  const pubCli2 = fakePublishCli(planReport);
  const atlas2 = fakeAtlas();
  const h2 = boot({
    initial: duvalCfg(join(tmp, "storage-b"), {
      publish: { enabled: true, dryRun: false },
    }),
    root: workDir,
    cli: pubCli2.cli,
    atlas: atlas2.atlas,
  });
  await h2.invoke("HarvestFleet", "studio", "reconcile");
  const promoteAttempt = await h2.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(promoteAttempt.stage, "blocked");
  assert.match(promoteAttempt.error ?? "", /verification subset/i);
  assert.doesNotMatch(promoteAttempt.error ?? "", /VERIF100|VERIF200/);
  assert.equal(pubCli2.uploads.length, 0);
  assert.equal(atlas2.proposals.length, 0);

  // 3. Reusing workDir with different verification_ids also fails closed.
  const h3 = boot({
    initial: duvalCfg(join(tmp, "storage-c"), {
      assembly: {
        parcels: { params: { verification_ids: ["VERIF100", "VERIF999"] } },
      },
      publish: { enabled: true, dryRun: true },
    }),
    root: workDir,
    cli: fakePublishCli(planReport).cli,
    atlas: fakeAtlas().atlas,
  });
  await h3.invoke("HarvestFleet", "studio", "reconcile");
  const diffSubsetStatus = await h3.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(diffSubsetStatus.stage, "blocked");
  assert.match(diffSubsetStatus.error ?? "", /verification subset/i);
  assert.doesNotMatch(
    diffSubsetStatus.error ?? "",
    /VERIF100|VERIF200|VERIF999/,
  );

  // 4. Reverse: reusing a county-wide publisher work dir (existing catalog.sqlite) for a subset fails closed.
  const fullWork = join(tmp, "full-work");
  const fullStorage = join(tmp, "full-storage");
  const h4 = boot({
    initial: duvalCfg(fullStorage, {
      publish: { enabled: true, dryRun: true },
    }),
    root: fullWork,
    cli: fakePublishCli(planReport).cli,
    atlas: fakeAtlas().atlas,
  });
  await h4.invoke("HarvestFleet", "studio", "reconcile");
  await seed(fullStorage, h4, "parcel-FULL1", "full-record-1");
  assert.equal(
    (
      await h4.invoke<SharedPublisherStatus>(
        "SharedPublisher",
        pubKey,
        "run",
        null,
      )
    ).stage,
    "dry-run",
  );

  const h5 = boot({
    initial: duvalCfg(join(tmp, "subset-reuse-storage"), {
      assembly: { parcels: { params: { verification_ids: rawIds } } },
      publish: { enabled: true, dryRun: true },
    }),
    root: fullWork,
    cli: fakePublishCli(planReport).cli,
    atlas: fakeAtlas().atlas,
  });
  await h5.invoke("HarvestFleet", "studio", "reconcile");
  const reuseFullStatus = await h5.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(reuseFullStatus.stage, "blocked");
  assert.match(reuseFullStatus.error ?? "", /verification subset/i);

  // 5. Legacy adoption guard: subset run refuses to adopt legacy publish-runs/<entry>/<groupKey>.
  const legacyWork = join(tmp, "legacy-work");
  await mkdir(
    join(legacyWork, "publish-runs", "duval", "county", "validated"),
    {
      recursive: true,
    },
  );
  await writeFile(
    join(legacyWork, "publish-runs", "duval", "county", "state.json"),
    JSON.stringify({ cids: [] }),
  );
  const h6 = boot({
    initial: duvalCfg(join(tmp, "legacy-storage"), {
      assembly: { parcels: { params: { verification_ids: rawIds } } },
      publish: { enabled: true, dryRun: true },
    }),
    root: legacyWork,
    cli: fakePublishCli(planReport).cli,
    atlas: fakeAtlas().atlas,
  });
  await h6.invoke("HarvestFleet", "studio", "reconcile");
  const legacyBlocked = await h6.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(legacyBlocked.stage, "blocked");
  assert.match(legacyBlocked.error ?? "", /legacy/i);

  // 6 & 7. Side-effect guards across mid-run flip before upload and before Atlas PR proposal.
  for (const stepName of ["upload-artifacts", "propose-pr"] as const) {
    const stepWork = join(tmp, `flip-${stepName}-work`);
    const stepStorage = join(tmp, `flip-${stepName}-storage`);
    let flipCfg = duvalCfg(stepStorage, {
      publish: { enabled: true, dryRun: false },
    });
    const pubCliFlip = fakePublishCli(planReport);
    const atlasFlip = fakeAtlas();
    const hFlip = boot({
      initial: flipCfg,
      load: async () => flipCfg,
      root: stepWork,
      cli: pubCliFlip.cli,
      atlas: atlasFlip.atlas,
      hooks: {
        beforeRun: (_svc, _key, name) => {
          if (name === stepName) {
            flipCfg = duvalCfg(stepStorage, {
              assembly: { parcels: { params: { verification_ids: rawIds } } },
              publish: { enabled: true, dryRun: true },
            });
          }
        },
      },
    });
    await hFlip.invoke("HarvestFleet", "studio", "reconcile");
    await seed(stepStorage, hFlip, `parcel-${stepName}`, `live-${stepName}`);
    const flipStatus = await hFlip.invoke<SharedPublisherStatus>(
      "SharedPublisher",
      pubKey,
      "run",
      null,
    );
    assert.equal(flipStatus.stage, "idle");
    if (stepName === "upload-artifacts")
      assert.equal(pubCliFlip.uploads.length, 0);
    assert.equal(atlasFlip.proposals.length, 0);
  }
});
