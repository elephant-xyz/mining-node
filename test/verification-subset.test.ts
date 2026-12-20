import assert from "node:assert/strict";
import { createHash } from "node:crypto";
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
import { services } from "../src/services.ts";
import {
  ownerKey,
  ownerMarker,
  sharedPublisherKey,
  type SharedPublisherStatus,
} from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  createRuntimeHarness,
  fakeAtlas,
  fakePublishCli,
  openGate,
  seedValidatedOutput,
  type ServiceDef,
} from "./shared-input-harness.ts";

const makeConfig = (counties: Record<string, unknown>) =>
  readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: {
        provider: "filesystem",
        root: "/tmp/verification-subset-test",
      },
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

test("validates bounded verification_ids centrally, requires explicit dry-run, preserves selectors, and never leaks raw IDs in errors", () => {
  // 1. Assembly-only subset (e.g. full ZIP inputs filtered in assembly) with explicit publish.dryRun: true.
  const duvalIds = ["000001", "A1B2c3", "9".repeat(32)];
  const assemblyOnlyCfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcels: {
          params: { tax_year: 2026, verification_ids: duvalIds },
        },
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
  // Serialized config round-trips identically.
  assert.deepEqual(
    readConfig(JSON.stringify(assemblyOnlyCfg)),
    assemblyOnlyCfg,
  );

  // 2. Matching sources + assembly sets (different order allowed; exact arrays preserved per target; unfiltered sibling source allowed).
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
      assembly: {
        parcels: { params: { verification_ids: maxIds } },
      },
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

  // 3. Normal county without verification_ids remains unchanged (publish optional, dryRun: false allowed).
  const normal = makeConfig({
    duval: sharedCounty({
      assembly: { parcels: { params: { tax_year: 2026 } } },
      publish: { enabled: true, dryRun: false, allowReplace: true },
    }),
  });
  assert.equal(normal.counties.duval.publish?.dryRun, false);
  assert.equal(normal.counties.duval.publish?.allowReplace, true);

  // 4. Reject ambiguous county-level params.verification_ids (even when disabled or matching).
  assert.throws(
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
    (err: unknown) => {
      assert.ok(err instanceof Error);
      assert.match(err.message, /county params/i);
      assert.doesNotMatch(err.message, /SECRETID1/);
      return true;
    },
  );

  // 5. Reject source verification_ids with no matching assembly verification_ids.
  assert.throws(
    () =>
      makeConfig({
        hillsborough: sharedCounty({
          sources: { layer_a: { params: { verification_ids: ["SECRETID2"] } } },
          publish: { enabled: true, dryRun: true },
        }),
      }),
    (err: unknown) => {
      assert.ok(err instanceof Error);
      assert.match(err.message, /matching assembly/i);
      assert.doesNotMatch(err.message, /SECRETID2/);
      return true;
    },
  );

  // 6. Reject mismatched sets across sources and assembly (without leaking raw IDs).
  assert.throws(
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
    (err: unknown) => {
      assert.ok(err instanceof Error);
      assert.match(err.message, /identical/i);
      assert.doesNotMatch(err.message, /SECRETALPHA|SECRETBETA|SECRETGAMMA/);
      return true;
    },
  );

  // 7. Reject malformed selector arrays (empty, >25, duplicates, non-string, empty string, >32 chars, non-alnum, non-array).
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
    assert.throws(
      () =>
        makeConfig({
          duval: sharedCounty({
            assembly: { parcels: { params: { verification_ids: bad } } },
            publish: { enabled: true, dryRun: true },
          }),
        }),
      (err: unknown) => {
        assert.ok(err instanceof Error);
        assert.match(err.message, /verification_ids/i);
        assert.doesNotMatch(
          err.message,
          /SECRETRAW|DUP01|BAD-DASH|BAD_UNDER|BAD SPACE|BAD\.DOT|café1/,
        );
        return true;
      },
    );
  }

  // 8. Require explicit publish.dryRun: true and forbid publish.allowReplace: true (even when disabled or publish omitted).
  const badPublishes: Record<string, unknown>[] = [
    {}, // publish omitted
    { publish: { enabled: true } }, // implicit dryRun default is not explicit
    { publish: { enabled: false } }, // implicit dryRun default is not explicit
    { publish: { enabled: true, dryRun: false } },
    { publish: { enabled: false, dryRun: false } },
    { publish: { enabled: true, dryRun: true, allowReplace: true } },
    { publish: { enabled: false, dryRun: true, allowReplace: true } },
  ];
  for (const extra of badPublishes) {
    assert.throws(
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
      (err: unknown) => {
        assert.ok(err instanceof Error);
        assert.match(err.message, /dryRun/i);
        assert.doesNotMatch(err.message, /PARCEL1/);
        return true;
      },
    );
  }
});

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
    transforms: {
      county: { dataset: "parcels" },
      tax: { dataset: "parcels" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
  };
}

test("binds verification subset digest into planFingerprint without raw selectors and enforces planned assembly alignment", async () => {
  const normalCfg = makeConfig({
    duval: sharedCounty({ publish: { enabled: true, dryRun: true } }),
  });
  const normalCounty = normalCfg.counties.duval as SharedInputCountyConfig;
  const normalFp = planFingerprint("duval", normalCounty);
  assert.deepEqual(JSON.parse(normalFp), [
    "FL",
    "duval",
    "12031",
    ["County", "Tax"],
    1,
  ]);

  const subsetACfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcels: { params: { verification_ids: ["SECRET01", "SECRET02"] } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });
  const subsetAReorderedCfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcels: { params: { verification_ids: ["SECRET02", "SECRET01"] } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });
  const subsetBCfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcels: { params: { verification_ids: ["SECRET01", "SECRET03"] } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });

  const fpA = planFingerprint(
    "duval",
    subsetACfg.counties.duval as SharedInputCountyConfig,
  );
  const fpAReordered = planFingerprint(
    "duval",
    subsetAReorderedCfg.counties.duval as SharedInputCountyConfig,
  );
  const fpB = planFingerprint(
    "duval",
    subsetBCfg.counties.duval as SharedInputCountyConfig,
  );

  assert.notEqual(fpA, normalFp);
  assert.equal(fpA, fpAReordered);
  assert.notEqual(fpA, fpB);
  assert.doesNotMatch(fpA, /SECRET01|SECRET02/);
  const parsedFpA = JSON.parse(fpA) as unknown[];
  assert.equal(parsedFpA.length, 6);
  assert.match(String(parsedFpA[5]), /^[0-9a-f]{64}$/);

  // Assembly-only plan (3 full bulk ZIPs + assembly.parcels verification_ids) passes.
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

  // Matching ArcGIS sources + unfiltered sales ZIP + assembly.parcels passes.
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

  // Reject assembly verification_ids targeting unknown dataset (e.g. typo).
  const typoAssemblyCfg = makeConfig({
    duval: sharedCounty({
      assembly: {
        parcel: { params: { verification_ids: ["SECRET01"] } },
      },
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

  // Reject source verification_ids when source is not in the planned graph.
  const unknownSourceCfg = makeConfig({
    hillsborough: sharedCounty({
      sources: {
        missing_layer: { params: { verification_ids: ["SECRET01"] } },
      },
      assembly: {
        parcels: { params: { verification_ids: ["SECRET01"] } },
      },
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

  // Reject source verification_ids feeding a planned dataset that lacks assembly verification_ids.
  const mixedPlan: CountyPlan = {
    version: 1,
    configCommit: COMMIT_A,
    state: "FL",
    county: "Hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
    dataGroups: ["County", "Tax"],
    sources: {
      layer_a: { mode: "bulk", host: "services.example.org" },
      layer_b: { mode: "bulk", host: "services.example.org" },
    },
    datasets: {
      raw_pass: { sources: ["layer_a"] },
      parcels: { sources: ["layer_a", "layer_b"], assemble: "by_parcel" },
    },
    transforms: {
      county: { dataset: "raw_pass" },
      tax: { dataset: "parcels" },
    },
    publications: { County: ["county"], Tax: ["tax"] },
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

function zipBytes(name: string, body: string): Buffer {
  const z = new AdmZip();
  z.addFile(name, Buffer.from(body));
  return z.toBuffer();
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

test("binds subset scope into ownerMarker and fails closed across reload, restart, rename, and mid-execution flips while passing selectors unchanged", async (t) => {
  const tmp = await mkdtemp(join(tmpdir(), "mining-node-verify-subset-"));
  t.after(() => rm(tmp, { recursive: true, force: true }));
  const storageRoot = join(tmp, "storage");
  const workRoot = join(tmp, "work");
  const rawIds = ["RAW001", "RAW002"];

  const buildCfg = (counties: Record<string, unknown>): Config =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: storageRoot },
        counties,
      }),
    );

  // 1. ownerMarker stays byte-for-byte unchanged for normal counties and stores only a digest for subset counties.
  const normalCfg = buildCfg({
    hillsborough: sharedCounty({ publish: { enabled: true, dryRun: false } }),
  });
  const subsetCfg = buildCfg({
    hillsborough: sharedCounty({
      sources: {
        layer_a: { params: { verification_ids: rawIds } },
        sales_zip: {
          params: { url: "https://downloads.example.org/sales.zip" },
        },
      },
      assembly: {
        parcels: { params: { verification_ids: rawIds } },
      },
      publish: { enabled: true, dryRun: true },
    }),
  });
  const normalMarker = ownerMarker(normalCfg.counties.hillsborough);
  const subsetMarker = ownerMarker(subsetCfg.counties.hillsborough);
  assert.equal(
    normalMarker.toString("utf8"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  assert.notEqual(subsetMarker.toString("utf8"), normalMarker.toString("utf8"));
  assert.doesNotMatch(subsetMarker.toString("utf8"), /RAW001|RAW002/);
  const parsedMarker = JSON.parse(subsetMarker.toString("utf8")) as {
    nodeId: string;
    generation: number;
    verificationSubset?: string;
  };
  assert.match(parsedMarker.verificationSubset ?? "", /^[0-9a-f]{64}$/);

  const hillsPlan = bulkAssembledPlan("Hillsborough", "12057", {
    layer_a: { mode: "bulk", host: "services.example.org" },
    sales_zip: { mode: "bulk", host: "downloads.example.org" },
  });

  const observedPrepareParams: Record<string, unknown> = {};
  let observedAssembleParams: unknown;
  const fakeCli = async (args: string[]) => {
    if (args[0] === "prepare" && args.includes("--plan"))
      return { ok: true, report: makePlanReport(hillsPlan) };
    if (args[0] === "prepare" && args[1] === "fetch") {
      const sourceId = args[args.indexOf("--source") + 1];
      const paramsIdx = args.indexOf("--params");
      observedPrepareParams[sourceId] =
        paramsIdx >= 0
          ? JSON.parse(await readFile(args[paramsIdx + 1], "utf8"))
          : {};
      const outPath = args[args.indexOf("--output-zip") + 1];
      await writeFile(
        outPath,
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
      const outDir = args[args.indexOf("--output") + 1];
      const recKey = "parcel-RAW001";
      const digest = createHash("sha256").update(recKey).digest("hex");
      const rel = `records/${digest.slice(0, 2)}/${digest}.zip`;
      const abs = join(outDir, rel);
      await mkdir(join(outDir, "records", digest.slice(0, 2)), {
        recursive: true,
      });
      const payload = zipBytes("parcel.json", `{"id":"RAW001"}`);
      await writeFile(abs, payload);
      const manifest = JSON.parse(
        await readFile(args[args.indexOf("--inputs") + 1], "utf8"),
      ) as {
        inputs: {
          source_id: string;
          key: string;
          ref?: string;
          sha256: string;
        }[];
      };
      const line = JSON.stringify({
        record_key: recKey,
        archive: rel,
        archive_sha256: createHash("sha256").update(payload).digest("hex"),
        captures: manifest.inputs.length,
        sources: manifest.inputs.map((i) => ({
          source_id: i.source_id,
          key: i.key,
          ref: i.ref ?? null,
          sha256: i.sha256,
        })),
      });
      await writeFile(join(outDir, "index.jsonl"), line + "\n");
      return {
        ok: true,
        report: {
          command: "prepare",
          operation: "assemble",
          config_commit: COMMIT_A,
          input: { state: "FL", county: "hillsborough", dataset: "parcels" },
          script: {
            step: "assemble",
            assembler: "by_parcel",
            state: "FL",
            county: "hillsborough",
            commit: COMMIT_A,
          },
          count: 1,
          sources: { layer_a: 1, sales_zip: 1 },
        },
      };
    }
    throw Error("Unexpected CLI call: " + args.join(" "));
  };

  let activeCfg = subsetCfg;
  const svc = services(
    activeCfg,
    "http://127.0.0.1:18080",
    async () => activeCfg,
    {
      root: workRoot,
      gate: openGate,
      resolve: async () => ({ cli: fakeCli, version: "0.2.0" }),
    },
  );
  const h = createRuntimeHarness(svc.definitions as unknown as ServiceDef[]);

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

  // Drain assembly (stage -> stage -> manifest -> assemble -> commit -> ack -> done).
  const asmKey = datasetTrackerKey("12057", "parcels", COMMIT_A);
  for (let i = 0; i < 12; i++) {
    const asmMsg = h.sent.find((m) => m.to === "DatasetAssembler");
    if (!asmMsg) break;
    h.sent.splice(h.sent.indexOf(asmMsg), 1);
    await h.invoke(asmMsg.to, asmMsg.key, asmMsg.method, asmMsg.input);
  }
  assert.deepEqual(observedAssembleParams, { verification_ids: rawIds });
  const asmStatus = await h.invoke<{ phase?: string }>(
    "DatasetAssembler",
    asmKey,
    "status",
  );
  assert.equal(asmStatus?.phase, "done");
  const cleanupMsgs = h.sent.filter((m) => m.to === "InputCleanup");
  assert.ok(
    cleanupMsgs.length > 0,
    "expected InputCleanup dispatched after assembly ack",
  );

  // 3a. Live reload removing verification_ids (even with dryRun: false) fails closed without overwriting pinnedPlan.
  h.sent.length = 0;
  activeCfg = normalCfg;
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const afterRemove = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  assert.match(
    afterRemove.counties.hillsborough,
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

  // 3b. Changing selected IDs fails closed on same Restate without leaking new or old IDs.
  activeCfg = buildCfg({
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
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const afterChange = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  assert.match(
    afterChange.counties.hillsborough,
    /^config error:.*verification subset/i,
  );
  assert.doesNotMatch(
    afterChange.counties.hillsborough,
    /RAW001|RAW002|RAW999/,
  );
  assert.equal(h.sent.length, 0);

  // 3c. Even if county entry is renamed and owner marker deleted, same Restate fails closed by canonical FIPS!
  await rm(join(storageRoot, ownerKey("hillsborough")), { force: true });
  activeCfg = buildCfg({
    "hillsborough-full": sharedCounty({
      fips: "12057",
      publish: { enabled: true, dryRun: false },
    }),
  });
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const afterRename = await h.invoke<{ counties: Record<string, string> }>(
    "HarvestFleet",
    "studio",
    "status",
  );
  assert.match(
    afterRename.counties["hillsborough-full"],
    /^config error:.*verification subset/i,
  );
  assert.equal(h.sent.length, 0);

  // 3d. Fresh Restate restart pointing at storage with subset owner marker fails closed on owner mismatch when subset removed.
  await writeFile(join(storageRoot, ownerKey("hillsborough")), subsetMarker);
  let restartCfg = normalCfg;
  const restartSvc = services(
    restartCfg,
    "http://127.0.0.1:18080",
    async () => restartCfg,
    {
      root: workRoot,
      gate: openGate,
      resolve: async () => ({ cli: fakeCli, version: "0.2.0" }),
    },
  );
  const hRestart = createRuntimeHarness(
    restartSvc.definitions as unknown as ServiceDef[],
  );
  await hRestart.invoke("HarvestFleet", "studio", "reconcile");
  const restartStatus = await hRestart.invoke<{
    counties: Record<string, string>;
  }>("HarvestFleet", "studio", "status");
  assert.equal(restartStatus.counties.hillsborough, "owner mismatch");
  assert.equal(hRestart.sent.length, 0);

  // 3e. Reverse: fresh Restate with subset config pointing at county-wide storage owner marker fails closed!
  const normalStorage = join(tmp, "normal-storage");
  const normalWork = join(tmp, "normal-work");
  let normalActive = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: normalStorage },
      counties: {
        hillsborough: sharedCounty({
          publish: { enabled: true, dryRun: false },
        }),
      },
    }),
  );
  const normalSvc = services(
    normalActive,
    "http://127.0.0.1:18080",
    async () => normalActive,
    {
      root: normalWork,
      gate: openGate,
      resolve: async () => ({ cli: fakeCli, version: "0.2.0" }),
    },
  );
  const hNormal = createRuntimeHarness(
    normalSvc.definitions as unknown as ServiceDef[],
  );
  await hNormal.invoke("HarvestFleet", "studio", "reconcile");
  assert.equal(
    await readFile(join(normalStorage, ownerKey("hillsborough")), "utf8"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );
  // Now add verification_ids on same Restate -> fails closed!
  hNormal.sent.length = 0;
  normalActive = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: normalStorage },
      counties: {
        hillsborough: sharedCounty({
          assembly: { parcels: { params: { verification_ids: rawIds } } },
          publish: { enabled: true, dryRun: true },
        }),
      },
    }),
  );
  await hNormal.invoke("HarvestFleet", "studio", "reconcile");
  const afterAddSubset = await hNormal.invoke<{
    counties: Record<string, string>;
  }>("HarvestFleet", "studio", "status");
  assert.match(
    afterAddSubset.counties.hillsborough,
    /^config error:.*verification subset/i,
  );
  assert.equal(hNormal.sent.length, 0);

  // And on a fresh Restate pointing at normalStorage with subset config -> owner mismatch!
  const hFreshSubset = createRuntimeHarness(
    services(normalActive, "http://127.0.0.1:18080", async () => normalActive, {
      root: normalWork,
      gate: openGate,
      resolve: async () => ({ cli: fakeCli, version: "0.2.0" }),
    }).definitions as unknown as ServiceDef[],
  );
  await hFreshSubset.invoke("HarvestFleet", "studio", "reconcile");
  const freshSubsetStatus = await hFreshSubset.invoke<{
    counties: Record<string, string>;
  }>("HarvestFleet", "studio", "status");
  assert.equal(freshSubsetStatus.counties.hillsborough, "owner mismatch");
  assert.equal(hFreshSubset.sent.length, 0);

  // 4. Flip during execution: abort InputCleanup if config flipped out of subset scope before deletion.
  // Even if the storage owner marker was externally rewritten to match normalCfg, the subset cleanup request aborts.
  await writeFile(join(storageRoot, ownerKey("hillsborough")), normalMarker);
  activeCfg = normalCfg;
  const cleanupRes = await h.invoke<{ outcome: string }>(
    cleanupMsgs[0].to,
    cleanupMsgs[0].key,
    cleanupMsgs[0].method,
    cleanupMsgs[0].input,
  );
  assert.equal(cleanupRes.outcome, "owner_changed");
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
  const duvalCounty = {
    state: "FL",
    county: "duval",
    scriptCounty: "duval",
    fips: "12031",
  };
  const pubKey = sharedPublisherKey("12031", "County");

  const makeCfg = (
    storageRoot: string,
    countyOverrides: Record<string, unknown>,
  ): Config =>
    readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: storageRoot },
        counties: { duval: sharedCounty(countyOverrides) },
      }),
    );

  // 1. Subset dry-run builds locally; even manual SharedPublisher.run({ dryRun: false }) never uploads or opens an Atlas PR.
  const subsetCfg = makeCfg(storageA, {
    assembly: { parcels: { params: { verification_ids: rawIds } } },
    publish: { enabled: true, dryRun: true },
  });
  const pubCli1 = fakePublishCli(makePlanReport(duvalPlan));
  const atlas1 = fakeAtlas();
  const h1 = createRuntimeHarness(
    services(subsetCfg, "http://127.0.0.1:18080", async () => subsetCfg, {
      root: workDir,
      gate: openGate,
      resolve: async () => ({ cli: pubCli1.cli, version: "2.11.0-test" }),
      atlas: atlas1.atlas,
    }).definitions as unknown as ServiceDef[],
  );
  await h1.invoke("HarvestFleet", "studio", "reconcile");
  await seedValidatedOutput({
    root: storageA,
    h: h1,
    county: duvalCounty,
    publicationGroup: "County",
    datasetId: "parcels",
    transformId: "county",
    assembler: "by_parcel",
    runId: "asm-1",
    recordKey: "parcel-VERIF100",
    payload: "sampled-record-1",
  });
  const dryStatus = await h1.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    { dryRun: false },
  );
  assert.equal(dryStatus.stage, "dry-run");
  assert.equal(pubCli1.uploads.length, 0);
  assert.equal(atlas1.proposals.length, 0);

  // Scope marker in publisher work dir stores only the digest (no raw IDs).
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

  // 2. Fresh Restate + fresh storage reusing the SAME working directory WITHOUT verification_ids (dryRun: false)
  // MUST fail closed and NEVER promote sampled catalog.sqlite slots to live Atlas!
  const storageB = join(tmp, "storage-b");
  const liveCfg = makeCfg(storageB, {
    publish: { enabled: true, dryRun: false },
  });
  const pubCli2 = fakePublishCli(makePlanReport(duvalPlan));
  const atlas2 = fakeAtlas();
  const h2 = createRuntimeHarness(
    services(liveCfg, "http://127.0.0.1:18080", async () => liveCfg, {
      root: workDir,
      gate: openGate,
      resolve: async () => ({ cli: pubCli2.cli, version: "2.11.0-test" }),
      atlas: atlas2.atlas,
    }).definitions as unknown as ServiceDef[],
  );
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

  // 3. Reusing the SAME work dir with DIFFERENT verification_ids also fails closed.
  const storageC = join(tmp, "storage-c");
  const subset2Cfg = makeCfg(storageC, {
    assembly: {
      parcels: { params: { verification_ids: ["VERIF100", "VERIF999"] } },
    },
    publish: { enabled: true, dryRun: true },
  });
  const pubCli3 = fakePublishCli(makePlanReport(duvalPlan));
  const atlas3 = fakeAtlas();
  const h3 = createRuntimeHarness(
    services(subset2Cfg, "http://127.0.0.1:18080", async () => subset2Cfg, {
      root: workDir,
      gate: openGate,
      resolve: async () => ({ cli: pubCli3.cli, version: "2.11.0-test" }),
      atlas: atlas3.atlas,
    }).definitions as unknown as ServiceDef[],
  );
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

  // 4. Reverse: reusing a county-wide publisher work dir (existing catalog.sqlite, no scope marker) for a subset fails closed.
  const fullWork = join(tmp, "full-work");
  const fullStorage = join(tmp, "full-storage");
  const fullCfg = makeCfg(fullStorage, {
    publish: { enabled: true, dryRun: true },
  });
  const pubCli4 = fakePublishCli(makePlanReport(duvalPlan));
  const h4 = createRuntimeHarness(
    services(fullCfg, "http://127.0.0.1:18080", async () => fullCfg, {
      root: fullWork,
      gate: openGate,
      resolve: async () => ({ cli: pubCli4.cli, version: "2.11.0-test" }),
      atlas: fakeAtlas().atlas,
    }).definitions as unknown as ServiceDef[],
  );
  await h4.invoke("HarvestFleet", "studio", "reconcile");
  await seedValidatedOutput({
    root: fullStorage,
    h: h4,
    county: duvalCounty,
    publicationGroup: "County",
    datasetId: "parcels",
    transformId: "county",
    assembler: "by_parcel",
    runId: "asm-1",
    recordKey: "parcel-FULL1",
    payload: "full-record-1",
  });
  const fullDry = await h4.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(fullDry.stage, "dry-run");

  // Fresh Restate + fresh storage with subset reusing fullWork fails closed!
  const subsetReuseStorage = join(tmp, "subset-reuse-storage");
  const subsetReuseCfg = makeCfg(subsetReuseStorage, {
    assembly: { parcels: { params: { verification_ids: rawIds } } },
    publish: { enabled: true, dryRun: true },
  });
  const h5 = createRuntimeHarness(
    services(
      subsetReuseCfg,
      "http://127.0.0.1:18080",
      async () => subsetReuseCfg,
      {
        root: fullWork,
        gate: openGate,
        resolve: async () => ({
          cli: fakePublishCli(makePlanReport(duvalPlan)).cli,
          version: "2.11.0-test",
        }),
        atlas: fakeAtlas().atlas,
      },
    ).definitions as unknown as ServiceDef[],
  );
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
  const legacyStorage = join(tmp, "legacy-storage");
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
  const legacySubCfg = makeCfg(legacyStorage, {
    assembly: { parcels: { params: { verification_ids: rawIds } } },
    publish: { enabled: true, dryRun: true },
  });
  const h6 = createRuntimeHarness(
    services(legacySubCfg, "http://127.0.0.1:18080", async () => legacySubCfg, {
      root: legacyWork,
      gate: openGate,
      resolve: async () => ({
        cli: fakePublishCli(makePlanReport(duvalPlan)).cli,
        version: "2.11.0-test",
      }),
      atlas: fakeAtlas().atlas,
    }).definitions as unknown as ServiceDef[],
  );
  await h6.invoke("HarvestFleet", "studio", "reconcile");
  const legacyBlocked = await h6.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(legacyBlocked.stage, "blocked");
  assert.match(legacyBlocked.error ?? "", /legacy/i);

  // 6. Side-effect guard across mid-run flip: flipping a live run to subset before upload aborts with zero uploads & zero PRs.
  const flipWork = join(tmp, "flip-work");
  const flipStorage = join(tmp, "flip-storage");
  let flipCfg = makeCfg(flipStorage, {
    publish: { enabled: true, dryRun: false },
  });
  const pubCliFlip = fakePublishCli(makePlanReport(duvalPlan));
  const atlasFlip = fakeAtlas();
  const hFlip = createRuntimeHarness(
    services(flipCfg, "http://127.0.0.1:18080", async () => flipCfg, {
      root: flipWork,
      gate: openGate,
      resolve: async () => ({ cli: pubCliFlip.cli, version: "2.11.0-test" }),
      atlas: atlasFlip.atlas,
    }).definitions as unknown as ServiceDef[],
    {
      beforeRun: (_svc, _key, name) => {
        if (name === "upload-artifacts") {
          flipCfg = makeCfg(flipStorage, {
            assembly: { parcels: { params: { verification_ids: rawIds } } },
            publish: { enabled: true, dryRun: true },
          });
        }
      },
    },
  );
  await hFlip.invoke("HarvestFleet", "studio", "reconcile");
  await seedValidatedOutput({
    root: flipStorage,
    h: hFlip,
    county: duvalCounty,
    publicationGroup: "County",
    datasetId: "parcels",
    transformId: "county",
    assembler: "by_parcel",
    runId: "asm-1",
    recordKey: "parcel-LIVE1",
    payload: "live-record-1",
  });
  const flipStatus = await hFlip.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(flipStatus.stage, "idle");
  assert.equal(pubCliFlip.uploads.length, 0);
  assert.equal(atlasFlip.proposals.length, 0);

  // 7. Side-effect guard right before Atlas PR proposal: flipping a live run to subset before propose-pr opens zero PRs.
  const flipProposeWork = join(tmp, "flip-propose-work");
  const flipProposeStorage = join(tmp, "flip-propose-storage");
  let flipProposeCfg = makeCfg(flipProposeStorage, {
    publish: { enabled: true, dryRun: false },
  });
  const pubCliPropose = fakePublishCli(makePlanReport(duvalPlan));
  const atlasPropose = fakeAtlas();
  const hFlipPropose = createRuntimeHarness(
    services(
      flipProposeCfg,
      "http://127.0.0.1:18080",
      async () => flipProposeCfg,
      {
        root: flipProposeWork,
        gate: openGate,
        resolve: async () => ({
          cli: pubCliPropose.cli,
          version: "2.11.0-test",
        }),
        atlas: atlasPropose.atlas,
      },
    ).definitions as unknown as ServiceDef[],
    {
      beforeRun: (_svc, _key, name) => {
        if (name === "propose-pr") {
          flipProposeCfg = makeCfg(flipProposeStorage, {
            assembly: { parcels: { params: { verification_ids: rawIds } } },
            publish: { enabled: true, dryRun: true },
          });
        }
      },
    },
  );
  await hFlipPropose.invoke("HarvestFleet", "studio", "reconcile");
  await seedValidatedOutput({
    root: flipProposeStorage,
    h: hFlipPropose,
    county: duvalCounty,
    publicationGroup: "County",
    datasetId: "parcels",
    transformId: "county",
    assembler: "by_parcel",
    runId: "asm-1",
    recordKey: "parcel-LIVE2",
    payload: "live-record-2",
  });
  const flipProposeStatus = await hFlipPropose.invoke<SharedPublisherStatus>(
    "SharedPublisher",
    pubKey,
    "run",
    null,
  );
  assert.equal(flipProposeStatus.stage, "idle");
  assert.equal(atlasPropose.proposals.length, 0);
});
