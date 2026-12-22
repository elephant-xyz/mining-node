import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
  access,
  link,
  lstat,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test } from "node:test";
import {
  createArtifactStore,
  createDirFsyncer,
  StagedArtifactError,
} from "../src/artifact-store.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import { openCountyDb } from "../src/county-db.ts";
import { records } from "../src/county-schema.ts";
import {
  assembledArchiveKey,
  assembledArtifactKey,
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  sourceArchiveKey,
  sourceArtifactKey,
  transformArtifactKey,
  transformOutputKey,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import {
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  markCountyMigrated,
  openGate,
  pinalConfig,
  pinalPlan,
  type ServiceDef,
} from "./shared-input-harness.ts";

const sha256 = (data: Uint8Array | string) =>
  createHash("sha256").update(data).digest("hex");

test("filesystem artifact store commits a source archive once with a safe key, replays idempotently, and materializes after local staging loss", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-fs-"));
  const storageRoot = join(root, "storage");
  const stagingDir = join(root, "prepare-sources");
  const workspaceDir = join(root, "consumer-work");
  t.after(() => rm(root, { recursive: true, force: true }));

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const payload = Buffer.from("PK\x03\x04fake-zip-payload-00123-45");
  const stagedFile = join(stagingDir, "0001.zip");
  await mkdir(stagingDir, { recursive: true });
  await writeFile(stagedFile, payload);

  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-abc123/../../raw-run",
    recordIndex: 1,
  };
  const expectedArchiveId = sourceArchiveKey(params);
  const expectedKey = sourceArtifactKey(params);

  assert.equal(
    expectedKey,
    `artifacts/v1/04021/${COMMIT_A}/sources/assessor/${expectedArchiveId}.zip`,
  );
  assert.ok(!expectedKey.includes("raw-run"));
  assert.ok(!expectedKey.includes(".."));

  const first = await store.putSourceArchive(params, stagedFile);
  assert.equal(first.created, true);
  assert.deepEqual(first.archive, {
    kind: "storage",
    location: expectedKey,
    sha256: sha256(payload),
    bytes: payload.length,
  });

  const replay = await store.putSourceArchive(params, stagedFile);
  assert.equal(replay.created, false);
  assert.deepEqual(replay.archive, first.archive);

  await rm(stagingDir, { recursive: true, force: true });

  const dest = join(workspaceDir, "nested", "input.zip");
  const mat = await store.materialize(first.archive, dest);
  assert.deepEqual(mat, {
    path: dest,
    sha256: sha256(payload),
    bytes: payload.length,
  });
  assert.deepEqual(await readFile(dest), payload);
});

test("filesystem store rejects conflicting writes, empty files, missing or corrupt artifacts, symlink escapes, and isolates county/revision/source", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-fs-edge-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  const work = join(root, "work");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });
  await mkdir(work, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const fileA = join(staging, "a.zip");
  const fileB = join(staging, "b.zip");
  const emptyFile = join(staging, "empty.zip");
  const payloadA = Buffer.from("evidence-A-0001");
  const payloadB = Buffer.from("evidence-B-9999");
  await writeFile(fileA, payloadA);
  await writeFile(fileB, payloadB);
  await writeFile(emptyFile, Buffer.alloc(0));

  const baseParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "2026-12-01-backfill-initial",
    recordIndex: 1,
  };

  await assert.rejects(store.putSourceArchive(baseParams, emptyFile), /empty/i);

  const committed = await store.putSourceArchive(baseParams, fileA);
  await assert.rejects(store.putSourceArchive(baseParams, fileB), /conflict/i);
  const storedPath = join(storageRoot, committed.archive.location);
  assert.deepEqual(await readFile(storedPath), payloadA);

  const otherRev = await store.putSourceArchive(
    { ...baseParams, configCommit: COMMIT_B },
    fileB,
  );
  const otherCounty = await store.putSourceArchive(
    { ...baseParams, fips: "06067" },
    fileB,
  );
  const otherSource = await store.putSourceArchive(
    { ...baseParams, sourceId: "permits_services5" },
    fileB,
  );
  assert.equal(
    new Set([
      committed.archive.location,
      otherRev.archive.location,
      otherCounty.archive.location,
      otherSource.archive.location,
    ]).size,
    4,
  );

  const missingDest = join(work, "missing.zip");
  await assert.rejects(
    store.materialize(
      {
        kind: "storage",
        location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/s-${"0".repeat(64)}.zip`,
        sha256: sha256(payloadA),
        bytes: payloadA.length,
      },
      missingDest,
    ),
    /missing artifact/i,
  );
  await assert.rejects(access(missingDest));

  const sentinelDest = join(work, "existing.zip");
  await writeFile(sentinelDest, "keep-me");
  await writeFile(storedPath, Buffer.from("evidence-X-0001"));
  await assert.rejects(
    store.materialize(committed.archive, sentinelDest),
    /corrupt|integrity/i,
  );
  assert.equal(await readFile(sentinelDest, "utf8"), "keep-me");

  await writeFile(storedPath, Buffer.from("short"));
  await assert.rejects(
    store.materialize(committed.archive, sentinelDest),
    /corrupt|integrity/i,
  );
  await writeFile(storedPath, Buffer.concat([payloadA, Buffer.from("extra")]));
  await assert.rejects(
    store.materialize(committed.archive, sentinelDest),
    /corrupt|size/i,
  );
  assert.equal(await readFile(sentinelDest, "utf8"), "keep-me");
  assert.deepEqual(
    (await readdir(work)).filter((f) => f.startsWith(".materialize-")),
    [],
  );

  for (const badKey of [
    "../outside.zip",
    "/etc/passwd",
    "documents/FL/orange/2026/1/document.pdf",
    "artifacts/v1/04021/../escape.zip",
    "artifacts/v1/04021/.artifact-tmp.zip",
    `artifacts/v1/04021/${COMMIT_A}/sources/assessor/bad\\key.zip`,
  ]) {
    await assert.rejects(
      store.materialize(
        {
          kind: "storage",
          location: badKey,
          sha256: sha256(payloadA),
          bytes: payloadA.length,
        },
        join(work, "bad.zip"),
      ),
      /invalid storage archive reference/i,
    );
  }

  const outside = join(root, "outside");
  await mkdir(outside, { recursive: true });
  await writeFile(join(outside, "secret.zip"), payloadA);
  const linkDir = join(
    storageRoot,
    "artifacts",
    "v1",
    "99999",
    COMMIT_A,
    "sources",
  );
  await mkdir(linkDir, { recursive: true });
  await symlink(outside, join(linkDir, "linked"));
  await assert.rejects(
    store.materialize(
      {
        kind: "storage",
        location: `artifacts/v1/99999/${COMMIT_A}/sources/linked/secret.zip`,
        sha256: sha256(payloadA),
        bytes: payloadA.length,
      },
      join(work, "escaped.zip"),
    ),
    /symlink/i,
  );
  await assert.rejects(
    store.putSourceArchive(
      { ...baseParams, fips: "99999", sourceId: "linked" },
      fileA,
    ),
    /symlink/i,
  );

  // Multi-MB streaming round-trip.
  const largeBuf = Buffer.alloc(4 * 1024 * 1024, 0x5a);
  largeBuf[0] = 0x50;
  largeBuf[largeBuf.length - 1] = 0x4b;
  const largeSrc = join(staging, "bulk.zip");
  await writeFile(largeSrc, largeBuf);
  const largeStored = await store.putSourceArchive(
    { ...baseParams, runId: "bulk-" + COMMIT_A, recordIndex: 1 },
    largeSrc,
  );
  const largeDest = join(work, "bulk-out.zip");
  const largeMat = await store.materialize(largeStored.archive, largeDest);
  assert.equal(largeMat.bytes, largeBuf.length);
  assert.equal(largeMat.sha256, sha256(largeBuf));
  assert.deepEqual(await readFile(largeDest), largeBuf);
});

test("typed 3.5 assembled and validated transform outputs avoid producer collisions, allow single-archive reuse, and preserve local ref compatibility", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-35-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  const work = join(root, "work");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });
  await mkdir(work, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  // 1. Single-archive reuse: one Pinal source archive feeds 3 transforms with distinct outputs.
  const sharedSrcFile = join(staging, "pinal-0001.zip");
  await writeFile(sharedSrcFile, "shared-pinal-assessor-zip");
  const sharedSrcParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-abc",
    recordIndex: 1,
  };
  const sharedSrcId = sourceArchiveKey(sharedSrcParams);
  const sharedSrc = await store.putSourceArchive(
    sharedSrcParams,
    sharedSrcFile,
  );

  const txCountyFile = join(staging, "tx-county.zip");
  const txTaxFile = join(staging, "tx-tax.zip");
  const txSalesFile = join(staging, "tx-sales.zip");
  await writeFile(txCountyFile, "validated-county-zip");
  await writeFile(txTaxFile, "validated-tax-zip");
  await writeFile(txSalesFile, "validated-sales-zip");

  const pinalTx = (transformId: string, publicationGroup: string) => ({
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId,
    publicationGroup,
    inputArchiveId: sharedSrcId,
  });
  const countyParams = pinalTx("county", "County");
  const taxParams = pinalTx("tax", "Tax");
  const salesParams = pinalTx("sales_history", "Sales History");

  const countyOut = await store.putTransformOutput(countyParams, txCountyFile);
  const taxOut = await store.putTransformOutput(taxParams, txTaxFile);
  const salesOut = await store.putTransformOutput(salesParams, txSalesFile);

  assert.equal(salesOut.archive.location, transformArtifactKey(salesParams));
  assert.ok(!salesOut.archive.location.includes(" "));
  assert.equal(
    new Set([
      transformOutputKey(countyParams),
      transformOutputKey(taxParams),
      transformOutputKey(salesParams),
    ]).size,
    3,
  );
  assert.equal(
    new Set([
      countyOut.archive.location,
      taxOut.archive.location,
      salesOut.archive.location,
    ]).size,
    3,
  );

  // 2. Same-run same-row producer collision avoidance (Sacramento services1 vs services5 -> Property Improvement).
  const sac1File = join(staging, "sac-s1.zip");
  const sac5File = join(staging, "sac-s5.zip");
  await writeFile(sac1File, "sac-s1-validated");
  await writeFile(sac5File, "sac-s5-validated");
  const sacTx = (sourceId: string, datasetId: string) => ({
    fips: "06067",
    configCommit: COMMIT_A,
    datasetId,
    transformId: datasetId,
    publicationGroup: "Property Improvement",
    inputArchiveId: sourceArchiveKey({
      fips: "06067",
      configCommit: COMMIT_A,
      sourceId,
      runId: "2026-12-01-backfill-initial",
      recordIndex: 1,
    }),
  });
  const sac1Params = sacTx("permits_services1", "permits_s1");
  const sac5Params = sacTx("permits_services5", "permits_s5");
  const sac1Out = await store.putTransformOutput(sac1Params, sac1File);
  const sac5Out = await store.putTransformOutput(sac5Params, sac5File);
  assert.notEqual(
    transformOutputKey(sac1Params),
    transformOutputKey(sac5Params),
  );
  assert.notEqual(sac1Out.archive.location, sac5Out.archive.location);

  assert.equal(
    (await store.putTransformOutput(sac1Params, sac1File)).created,
    false,
  );
  await assert.rejects(
    store.putTransformOutput(sac1Params, sac5File),
    /conflict/i,
  );
  await assert.rejects(
    store.putTransformOutput(
      { ...sac1Params, inputArchiveId: "../not-an-archive-id" },
      sac1File,
    ),
    /inputArchiveId/i,
  );

  // 3. Assembled dataset archive integration method (Hillsborough) feeding downstream transform.
  const asmFile = join(staging, "asm-00501.zip");
  await writeFile(asmFile, "assembled-parcel-00501-zip");
  const asmParams = {
    fips: "12057",
    configCommit: COMMIT_A,
    datasetId: "parcel_enriched",
    runId: "asm-run-1",
    recordKey: "00501/raw/../key",
  };
  const asmId = assembledArchiveKey(asmParams);
  const asmStored = await store.putAssembledArchive(asmParams, asmFile);
  assert.equal(asmStored.created, true);
  assert.equal(asmStored.archive.location, assembledArtifactKey(asmParams));
  assert.ok(!asmStored.archive.location.includes("00501"));
  assert.ok(!asmStored.archive.location.includes(".."));

  const asmTxOut = await store.putTransformOutput(
    {
      fips: "12057",
      configCommit: COMMIT_A,
      datasetId: "parcel_enriched",
      transformId: "tax",
      publicationGroup: "Tax",
      inputArchiveId: asmId,
    },
    txTaxFile,
  );
  assert.equal(asmTxOut.created, true);

  await rm(staging, { recursive: true, force: true });
  const asmMat = await store.materialize(
    asmStored.archive,
    join(work, "asm-out.zip"),
  );
  assert.equal(
    await readFile(asmMat.path, "utf8"),
    "assembled-parcel-00501-zip",
  );
  const txMat = await store.materialize(
    salesOut.archive,
    join(work, "sales-out.zip"),
  );
  assert.equal(await readFile(txMat.path, "utf8"), "validated-sales-zip");

  // 4. Compatible legacy local ref materialization.
  const legacyFile = join(work, "legacy-local.zip");
  const legacyBytes = Buffer.from("legacy-local-payload");
  await writeFile(legacyFile, legacyBytes);
  const legacyMat = await store.materialize(
    { kind: "local", location: legacyFile },
    join(work, "legacy-copy.zip"),
  );
  assert.equal(legacyMat.bytes, legacyBytes.length);
  assert.equal(legacyMat.sha256, sha256(legacyBytes));
  assert.deepEqual(await readFile(legacyMat.path), legacyBytes);

  await assert.rejects(
    store.materialize(
      { kind: "local", location: join(work, "does-not-exist.zip") },
      join(work, "legacy-missing.zip"),
    ),
    /missing/i,
  );

  // 5. InputArchive.register rejects invalid or conflicting StorageArchiveRef metadata.
  const h = createRuntimeHarness([inputArchive as unknown as ServiceDef]);
  const baseReg = {
    kind: "source",
    configCommit: COMMIT_A,
    county: {
      state: "AZ",
      county: "Pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    sourceId: "assessor",
    runId: "list-abc",
    recordIndex: 1,
    recordKey: "r-" + "1".repeat(64),
    row: '{"parcel_id":"001"}',
    consumers: [
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "county",
        publicationGroup: "County",
      },
    ],
  };
  await assert.rejects(
    h.invoke("InputArchive", sharedSrcId, "register", {
      ...baseReg,
      archive: {
        kind: "storage",
        location: "../escape.zip",
        sha256: "a".repeat(64),
        bytes: 10,
      },
    }),
    /invalid storage archive/i,
  );
  await assert.rejects(
    h.invoke("InputArchive", sharedSrcId, "register", {
      ...baseReg,
      archive: {
        kind: "storage",
        location: sharedSrc.archive.location,
        sha256: "bad",
        bytes: 10,
      },
    }),
    /invalid storage archive/i,
  );
  await h.invoke("InputArchive", sharedSrcId, "register", {
    ...baseReg,
    archive: sharedSrc.archive,
  });
  await assert.rejects(
    h.invoke("InputArchive", sharedSrcId, "register", {
      ...baseReg,
      archive: { ...sharedSrc.archive, sha256: "0".repeat(64) },
    }),
    /conflicting/i,
  );
});

test("a fetched ZIP goes to the configured storage, apart from the work folder, for every reader", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "sw-fs-storage-"));
  const workRoot = join(root, "node-work");
  const storageRoot = join(root, "shared-storage");
  const csvPath = join(root, "pinal.csv");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(workRoot, { recursive: true });
  await mkdir(storageRoot, { recursive: true });
  await writeFile(csvPath, "parcel_id\n00123-45\n");

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root: storageRoot },
      counties: {
        pinal: { enabled: true, owner: "studio", ...pinalConfig(csvPath, 1) },
      },
    }),
  );
  await mkdir(join(storageRoot, "progress", "owners"), { recursive: true });
  await writeFile(
    join(storageRoot, "progress", "owners", "pinal.json"),
    JSON.stringify({ nodeId: "studio", generation: 1 }),
  );

  let fetches = 0;
  const cli: Cli = async (args) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    assert.equal(args[0], "prepare");
    assert.equal(args[1], "fetch");
    fetches++;
    const raw = await readFile(flag("--input"), "utf8");
    await writeFile(flag("--output-zip"), `ZIP:${raw}`);
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root: workRoot,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
  });
  t.after(() => runtime.close());
  markCountyMigrated(workRoot, "pinal", cfg);
  const h = createRuntimeHarness(runtime.definitions as ServiceDef[]);
  const county = {
    ...(cfg.counties.pinal as SharedInputCountyConfig),
    county: "pinal",
  };
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c: county,
    plan: pinalPlan(COMMIT_A),
    sourceId: "assessor",
  });
  assert.equal(fetches, 1);

  const db = openCountyDb(workRoot, "04021");
  t.after(() => db.$client.close());
  const [{ location, sha256: digest, bytes }] = db.select().from(records).all();
  const zip = 'ZIP:{"parcel_id":"00123-45"}';
  assert.ok(existsSync(join(storageRoot, location)));
  assert.equal(existsSync(join(workRoot, location)), false);
  assert.equal(digest, sha256(zip));
  assert.equal(bytes, Buffer.byteLength(zip));

  const store = createArtifactStore(cfg.storage);
  for (const consumer of ["county", "tax", "sales_history"]) {
    const dest = join(root, "consumers", consumer, "input.zip");
    const mat = await store.materialize(
      { kind: "storage", location, sha256: digest, bytes },
      dest,
    );
    assert.equal(await readFile(mat.path, "utf8"), zip);
  }
});

test("InputArchive.register binds source storage refs strictly to the canonical artifact key while keeping local refs compatible", async () => {
  const h = createRuntimeHarness([inputArchive as unknown as ServiceDef]);
  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-qa",
    recordIndex: 1,
  };
  const archiveId = sourceArchiveKey(params);
  const validLocation = sourceArtifactKey(params);
  const digest = sha256("identical-bytes");
  const bytes = Buffer.byteLength("identical-bytes");
  const baseReg = {
    kind: "source",
    configCommit: COMMIT_A,
    county: {
      state: "AZ",
      county: "Pinal",
      scriptCounty: "pinal",
      fips: "04021",
    },
    sourceId: "assessor",
    runId: "list-qa",
    recordIndex: 1,
    recordKey: "r-" + "1".repeat(64),
    row: '{"parcel_id":"001"}',
    consumers: [
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "county",
        publicationGroup: "County",
      },
    ],
  };

  const wrongLocations = [
    sourceArtifactKey({ ...params, configCommit: COMMIT_B }),
    sourceArtifactKey({ ...params, fips: "06067" }),
    sourceArtifactKey({ ...params, sourceId: "permits" }),
    sourceArtifactKey({ ...params, recordIndex: 2 }),
    sourceArtifactKey({ ...params, runId: "list-other" }),
    assembledArtifactKey({
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      runId: "list-qa",
      recordKey: baseReg.recordKey,
    }),
    transformArtifactKey({
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "county",
      publicationGroup: "County",
      inputArchiveId: archiveId,
    }),
  ];

  for (const location of wrongLocations) {
    await assert.rejects(
      h.invoke("InputArchive", archiveId, "register", {
        ...baseReg,
        archive: { kind: "storage", location, sha256: digest, bytes },
      }),
      /location mismatch/i,
    );
  }
  assert.equal(await h.invoke("InputArchive", archiveId, "status"), null);

  await h.invoke("InputArchive", archiveId, "register", {
    ...baseReg,
    archive: {
      kind: "storage",
      location: validLocation,
      sha256: digest,
      bytes,
    },
  });
  const stored = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    archiveId,
    "status",
  );
  assert.equal(stored.archive.location, validLocation);

  // Local refs remain compatible for a distinct source archive.
  const localParams = { ...params, recordIndex: 2 };
  const localId = sourceArchiveKey(localParams);
  await h.invoke("InputArchive", localId, "register", {
    ...baseReg,
    recordIndex: 2,
    archive: { kind: "local", location: "/tmp/legacy-source.zip" },
  });
  const localStored = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    localId,
    "status",
  );
  assert.deepEqual(localStored.archive, {
    kind: "local",
    location: "/tmp/legacy-source.zip",
  });
});

test("assembled registration via DatasetTracker and InputArchive binds storage refs strictly to the canonical assembled key while keeping local refs compatible", async () => {
  const h = createRuntimeHarness([
    datasetTracker as unknown as ServiceDef,
    inputArchive as unknown as ServiceDef,
  ]);
  const county = {
    state: "FL",
    county: "Hillsborough",
    scriptCounty: "hillsborough",
    fips: "12057",
  };
  const meta = {
    county,
    datasetId: "parcel_enriched",
    configCommit: COMMIT_A,
    sources: ["parcels", "permits"],
    assemble: "by_parcel",
    transforms: [{ transformId: "tax", publicationGroup: "Tax" }],
  };
  const dsKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_A);
  for (const sourceId of meta.sources)
    await h.invoke("DatasetTracker", dsKey, "markSourceComplete", {
      meta,
      sourceId,
    });
  await h.invoke("DatasetTracker", dsKey, "setAssemblyStatus", {
    status: "running",
  });

  const asmParams = {
    fips: "12057",
    configCommit: COMMIT_A,
    datasetId: "parcel_enriched",
    runId: "asm-run-1",
    recordKey: "00501",
  };
  const asmId = assembledArchiveKey(asmParams);
  const validLocation = assembledArtifactKey(asmParams);
  const digest = sha256("assembled-bytes");
  const bytes = Buffer.byteLength("assembled-bytes");

  const wrongLocations = [
    assembledArtifactKey({ ...asmParams, configCommit: COMMIT_B }),
    assembledArtifactKey({ ...asmParams, fips: "04021" }),
    assembledArtifactKey({ ...asmParams, datasetId: "other_dataset" }),
    assembledArtifactKey({ ...asmParams, recordKey: "00502" }),
    assembledArtifactKey({ ...asmParams, runId: "asm-run-2" }),
    sourceArtifactKey({
      fips: "12057",
      configCommit: COMMIT_A,
      sourceId: "parcels",
      runId: "asm-run-1",
      recordIndex: 1,
    }),
    transformArtifactKey({
      fips: "12057",
      configCommit: COMMIT_A,
      datasetId: "parcel_enriched",
      transformId: "tax",
      publicationGroup: "Tax",
      inputArchiveId: asmId,
    }),
  ];

  for (const location of wrongLocations) {
    const ref = { kind: "storage", location, sha256: digest, bytes };
    await assert.rejects(
      h.invoke("DatasetTracker", dsKey, "registerAssembledRecord", {
        runId: asmParams.runId,
        recordKey: asmParams.recordKey,
        archive: ref,
      }),
      /location mismatch/i,
    );
    await assert.rejects(
      h.invoke("InputArchive", asmId, "register", {
        kind: "assembled",
        configCommit: COMMIT_A,
        county,
        datasetId: "parcel_enriched",
        runId: asmParams.runId,
        recordKey: asmParams.recordKey,
        archive: ref,
        consumers: [
          {
            kind: "transform",
            datasetId: "parcel_enriched",
            transformId: "tax",
            publicationGroup: "Tax",
          },
        ],
      }),
      /location mismatch/i,
    );
  }
  assert.equal(await h.invoke("InputArchive", asmId, "status"), null);
  assert.equal(
    (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        { transformId: "tax" },
      )
    ).items.length,
    0,
  );

  // Canonical storage ref succeeds through DatasetTracker.
  const reg = await h.invoke<{ archiveId: string; created: boolean }>(
    "DatasetTracker",
    dsKey,
    "registerAssembledRecord",
    {
      runId: asmParams.runId,
      recordKey: asmParams.recordKey,
      archive: {
        kind: "storage",
        location: validLocation,
        sha256: digest,
        bytes,
      },
    },
  );
  assert.equal(reg.archiveId, asmId);
  assert.equal(reg.created, true);
  const stored = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    asmId,
    "status",
  );
  assert.equal(stored.archive.location, validLocation);

  // Local ref remains compatible for assembled records.
  const localReg = await h.invoke<{ archiveId: string; created: boolean }>(
    "DatasetTracker",
    dsKey,
    "registerAssembledRecord",
    {
      runId: asmParams.runId,
      recordKey: "00502",
      archive: { kind: "local", location: "/tmp/assembled-00502.zip" },
    },
  );
  assert.equal(localReg.created, true);
  const localStored = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    localReg.archiveId,
    "status",
  );
  assert.deepEqual(localStored.archive, {
    kind: "local",
    location: "/tmp/assembled-00502.zip",
  });
});

test("staged artifact tampering after inspection fails before commit", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "stage-tamper-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const tamperFile = join(root, "tamper.zip");
  const tamperParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "tamper-run",
    recordIndex: 1,
  };
  const original = {
    sha256: sha256("original-bytes"),
    bytes: Buffer.byteLength("original-bytes"),
  };
  const fsStore = createArtifactStore({
    provider: "filesystem",
    root: join(root, "tamper-fs"),
  });
  for (const bytes of ["different-size-bytes", "XXXXXXXXXXXXXX"]) {
    await writeFile(tamperFile, bytes);
    await assert.rejects(
      fsStore.putSourceArchive(tamperParams, tamperFile, original),
      /changed before commit/i,
    );
    await assert.rejects(
      access(join(root, "tamper-fs", sourceArtifactKey(tamperParams))),
    );
  }
});

test("createDirFsyncer coalesces concurrent callers into one follow-up sync without breaking durability or isolating errors", async () => {
  const gates: { dir: string; gate: PromiseWithResolvers<void> }[] = [];
  const fsync = createDirFsyncer(async (dir) => {
    const gate = Promise.withResolvers<void>();
    gates.push({ dir, gate });
    await gate.promise;
  });

  // First caller starts sync #1 immediately; 3 callers arriving during sync #1
  // must wait for a single follow-up sync #2 (not resolve on sync #1).
  const first = fsync("/tmp/a");
  const batch = [fsync("/tmp/a/."), fsync("/tmp/a"), fsync("/tmp/a")];
  // A different directory runs in parallel without waiting for /tmp/a.
  const other = fsync("/tmp/b");
  assert.equal(gates.length, 2);
  assert.equal(gates[0].dir, "/tmp/a");
  assert.equal(gates[1].dir, "/tmp/b");

  let batchDone = false;
  void Promise.all(batch).then(
    () => {
      batchDone = true;
    },
    () => {},
  );

  gates[0].gate.resolve();
  await first;
  assert.equal(batchDone, false, "waiters must not resolve on an earlier sync");
  assert.equal(gates.length, 3);
  assert.equal(gates[2].dir, "/tmp/a");

  // Error on sync #2 rejects only that batch; a caller queued during sync #2
  // still gets sync #3 and succeeds independently.
  const afterFailure = fsync("/tmp/a");
  gates[2].gate.reject(new Error("boom"));
  for (const p of batch) await assert.rejects(p, /boom/);

  assert.equal(gates.length, 4);
  assert.equal(gates[3].dir, "/tmp/a");
  gates[3].gate.resolve();
  await afterFailure;

  gates[1].gate.resolve();
  await other;

  // After draining to idle, the next call starts immediately again.
  const fresh = fsync("/tmp/a");
  assert.equal(gates.length, 5);
  gates[4].gate.resolve();
  await fresh;
});

test("consuming putSourceArchive avoids byte copy on same filesystem, preserves conflict/tamper/nlink safety, and falls back on EXDEV", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "consume-put-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  // 1. Same-filesystem zero-copy commit: preserves inode, leaves nlink === 1, unlinks staged path.
  const payload = Buffer.from("PK\x03\x04zero-copy-payload");
  const stagedA = join(staging, "a.zip");
  await writeFile(stagedA, payload);
  const inoBefore = (await lstat(stagedA, { bigint: true })).ino;
  const paramsA = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "consume-run",
    recordIndex: 1,
  };
  const committed = await store.putSourceArchive(paramsA, stagedA, undefined, {
    consume: true,
    label: "fetched ZIP",
  });
  assert.equal(committed.created, true);
  assert.equal(committed.archive.sha256, sha256(payload));
  assert.equal(committed.archive.bytes, payload.length);
  const targetA = join(storageRoot, committed.archive.location);
  const stAfter = await lstat(targetA, { bigint: true });
  assert.equal(stAfter.ino, inoBefore);
  assert.equal(stAfter.nlink, 1n);
  await assert.rejects(access(stagedA));

  // 2. Idempotent replay with consume: created === false, staged unlinked.
  const stagedReplay = join(staging, "a-replay.zip");
  await writeFile(stagedReplay, payload);
  const replay = await store.putSourceArchive(
    paramsA,
    stagedReplay,
    undefined,
    { consume: true },
  );
  assert.equal(replay.created, false);
  assert.deepEqual(replay.archive, committed.archive);
  await assert.rejects(access(stagedReplay));

  // 3. Conflicting content with consume: throws conflict, target untouched.
  const stagedConflict = join(staging, "a-conflict.zip");
  await writeFile(stagedConflict, "different-content");
  await assert.rejects(
    store.putSourceArchive(paramsA, stagedConflict, undefined, {
      consume: true,
    }),
    /conflict/i,
  );
  assert.deepEqual(await readFile(targetA), payload);

  // 4. Empty, missing, and symlinked staged files fail with StagedArtifactError.
  const emptyZip = join(staging, "empty.zip");
  await writeFile(emptyZip, Buffer.alloc(0));
  await assert.rejects(
    store.putSourceArchive(
      { ...paramsA, recordIndex: 2 },
      emptyZip,
      undefined,
      { consume: true, label: "fetched ZIP" },
    ),
    (e: unknown) =>
      e instanceof StagedArtifactError &&
      /fetched ZIP is empty/.test(String(e)),
  );
  await assert.rejects(
    store.putSourceArchive(
      { ...paramsA, recordIndex: 2 },
      join(staging, "nope.zip"),
      undefined,
      { consume: true, label: "fetched ZIP" },
    ),
    (e: unknown) =>
      e instanceof StagedArtifactError && /Missing fetched ZIP/.test(String(e)),
  );
  const linkZip = join(staging, "sym.zip");
  await symlink(targetA, linkZip);
  await assert.rejects(
    store.putSourceArchive({ ...paramsA, recordIndex: 2 }, linkZip, undefined, {
      consume: true,
      label: "fetched ZIP",
    }),
    (e: unknown) =>
      e instanceof StagedArtifactError && /regular file/i.test(String(e)),
  );

  // 5. Tampered expected integrity fails before creating target.
  const stagedTamper = join(staging, "tamper.zip");
  await writeFile(stagedTamper, "tampered-bytes");
  const tamperParams = { ...paramsA, recordIndex: 3 };
  await assert.rejects(
    store.putSourceArchive(
      tamperParams,
      stagedTamper,
      { sha256: sha256("expected-bytes"), bytes: "tampered-bytes".length },
      { consume: true },
    ),
    /changed before commit/i,
  );
  await assert.rejects(
    access(join(storageRoot, sourceArtifactKey(tamperParams))),
  );

  // 6. Aliased file (nlink > 1) falls back to copy so external hard link cannot mutate storage.
  const aliasedSrc = join(staging, "aliased.zip");
  const aliasedTwin = join(staging, "aliased-twin.zip");
  await writeFile(aliasedSrc, "original-aliased");
  await link(aliasedSrc, aliasedTwin);
  const aliasedIno = (await lstat(aliasedSrc, { bigint: true })).ino;
  const aliasedParams = { ...paramsA, recordIndex: 4 };
  const aliasedCommit = await store.putSourceArchive(
    aliasedParams,
    aliasedSrc,
    undefined,
    { consume: true },
  );
  const aliasedTarget = join(storageRoot, aliasedCommit.archive.location);
  assert.notEqual(
    (await lstat(aliasedTarget, { bigint: true })).ino,
    aliasedIno,
  );
  await writeFile(aliasedTwin, "mutated-outside");
  assert.equal(await readFile(aliasedTarget, "utf8"), "original-aliased");

  // 7. Cross-filesystem EXDEV falls back to atomic temp copy, still consumes staged file.
  let exdevCalls = 0;
  const exdevStore = createArtifactStore(
    { provider: "filesystem", root: storageRoot },
    async (src, dst) => {
      if (dirname(String(src)) !== dirname(String(dst))) {
        exdevCalls++;
        const err = new Error(
          "EXDEV: cross-device link",
        ) as NodeJS.ErrnoException;
        err.code = "EXDEV";
        throw err;
      }
      return link(src, dst);
    },
  );
  const exdevSrc = join(staging, "exdev.zip");
  await writeFile(exdevSrc, "cross-fs-payload");
  const exdevParams = { ...paramsA, recordIndex: 5 };
  const exdevCommit = await exdevStore.putSourceArchive(
    exdevParams,
    exdevSrc,
    undefined,
    { consume: true },
  );
  assert.equal(exdevCalls, 1);
  assert.equal(exdevCommit.created, true);
  assert.equal(
    await readFile(join(storageRoot, exdevCommit.archive.location), "utf8"),
    "cross-fs-payload",
  );
  await assert.rejects(access(exdevSrc));
});

test("consuming putTransformOutput hard-links same-fs output, replays idempotently, rejects conflicts, and classifies invalid staged files", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-tx-consume-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const params = {
    fips: "06067",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId: "county",
    publicationGroup: "County",
    inputArchiveId: `s-${"a".repeat(64)}`,
  };
  const staged = join(staging, "output.zip");
  await writeFile(staged, "validated-transform-zip");
  const stagedIno = (await lstat(staged, { bigint: true })).ino;

  const first = await store.putTransformOutput(params, staged, {
    consume: true,
    label: "transform output ZIP",
  });
  assert.equal(first.created, true);
  assert.equal(first.archive.location, transformArtifactKey(params));
  const target = join(storageRoot, first.archive.location);
  const targetStat = await lstat(target, { bigint: true });
  assert.equal(targetStat.ino, stagedIno);
  assert.equal(targetStat.nlink, 1n);
  await assert.rejects(access(staged));

  // Idempotent replay with identical bytes succeeds and consumes staged file.
  const replayFile = join(staging, "output-replay.zip");
  await writeFile(replayFile, "validated-transform-zip");
  const replay = await store.putTransformOutput(params, replayFile, {
    consume: true,
    label: "transform output ZIP",
  });
  assert.equal(replay.created, false);
  assert.deepEqual(replay.archive, first.archive);
  await assert.rejects(access(replayFile));

  // Conflict with different bytes fails and preserves stored output.
  const conflictFile = join(staging, "output-conflict.zip");
  await writeFile(conflictFile, "different-transform-zip");
  await assert.rejects(
    store.putTransformOutput(params, conflictFile, {
      consume: true,
      label: "transform output ZIP",
    }),
    /conflict/i,
  );
  assert.equal(await readFile(target, "utf8"), "validated-transform-zip");

  // Empty staged file throws StagedArtifactError.
  const emptyFile = join(staging, "empty.zip");
  await writeFile(emptyFile, Buffer.alloc(0));
  await assert.rejects(
    store.putTransformOutput({ ...params, transformId: "tax" }, emptyFile, {
      consume: true,
      label: "transform output ZIP",
    }),
    (e: unknown) =>
      e instanceof StagedArtifactError &&
      /transform output ZIP is empty/.test(String(e)),
  );
});
