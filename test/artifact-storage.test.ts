import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import {
  access,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { test, type TestContext } from "node:test";
import {
  GetObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import {
  assembledArtifactKey,
  createArtifactStore,
  sourceArtifactKey,
  transformArtifactKey,
} from "../src/artifact-store.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import {
  assembledArchiveKey,
  datasetTracker,
  datasetTrackerKey,
  inputArchive,
  sourceArchiveKey,
  transformOutputKey,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import { sourceWorker, type SourceWorkerStatus } from "../src/source-worker.ts";
import {
  COMMIT_A,
  COMMIT_B,
  createRuntimeHarness,
  openGate,
  pinalConfig,
  pinalPlan,
  type ServiceDef,
} from "./shared-input-harness.ts";

const sha256 = (data: Uint8Array | string) =>
  createHash("sha256").update(data).digest("hex");

const preconditionFailed = () =>
  Object.assign(new Error("PreconditionFailed"), {
    name: "PreconditionFailed",
    $metadata: { httpStatusCode: 412 },
  });

function chunkedBody(data: Buffer, chunkSize = 1024) {
  async function* gen() {
    for (let i = 0; i < data.length; i += chunkSize)
      yield data.subarray(i, i + chunkSize);
  }
  const stream = Readable.from(gen());
  // Ensure callers never buffer the full object via transformToByteArray().
  (stream as unknown as Record<string, unknown>).transformToByteArray = () => {
    throw Error("transformToByteArray must not be used for artifact streams");
  };
  return stream;
}

function mockS3(
  t: TestContext,
  bucket: string,
  objects: Map<string, Buffer>,
  hooks?: {
    onArtifactPut?: (key: string, body: Readable) => Promise<void> | void;
    afterArtifactWrite?: (key: string) => Promise<void> | void;
    onArtifactGet?: (key: string) => void;
  },
) {
  const uploadBodies: Readable[] = [];
  t.mock.method(S3Client.prototype, "send", async (cmd: unknown) => {
    if (cmd instanceof PutObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      const isArtifact = key.startsWith("artifacts/");
      let data: Buffer;
      if (isArtifact) {
        assert.equal(cmd.input.IfNoneMatch, "*");
        assert.equal(cmd.input.ContentType, "application/zip");
        assert.ok(
          cmd.input.Body instanceof Readable,
          "Artifact S3 upload must stream from a Readable, not buffer",
        );
        uploadBodies.push(cmd.input.Body);
        await hooks?.onArtifactPut?.(key, cmd.input.Body);
        if (objects.has(key)) throw preconditionFailed();
        const chunks: Buffer[] = [];
        for await (const chunk of cmd.input.Body)
          chunks.push(Buffer.from(chunk as Uint8Array));
        data = Buffer.concat(chunks);
        assert.equal(cmd.input.ContentLength, data.length);
        assert.equal(
          cmd.input.ChecksumSHA256,
          Buffer.from(sha256(data), "hex").toString("base64"),
        );
      } else {
        data = cmd.input.Body as Buffer;
        if (objects.has(key) && cmd.input.IfNoneMatch === "*")
          throw preconditionFailed();
      }
      objects.set(key, data);
      if (isArtifact) await hooks?.afterArtifactWrite?.(key);
      return {};
    }
    if (cmd instanceof GetObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      if (key.startsWith("artifacts/")) hooks?.onArtifactGet?.(key);
      const existing = objects.get(key);
      if (!existing) {
        throw Object.assign(new Error("NoSuchKey"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      }
      if (key.startsWith("artifacts/")) {
        return {
          ContentLength: existing.length,
          Body: chunkedBody(existing, 2048),
        };
      }
      return { Body: { transformToByteArray: async () => existing } };
    }
    throw Error("Unexpected S3 command");
  });
  return { uploadBodies };
}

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

test("mocked S3 store streams conditional puts, destroys upload streams on 412, checks conflicts, and verifies streamed materialization", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-s3-"));
  const staging = join(root, "staging");
  const work = join(root, "work");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });
  await mkdir(work, { recursive: true });

  const bucket = "offline-artifacts-test";
  const objects = new Map<string, Buffer>();
  const { uploadBodies } = mockS3(t, bucket, objects);

  const store = createArtifactStore({
    provider: "s3",
    bucket,
    region: "us-east-2",
  });

  const payload = Buffer.alloc(6500, 0x42);
  payload[0] = 0x50;
  payload[payload.length - 1] = 0x4b;
  const otherPayload = Buffer.from("PK\x03\x04s3-different-archive");
  const file = join(staging, "archive.zip");
  const otherFile = join(staging, "other.zip");
  await writeFile(file, payload);
  await writeFile(otherFile, otherPayload);

  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const first = await store.putSourceArchive(params, file);
  assert.equal(first.created, true);

  const replay = await store.putSourceArchive(params, file);
  assert.equal(replay.created, false);
  assert.deepEqual(replay.archive, first.archive);
  assert.equal(uploadBodies.at(-1)!.destroyed, true);

  await assert.rejects(store.putSourceArchive(params, otherFile), /conflict/i);
  assert.equal(uploadBodies.at(-1)!.destroyed, true);
  assert.deepEqual(objects.get(first.archive.location), payload);

  await rm(staging, { recursive: true, force: true });
  const matPath = join(work, "s3-out.zip");
  const mat = await store.materialize(first.archive, matPath);
  assert.equal(mat.bytes, payload.length);
  assert.equal(mat.sha256, sha256(payload));
  assert.deepEqual(await readFile(matPath), payload);

  await assert.rejects(
    store.materialize(
      {
        ...first.archive,
        location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/s-${"f".repeat(64)}.zip`,
      },
      join(work, "missing-s3.zip"),
    ),
    /missing artifact/i,
  );
  const tampered = Buffer.from(payload);
  tampered[0] ^= 0xff;
  objects.set(first.archive.location, tampered);
  const keepPath = join(work, "keep-s3.zip");
  await writeFile(keepPath, "untouched");
  await assert.rejects(
    store.materialize(first.archive, keepPath),
    /corrupt|integrity/i,
  );
  assert.equal(await readFile(keepPath, "utf8"), "untouched");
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

test("SourceWorker commits prepared archives to configured filesystem storage separate from local staging and consumers materialize after staging loss", async (t) => {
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

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const workPage = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county", statuses: ["ready"] },
  );
  assert.equal(workPage.items.length, 1);
  const arc = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    workPage.items[0].archiveId,
    "status",
  );
  assert.equal(arc.archive.kind, "storage");
  assert.equal(
    arc.archive.location,
    sourceArtifactKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId: arc.runId,
      recordIndex: 1,
    }),
  );
  assert.ok(!arc.archive.location.includes(workRoot));
  assert.ok(!arc.archive.location.includes("prepare-sources"));
  assert.equal(arc.archive.sha256, sha256('ZIP:{"parcel_id":"00123-45"}'));
  assert.equal(
    arc.archive.bytes,
    Buffer.byteLength('ZIP:{"parcel_id":"00123-45"}'),
  );

  await rm(join(workRoot, "prepare-sources"), { recursive: true, force: true });
  const store = createArtifactStore(cfg.storage);
  for (const consumer of ["county", "tax", "sales_history"]) {
    const dest = join(root, "consumers", consumer, "input.zip");
    const mat = await store.materialize(arc.archive, dest);
    assert.equal(
      await readFile(mat.path, "utf8"),
      'ZIP:{"parcel_id":"00123-45"}',
    );
  }
});

test("SourceWorker with mocked S3 tolerates crashes across fetch, commit, registration, and staging loss without refetching, and blocks conflicts or owner changes", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "sw-s3-crash-"));
  const workRoot = join(root, "node-work");
  const csvPath = join(root, "pinal.csv");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(workRoot, { recursive: true });
  await writeFile(csvPath, "parcel_id\n00101-A\n00102-B\n00103-C\n");

  const bucket = "offline-source-worker-test";
  const objects = new Map<string, Buffer>();
  const ownerKey = "progress/owners/pinal.json";
  objects.set(
    ownerKey,
    Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
  );

  let failPutOnceAfterWrite = false;
  let putCalls = 0;
  mockS3(t, bucket, objects, {
    onArtifactPut: () => {
      putCalls++;
    },
    afterArtifactWrite: () => {
      if (failPutOnceAfterWrite) {
        failPutOnceAfterWrite = false;
        throw Error("simulated socket reset after S3 committed bytes");
      }
    },
  });

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "s3", bucket, region: "us-east-2" },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          retryMs: 1000,
          ...pinalConfig(csvPath, 1),
        },
      },
    }),
  );

  let fetches = 0;
  const cli: Cli = async (args) => {
    const flag = (k: string) => args[args.indexOf(k) + 1];
    fetches++;
    const raw = await readFile(flag("--input"), "utf8");
    await writeFile(flag("--output-zip"), `S3ZIP:${raw}`);
    return { ok: true, report: { command: "prepare", operation: "fetch" } };
  };

  let flipOwnerBeforeCommitOnce = false;
  let crashAfterCommitDeleteStagingOnce = false;

  const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
    root: workRoot,
    resolve: async () => ({ cli, version: "2.11.0-local" }),
    gate: openGate,
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(runtime.definitions as ServiceDef[], {
    beforeRun: (_svc, _key, name) => {
      if (name === "commit-artifact" && flipOwnerBeforeCommitOnce) {
        flipOwnerBeforeCommitOnce = false;
        objects.set(
          ownerKey,
          Buffer.from(JSON.stringify({ nodeId: "other-node", generation: 2 })),
        );
      }
    },
    afterRun: async (_svc, _key, name) => {
      if (name === "commit-artifact" && crashAfterCommitDeleteStagingOnce) {
        crashAfterCommitDeleteStagingOnce = false;
        const sourceRoot = join(
          workRoot,
          "prepare-sources",
          "pinal",
          "assessor",
          COMMIT_A,
        );
        for (const e of await readdir(sourceRoot)) {
          if (e.startsWith("list-"))
            await rm(join(sourceRoot, e, "prepared"), {
              recursive: true,
              force: true,
            });
        }
        throw Error(
          "simulated crash after commit-artifact before InputArchive.register",
        );
      }
    },
  });

  const county = {
    ...(cfg.counties.pinal as SharedInputCountyConfig),
    county: "pinal",
  };
  const plan = pinalPlan(COMMIT_A);
  const advance = () =>
    h.invoke("SourceWorker", "pinal~assessor", "advance", {
      c: county,
      plan,
      sourceId: "assessor",
    });
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const countyWork = async () =>
    (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        { transformId: "county" },
      )
    ).items;

  failPutOnceAfterWrite = true;
  await advance();
  assert.equal(fetches, 1);
  assert.equal(putCalls, 1);
  assert.equal((await countyWork()).length, 0);

  h.advanceClock(2000);
  crashAfterCommitDeleteStagingOnce = true;
  await assert.rejects(
    () => advance(),
    /simulated crash after commit-artifact/,
  );
  assert.equal(fetches, 1);

  const putsBeforeFinalRetry = putCalls;
  await advance();
  assert.equal(fetches, 1);
  assert.equal(putCalls, putsBeforeFinalRetry);
  const items1 = await countyWork();
  assert.equal(items1.length, 1);
  const arc1 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    items1[0].archiveId,
    "status",
  );
  assert.equal(arc1.archive.kind, "storage");
  const store = createArtifactStore(cfg.storage);
  const mat1 = await store.materialize(arc1.archive, join(root, "mat1.zip"));
  assert.equal(
    await readFile(mat1.path, "utf8"),
    'S3ZIP:{"parcel_id":"00101-A"}',
  );

  const artifactsBeforeR2 = [...objects.keys()].filter((k) =>
    k.startsWith("artifacts/"),
  ).length;
  flipOwnerBeforeCommitOnce = true;
  await advance();
  assert.equal(fetches, 2);
  assert.equal(
    [...objects.keys()].filter((k) => k.startsWith("artifacts/")).length,
    artifactsBeforeR2,
  );
  assert.equal((await countyWork()).length, 1);

  objects.set(
    ownerKey,
    Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
  );
  const r2Key = sourceArtifactKey({
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: arc1.runId,
    recordIndex: 2,
  });
  const conflictingBytes = Buffer.from("CONFLICTING-EVIDENCE");
  objects.set(r2Key, conflictingBytes);
  h.advanceClock(2000);
  await advance();
  assert.equal(fetches, 2);
  assert.deepEqual(objects.get(r2Key), conflictingBytes);
  assert.equal((await countyWork()).length, 1);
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

test("SourceWorker on filesystem recovers from lost put response with staging loss via verified read and fails closed on missing, corrupt, or unrecorded durable bytes", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "sw-fs-lost-put-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const runCase = async (
    name: string,
    parcelId: string,
    setup: (ctx: {
      workRoot: string;
      storageRoot: string;
      store: ReturnType<typeof createArtifactStore>;
    }) => {
      artifacts: ReturnType<typeof createArtifactStore>;
      afterRun?: (svc: string, key: string, stepName: string) => Promise<void>;
    },
  ) => {
    const caseRoot = join(root, name);
    const workRoot = join(caseRoot, "work");
    const storageRoot = join(caseRoot, "durable");
    const csvPath = join(caseRoot, "list.csv");
    await mkdir(workRoot, { recursive: true });
    await mkdir(storageRoot, { recursive: true });
    await writeFile(csvPath, `parcel_id\n${parcelId}\n`);
    const cfg = readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "filesystem", root: storageRoot },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            retryMs: 1000,
            ...pinalConfig(csvPath, 1),
          },
        },
      }),
    );
    const county = {
      ...(cfg.counties.pinal as SharedInputCountyConfig),
      county: "pinal",
    };
    const store = createArtifactStore(cfg.storage);
    const { artifacts, afterRun } = setup({ workRoot, storageRoot, store });
    let fetches = 0;
    const payload = `FSZIP:{"parcel_id":"${parcelId}"}`;
    const worker = sourceWorker({
      root: workRoot,
      verify: async () => {},
      artifacts,
      gate: openGate,
      done: () => {},
      resolve: async () => ({
        cli: async (args) => {
          fetches++;
          await writeFile(args[args.indexOf("--output-zip") + 1], payload);
          return {
            ok: true,
            report: { command: "prepare", operation: "fetch" },
          };
        },
        version: "test",
      }),
    });
    const h = createRuntimeHarness(
      [
        worker as unknown as ServiceDef,
        inputArchive as unknown as ServiceDef,
        datasetTracker as unknown as ServiceDef,
      ],
      afterRun ? { afterRun } : undefined,
    );
    const advance = () =>
      h.invoke("SourceWorker", "pinal~assessor", "advance", {
        c: county,
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      });
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const readyWork = async () =>
      (
        await h.invoke<TransformWorkPage>(
          "DatasetTracker",
          dsKey,
          "listTransformWork",
          { transformId: "county" },
        )
      ).items;
    const status = () =>
      h.invoke<SourceWorkerStatus>("SourceWorker", "pinal~assessor", "status");
    return {
      workRoot,
      storageRoot,
      store,
      payload,
      h,
      advance,
      readyWork,
      status,
      getFetches: () => fetches,
    };
  };

  // 1. Durable write succeeds, response is lost, and staged file disappears -> retry recovers cleanly.
  let putCalls = 0;
  let storedLocation = "";
  const ok = await runCase("recover-lost-put", "00001235", ({ store }) => ({
    artifacts: {
      ...store,
      putSourceArchive: async (...args) => {
        putCalls++;
        const res = await store.putSourceArchive(...args);
        storedLocation = res.archive.location;
        assert.equal(res.created, true);
        if (putCalls === 1) {
          await rm(args[1]);
          throw Error("response lost after durable put with staging removed");
        }
        return res;
      },
    },
  }));
  await ok.advance();
  assert.equal(ok.getFetches(), 1);
  assert.equal(putCalls, 1);
  assert.equal((await ok.readyWork()).length, 0);
  ok.h.advanceClock(2000);
  await ok.advance();
  assert.equal(ok.getFetches(), 1);
  assert.equal(putCalls, 1);
  assert.equal((await ok.status()).error, undefined);
  const items = await ok.readyWork();
  assert.equal(items.length, 1);
  const rec = await ok.h.invoke<InputArchiveStatus>(
    "InputArchive",
    items[0].archiveId,
    "status",
  );
  assert.equal(rec.archive.location, storedLocation);
  const mat = await ok.store.materialize(
    rec.archive,
    join(ok.workRoot, "readback.zip"),
  );
  assert.equal(await readFile(mat.path, "utf8"), ok.payload);

  // 2. Put fails BEFORE durable write and staged file disappears -> fails closed (Missing artifact).
  const missing = await runCase("missing-durable", "00001236", ({ store }) => ({
    artifacts: {
      ...store,
      putSourceArchive: async (_p, localPath) => {
        await rm(localPath);
        throw Error("failed before durable write");
      },
    },
  }));
  await missing.advance();
  missing.h.advanceClock(2000);
  await missing.advance();
  assert.equal(missing.getFetches(), 1);
  assert.equal((await missing.readyWork()).length, 0);
  assert.match((await missing.status()).error ?? "", /missing artifact/i);

  // 3. Durable write is corrupted/oversized after lost put + staging loss -> fails closed without clobbering.
  let corruptPath = "";
  const corrupt = await runCase(
    "corrupt-durable",
    "00001237",
    ({ storageRoot, store }) => ({
      artifacts: {
        ...store,
        putSourceArchive: async (...args) => {
          const res = await store.putSourceArchive(...args);
          corruptPath = join(storageRoot, res.archive.location);
          await writeFile(corruptPath, "CORRUPTED-OVERSIZE-PAYLOAD-".repeat(4));
          await rm(args[1]);
          throw Error("response lost after durable put");
        },
      },
    }),
  );
  await corrupt.advance();
  corrupt.h.advanceClock(2000);
  await corrupt.advance();
  assert.equal(corrupt.getFetches(), 1);
  assert.equal((await corrupt.readyWork()).length, 0);
  assert.match(
    (await corrupt.status()).error ?? "",
    /corrupt|integrity|mismatch/i,
  );
  assert.equal(
    await readFile(corruptPath, "utf8"),
    "CORRUPTED-OVERSIZE-PAYLOAD-".repeat(4),
  );

  // 4. Staged file disappears BEFORE expected digest is recorded, even if unrelated durable bytes exist -> fails closed.
  let unrelatedPath = "";
  const unrecorded = await runCase(
    "unrecorded-expected",
    "00001238",
    ({ workRoot, storageRoot, store }) => ({
      artifacts: store,
      afterRun: async (_svc, _key, stepName) => {
        if (stepName !== "prepare") return;
        const pendingPath = join(
          workRoot,
          "prepare-sources",
          "pinal",
          "assessor",
          COMMIT_A,
          "pending-handoff.json",
        );
        const pending = JSON.parse(await readFile(pendingPath, "utf8")) as {
          runId: string;
          recordIndex: number;
          archivePath: string;
        }[];
        const key = sourceArtifactKey({
          fips: "04021",
          configCommit: COMMIT_A,
          sourceId: "assessor",
          runId: pending[0].runId,
          recordIndex: pending[0].recordIndex,
        });
        unrelatedPath = join(storageRoot, key);
        await mkdir(join(unrelatedPath, ".."), { recursive: true });
        await writeFile(unrelatedPath, "UNRELATED-EXISTING-BYTES");
        await rm(pending[0].archivePath);
      },
    }),
  );
  await unrecorded.advance();
  assert.equal(unrecorded.getFetches(), 1);
  assert.equal((await unrecorded.readyWork()).length, 0);
  assert.match(
    (await unrecorded.status()).error ?? "",
    /missing staged artifact/i,
  );
  assert.equal(
    await readFile(unrelatedPath, "utf8"),
    "UNRELATED-EXISTING-BYTES",
  );
});

test("SourceWorker on mocked S3 recovers from lost put response with staging loss, avoids normal-path readbacks, rejects mismatched refs and tampered staging, and fails closed on missing or corrupt objects", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "sw-s3-lost-put-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const bucket = "offline-s3-lost-put";
  const objects = new Map<string, Buffer>();
  const ownerKey = "progress/owners/pinal.json";
  objects.set(
    ownerKey,
    Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
  );

  let putCalls = 0;
  let getCalls = 0;
  let mode: "normal" | "lost-put" | "fail-before-write" | "corrupt-oversize" =
    "normal";
  let stagedToDrop: string | null = null;

  mockS3(t, bucket, objects, {
    onArtifactPut: async () => {
      putCalls++;
      if (mode === "fail-before-write") {
        mode = "normal";
        if (stagedToDrop) await rm(stagedToDrop);
        throw Error("network failure before S3 stored object");
      }
    },
    afterArtifactWrite: async (key) => {
      if (mode === "lost-put") {
        mode = "normal";
        if (stagedToDrop) await rm(stagedToDrop);
        throw Error("response lost after S3 committed bytes");
      }
      if (mode === "corrupt-oversize") {
        mode = "normal";
        objects.set(key, Buffer.alloc(16 * 1024, 0x78));
        if (stagedToDrop) await rm(stagedToDrop);
        throw Error("response lost after S3 write (corrupted)");
      }
    },
    onArtifactGet: () => {
      getCalls++;
    },
  });

  const makeWorker = async (name: string, parcelId: string) => {
    const workRoot = join(root, name);
    const csvPath = join(root, `${name}.csv`);
    await mkdir(workRoot, { recursive: true });
    await writeFile(csvPath, `parcel_id\n${parcelId}\n`);
    const cfg = readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: { provider: "s3", bucket, region: "us-east-2" },
        counties: {
          pinal: {
            enabled: true,
            owner: "studio",
            retryMs: 1000,
            ...pinalConfig(csvPath, 1),
          },
        },
      }),
    );
    const county = {
      ...(cfg.counties.pinal as SharedInputCountyConfig),
      county: "pinal",
    };
    let fetches = 0;
    const payload = `S3LOST:{"parcel_id":"${parcelId}"}`;
    const runtime = services(cfg, "http://127.0.0.1:1", async () => cfg, {
      root: workRoot,
      resolve: async () => ({
        cli: async (args) => {
          fetches++;
          const out = args[args.indexOf("--output-zip") + 1];
          await writeFile(out, payload);
          return {
            ok: true,
            report: { command: "prepare", operation: "fetch" },
          };
        },
        version: "2.11.0-local",
      }),
      gate: openGate,
    });
    t.after(() => runtime.close());
    const h = createRuntimeHarness(runtime.definitions as ServiceDef[], {
      beforeRun: async (_svc, _key, stepName) => {
        if (stepName !== "commit-artifact") return;
        const pendingPath = join(
          workRoot,
          "prepare-sources",
          "pinal",
          "assessor",
          COMMIT_A,
          "pending-handoff.json",
        );
        const pending = JSON.parse(await readFile(pendingPath, "utf8")) as {
          archivePath: string;
        }[];
        stagedToDrop = pending[0]?.archivePath ?? null;
      },
    });
    const advance = () =>
      h.invoke("SourceWorker", "pinal~assessor", "advance", {
        c: county,
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      });
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const readyWork = async () =>
      (
        await h.invoke<TransformWorkPage>(
          "DatasetTracker",
          dsKey,
          "listTransformWork",
          { transformId: "county" },
        )
      ).items;
    const status = () =>
      h.invoke<SourceWorkerStatus>("SourceWorker", "pinal~assessor", "status");
    return {
      cfg,
      workRoot,
      payload,
      h,
      advance,
      readyWork,
      status,
      getFetches: () => fetches,
    };
  };

  // 1. Normal path commits once with zero S3 GetObject readbacks.
  const normal = await makeWorker("normal", "S3-0001");
  await normal.advance();
  assert.equal(normal.getFetches(), 1);
  assert.equal(putCalls, 1);
  assert.equal(getCalls, 0);
  assert.equal((await normal.readyWork()).length, 1);

  // 2. Lost S3 put response + staging loss recovers via verified streamed GetObject without re-putting or refetching.
  putCalls = 0;
  getCalls = 0;
  mode = "lost-put";
  const recovered = await makeWorker("lost-put", "S3-0002");
  await recovered.advance();
  assert.equal(recovered.getFetches(), 1);
  assert.equal(putCalls, 1);
  assert.equal(getCalls, 0);
  assert.equal((await recovered.readyWork()).length, 0);
  recovered.h.advanceClock(2000);
  await recovered.advance();
  assert.equal(recovered.getFetches(), 1);
  assert.equal(putCalls, 1);
  assert.equal(getCalls, 1);
  assert.equal((await recovered.status()).error, undefined);
  const items = await recovered.readyWork();
  assert.equal(items.length, 1);
  const rec = await recovered.h.invoke<InputArchiveStatus>(
    "InputArchive",
    items[0].archiveId,
    "status",
  );
  const store = createArtifactStore(recovered.cfg.storage);
  const mat = await store.materialize(
    rec.archive,
    join(recovered.workRoot, "readback.zip"),
  );
  assert.equal(await readFile(mat.path, "utf8"), recovered.payload);

  // Cross-revision S3 ref is rejected by InputArchive.register even when bytes are identical.
  const revBFile = join(root, "rev-b.zip");
  await writeFile(revBFile, recovered.payload);
  const revBRef = await store.putSourceArchive(
    {
      fips: "04021",
      configCommit: COMMIT_B,
      sourceId: "assessor",
      runId: rec.runId,
      recordIndex: 1,
    },
    revBFile,
  );
  const revAId = sourceArchiveKey({
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: rec.runId,
    recordIndex: 2,
  });
  await assert.rejects(
    recovered.h.invoke("InputArchive", revAId, "register", {
      kind: "source",
      configCommit: COMMIT_A,
      county: rec.county,
      sourceId: "assessor",
      runId: rec.runId,
      recordIndex: 2,
      recordKey: rec.recordKey,
      row: rec.row,
      archive: revBRef.archive,
      consumers: [
        {
          kind: "transform",
          datasetId: "parcel_detail",
          transformId: "county",
          publicationGroup: "County",
        },
      ],
    }),
    /location mismatch/i,
  );

  // 3. Failed put before S3 write + staging loss fails closed (Missing artifact).
  mode = "fail-before-write";
  const missing = await makeWorker("missing-s3", "S3-0003");
  await missing.advance();
  missing.h.advanceClock(2000);
  await missing.advance();
  assert.equal(missing.getFetches(), 1);
  assert.equal((await missing.readyWork()).length, 0);
  assert.match((await missing.status()).error ?? "", /missing artifact/i);

  // 4. Corrupt/oversize S3 object after lost put + staging loss fails closed and preserves object.
  mode = "corrupt-oversize";
  const corrupt = await makeWorker("corrupt-s3", "S3-0004");
  await corrupt.advance();
  corrupt.h.advanceClock(2000);
  await corrupt.advance();
  assert.equal(corrupt.getFetches(), 1);
  assert.equal((await corrupt.readyWork()).length, 0);
  assert.match(
    (await corrupt.status()).error ?? "",
    /corrupt|integrity|mismatch/i,
  );

  // 5. Staged file tampering after expected integrity is captured fails closed before commit on both FS and S3.
  const tamperFile = join(root, "tamper.zip");
  await writeFile(tamperFile, "original-bytes");
  const tamperParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "tamper-run",
    recordIndex: 1,
  };
  await writeFile(tamperFile, "different-size-bytes");
  await assert.rejects(
    store.putSourceArchive(tamperParams, tamperFile, {
      sha256: sha256("original-bytes"),
      bytes: Buffer.byteLength("original-bytes"),
    }),
    /changed before commit/i,
  );
  assert.equal(objects.has(sourceArtifactKey(tamperParams)), false);

  const fsStore = createArtifactStore({
    provider: "filesystem",
    root: join(root, "tamper-fs"),
  });
  await writeFile(tamperFile, "XXXXXXXXXXXXXX");
  await assert.rejects(
    fsStore.putSourceArchive(tamperParams, tamperFile, {
      sha256: sha256("original-bytes"),
      bytes: Buffer.byteLength("original-bytes"),
    }),
    /changed before commit/i,
  );
  await assert.rejects(
    access(join(root, "tamper-fs", sourceArtifactKey(tamperParams))),
  );
});
