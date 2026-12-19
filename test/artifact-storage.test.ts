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
import { test } from "node:test";
import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
  UploadPartCommand,
} from "@aws-sdk/client-s3";
import {
  assembledArtifactKey,
  createArtifactStore,
  sourceArtifactKey,
  transformArtifactKey,
  transformOutputKey,
} from "../src/artifact-store.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  assembledArchiveKey,
  datasetTrackerKey,
  inputArchive,
  sourceArchiveKey,
  type InputArchiveStatus,
  type TransformWorkPage,
} from "../src/input-state.ts";
import type { Cli } from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";

const COMMIT_A = "a".repeat(40);
const COMMIT_B = "b".repeat(40);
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
  assert.equal(first.archiveId, expectedArchiveId);
  assert.deepEqual(first.archive, {
    kind: "storage",
    location: expectedKey,
    sha256: sha256(payload),
    bytes: payload.length,
  });

  // Idempotent replay with identical bytes succeeds without rewriting.
  const replay = await store.putSourceArchive(params, stagedFile);
  assert.equal(replay.created, false);
  assert.deepEqual(replay.archive, first.archive);

  // Remove the entire local staging directory; consumer still materializes from storage.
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

  // Empty local file rejected before creating anything in storage.
  await assert.rejects(store.putSourceArchive(baseParams, emptyFile), /empty/i);

  // Commit original evidence, then reject conflicting bytes without overwriting.
  const committed = await store.putSourceArchive(baseParams, fileA);
  await assert.rejects(store.putSourceArchive(baseParams, fileB), /conflict/i);
  const storedPath = join(storageRoot, committed.archive.location);
  assert.deepEqual(await readFile(storedPath), payloadA);

  // Cross-revision, cross-county, and cross-source keys are completely isolated.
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
  const keys = new Set([
    committed.archive.location,
    otherRev.archive.location,
    otherCounty.archive.location,
    otherSource.archive.location,
  ]);
  assert.equal(keys.size, 4);

  // Missing artifact fails without creating destination file.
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

  // Corrupt bytes (same size, flipped byte) reject and do not clobber existing dest.
  const sentinelDest = join(work, "existing.zip");
  await writeFile(sentinelDest, "keep-me");
  await writeFile(storedPath, Buffer.from("evidence-X-0001"));
  await assert.rejects(
    store.materialize(committed.archive, sentinelDest),
    /corrupt|integrity/i,
  );
  assert.equal(await readFile(sentinelDest, "utf8"), "keep-me");

  // Truncated size rejects before renaming and leaves no temp files behind.
  await writeFile(storedPath, Buffer.from("short"));
  await assert.rejects(
    store.materialize(committed.archive, sentinelDest),
    /corrupt|size/i,
  );
  assert.equal(await readFile(sentinelDest, "utf8"), "keep-me");
  assert.deepEqual(
    (await readdir(work)).filter((f) => f.startsWith(".materialize-")),
    [],
  );

  // Path containment & traversal rejection.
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
      /invalid artifact key/i,
    );
  }

  // Symlink containment inside storage root.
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

async function consumeStream(body: unknown): Promise<Buffer> {
  assert.ok(
    !Buffer.isBuffer(body),
    "S3 upload Body should stream rather than buffer the whole file",
  );
  const chunks: Buffer[] = [];
  for await (const chunk of body as AsyncIterable<Uint8Array>)
    chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}

test("mocked S3 store streams conditional single-part and multipart uploads, aborts failures, checks conflicts, and verifies streamed materialization", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "artifact-s3-"));
  const staging = join(root, "staging");
  const work = join(root, "work");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });
  await mkdir(work, { recursive: true });

  const bucket = "offline-artifacts-test";
  const objects = new Map<string, Buffer>();
  const uploads = new Map<
    string,
    { key: string; parts: Map<number, Buffer> }
  >();
  let uploadSeq = 0;
  let abortedUploads = 0;
  let uploadPartCalls = 0;
  let failUploadPartOnce = false;
  let raceMultipartWith: Buffer | undefined;

  t.mock.method(S3Client.prototype, "send", async (cmd: unknown) => {
    if (cmd instanceof PutObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      assert.equal(cmd.input.IfNoneMatch, "*");
      assert.equal(cmd.input.ContentType, "application/zip");
      const key = cmd.input.Key!;
      const body = await consumeStream(cmd.input.Body);
      assert.equal(cmd.input.ContentLength, body.length);
      assert.equal(
        cmd.input.ChecksumSHA256,
        Buffer.from(sha256(body), "hex").toString("base64"),
      );
      if (objects.has(key)) {
        throw Object.assign(new Error("PreconditionFailed"), {
          name: "PreconditionFailed",
          $metadata: { httpStatusCode: 412 },
        });
      }
      objects.set(key, body);
      return {};
    }
    if (cmd instanceof HeadObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const existing = objects.get(cmd.input.Key!);
      if (!existing) {
        throw Object.assign(new Error("NotFound"), {
          name: "NotFound",
          $metadata: { httpStatusCode: 404 },
        });
      }
      return { ContentLength: existing.length };
    }
    if (cmd instanceof CreateMultipartUploadCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      assert.equal(cmd.input.ContentType, "application/zip");
      const id = "up-" + ++uploadSeq;
      uploads.set(id, { key: cmd.input.Key!, parts: new Map() });
      return { UploadId: id };
    }
    if (cmd instanceof UploadPartCommand) {
      uploadPartCalls++;
      const up = uploads.get(cmd.input.UploadId!)!;
      assert.ok(up, "Unknown UploadId");
      const body = await consumeStream(cmd.input.Body);
      assert.equal(cmd.input.ContentLength, body.length);
      assert.equal(
        cmd.input.ChecksumSHA256,
        Buffer.from(sha256(body), "hex").toString("base64"),
      );
      if (failUploadPartOnce && cmd.input.PartNumber === 2) {
        failUploadPartOnce = false;
        throw Error("simulated part 2 network drop");
      }
      up.parts.set(cmd.input.PartNumber!, body);
      return { ETag: `"etag-${cmd.input.PartNumber}"` };
    }
    if (cmd instanceof CompleteMultipartUploadCommand) {
      assert.equal(cmd.input.IfNoneMatch, "*");
      const up = uploads.get(cmd.input.UploadId!)!;
      assert.ok(up);
      if (raceMultipartWith) {
        objects.set(up.key, raceMultipartWith);
        raceMultipartWith = undefined;
      }
      if (objects.has(up.key)) {
        throw Object.assign(new Error("PreconditionFailed"), {
          name: "PreconditionFailed",
          $metadata: { httpStatusCode: 412 },
        });
      }
      const ordered = (cmd.input.MultipartUpload?.Parts ?? []).map((p) => {
        const part = up.parts.get(p.PartNumber!);
        assert.ok(part);
        return part;
      });
      objects.set(up.key, Buffer.concat(ordered));
      uploads.delete(cmd.input.UploadId!);
      return {};
    }
    if (cmd instanceof AbortMultipartUploadCommand) {
      abortedUploads++;
      uploads.delete(cmd.input.UploadId!);
      return {};
    }
    if (cmd instanceof GetObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const existing = objects.get(cmd.input.Key!);
      if (!existing) {
        throw Object.assign(new Error("NoSuchKey"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      }
      return {
        ContentLength: existing.length,
        Body: chunkedBody(existing, 2048),
      };
    }
    throw Error("Unexpected S3 command");
  });

  const store = createArtifactStore(
    { provider: "s3", bucket, region: "us-east-2" },
    { multipartThresholdBytes: 4096, partSizeBytes: 2048 },
  );

  // Single-part conditional PUT, replay, conflict, and materialize after staging loss.
  const smallPayload = Buffer.from("PK\x03\x04s3-small-archive");
  const smallOther = Buffer.from("PK\x03\x04s3-different-archive");
  const smallFile = join(staging, "small.zip");
  const otherFile = join(staging, "other.zip");
  await writeFile(smallFile, smallPayload);
  await writeFile(otherFile, smallOther);

  const smallParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const s1 = await store.putSourceArchive(smallParams, smallFile);
  assert.equal(s1.created, true);
  const s1Replay = await store.putSourceArchive(smallParams, smallFile);
  assert.equal(s1Replay.created, false);
  assert.deepEqual(s1Replay.archive, s1.archive);
  await assert.rejects(
    store.putSourceArchive(smallParams, otherFile),
    /conflict/i,
  );
  assert.deepEqual(objects.get(s1.archive.location), smallPayload);

  // Multipart upload: mid-upload failure aborts upload and exposes no partial object.
  const bulkPayload = Buffer.alloc(6500, 0x42);
  bulkPayload[0] = 0x50;
  bulkPayload[bulkPayload.length - 1] = 0x4b;
  const bulkFile = join(staging, "bulk.zip");
  await writeFile(bulkFile, bulkPayload);
  const bulkParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "bulk_feed",
    runId: "bulk-" + COMMIT_A,
    recordIndex: 1,
  };

  failUploadPartOnce = true;
  await assert.rejects(
    store.putSourceArchive(bulkParams, bulkFile),
    /network drop/,
  );
  assert.equal(abortedUploads, 1);
  assert.equal(uploads.size, 0);
  assert.equal(objects.has(sourceArtifactKey(bulkParams)), false);

  // Retry succeeds via multipart (4 parts: 2048+2048+2048+356).
  uploadPartCalls = 0;
  const bulkStored = await store.putSourceArchive(bulkParams, bulkFile);
  assert.equal(bulkStored.created, true);
  assert.equal(uploadPartCalls, 4);
  assert.deepEqual(objects.get(bulkStored.archive.location), bulkPayload);

  // Idempotent replay of multipart object checks Head+Get without re-uploading parts.
  uploadPartCalls = 0;
  const bulkReplay = await store.putSourceArchive(bulkParams, bulkFile);
  assert.equal(bulkReplay.created, false);
  assert.equal(uploadPartCalls, 0);

  // Race during multipart completion: conflicting winner rejects and aborts multipart upload.
  const racedParams = { ...bulkParams, recordIndex: 2 };
  raceMultipartWith = Buffer.alloc(bulkPayload.length, 0x99);
  await assert.rejects(
    store.putSourceArchive(racedParams, bulkFile),
    /conflict/i,
  );
  assert.equal(uploads.size, 0);
  assert.deepEqual(
    objects.get(sourceArtifactKey(racedParams)),
    Buffer.alloc(bulkPayload.length, 0x99),
  );

  // Delete staging and materialize bulk archive from mocked S3.
  await rm(staging, { recursive: true, force: true });
  const matPath = join(work, "bulk-s3.zip");
  const mat = await store.materialize(bulkStored.archive, matPath);
  assert.equal(mat.bytes, bulkPayload.length);
  assert.equal(mat.sha256, sha256(bulkPayload));
  assert.deepEqual(await readFile(matPath), bulkPayload);

  // Missing and tampered S3 objects fail without clobbering dest.
  await assert.rejects(
    store.materialize(
      {
        ...s1.archive,
        location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/s-${"f".repeat(64)}.zip`,
      },
      join(work, "missing-s3.zip"),
    ),
    /missing artifact/i,
  );
  const tampered = Buffer.from(smallPayload);
  tampered[0] ^= 0xff;
  objects.set(s1.archive.location, tampered);
  const keepPath = join(work, "keep-s3.zip");
  await writeFile(keepPath, "untouched");
  await assert.rejects(
    store.materialize(s1.archive, keepPath),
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
  const sharedSrc = await store.putSourceArchive(
    {
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId: "list-abc",
      recordIndex: 1,
    },
    sharedSrcFile,
  );

  const txCountyFile = join(staging, "tx-county.zip");
  const txTaxFile = join(staging, "tx-tax.zip");
  const txSalesFile = join(staging, "tx-sales.zip");
  await writeFile(txCountyFile, "validated-county-zip");
  await writeFile(txTaxFile, "validated-tax-zip");
  await writeFile(txSalesFile, "validated-sales-zip");

  const countyOut = await store.putTransformOutput(
    {
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "county",
      publicationGroup: "County",
      inputArchiveId: sharedSrc.archiveId,
    },
    txCountyFile,
  );
  const taxOut = await store.putTransformOutput(
    {
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "tax",
      publicationGroup: "Tax",
      inputArchiveId: sharedSrc.archiveId,
    },
    txTaxFile,
  );
  const salesOut = await store.putTransformOutput(
    {
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "sales_history",
      publicationGroup: "Sales History",
      inputArchiveId: sharedSrc.archiveId,
    },
    txSalesFile,
  );

  assert.equal(
    salesOut.outputId,
    transformOutputKey({
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "sales_history",
      publicationGroup: "Sales History",
      inputArchiveId: sharedSrc.archiveId,
    }),
  );
  assert.equal(
    salesOut.archive.location,
    transformArtifactKey({
      fips: "04021",
      configCommit: COMMIT_A,
      datasetId: "parcel_detail",
      transformId: "sales_history",
      publicationGroup: "Sales History",
      inputArchiveId: sharedSrc.archiveId,
    }),
  );
  assert.ok(!salesOut.archive.location.includes(" "));
  assert.equal(
    new Set([countyOut.outputId, taxOut.outputId, salesOut.outputId]).size,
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
  const s1InputId = sourceArchiveKey({
    fips: "06067",
    configCommit: COMMIT_A,
    sourceId: "permits_services1",
    runId: "2026-12-01-backfill-initial",
    recordIndex: 1,
  });
  const s5InputId = sourceArchiveKey({
    fips: "06067",
    configCommit: COMMIT_A,
    sourceId: "permits_services5",
    runId: "2026-12-01-backfill-initial",
    recordIndex: 1,
  });
  const sac1Out = await store.putTransformOutput(
    {
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s1",
      transformId: "permits_s1",
      publicationGroup: "Property Improvement",
      inputArchiveId: s1InputId,
    },
    sac1File,
  );
  const sac5Out = await store.putTransformOutput(
    {
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s5",
      transformId: "permits_s5",
      publicationGroup: "Property Improvement",
      inputArchiveId: s5InputId,
    },
    sac5File,
  );
  assert.notEqual(sac1Out.outputId, sac5Out.outputId);
  assert.notEqual(sac1Out.archive.location, sac5Out.archive.location);

  // Idempotence and conflict check on transform outputs.
  const sac1Replay = await store.putTransformOutput(
    {
      fips: "06067",
      configCommit: COMMIT_A,
      datasetId: "permits_s1",
      transformId: "permits_s1",
      publicationGroup: "Property Improvement",
      inputArchiveId: s1InputId,
    },
    sac1File,
  );
  assert.equal(sac1Replay.created, false);
  await assert.rejects(
    store.putTransformOutput(
      {
        fips: "06067",
        configCommit: COMMIT_A,
        datasetId: "permits_s1",
        transformId: "permits_s1",
        publicationGroup: "Property Improvement",
        inputArchiveId: s1InputId,
      },
      sac5File,
    ),
    /conflict/i,
  );

  // Reject invalid inputArchiveId on transform outputs.
  await assert.rejects(
    store.putTransformOutput(
      {
        fips: "06067",
        configCommit: COMMIT_A,
        datasetId: "permits_s1",
        transformId: "permits_s1",
        publicationGroup: "Property Improvement",
        inputArchiveId: "../not-an-archive-id",
      },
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
  const asmStored = await store.putAssembledArchive(asmParams, asmFile);
  assert.equal(asmStored.created, true);
  assert.equal(asmStored.archiveId, assembledArchiveKey(asmParams));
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
      inputArchiveId: asmStored.archiveId,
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

  // 4. Compatible legacy local ref materialization (with and without integrity fields).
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
      {
        kind: "local",
        location: legacyFile,
        sha256: "0".repeat(64),
        bytes: legacyBytes.length,
      },
      join(work, "legacy-bad.zip"),
    ),
    /corrupt|integrity/i,
  );
  await assert.rejects(
    store.materialize(
      { kind: "local", location: join(work, "does-not-exist.zip") },
      join(work, "legacy-missing.zip"),
    ),
    /missing/i,
  );

  // 5. InputArchive.register rejects invalid or conflicting StorageArchiveRef metadata.
  const state = new Map<string, unknown>();
  const regFn = (
    inputArchive as unknown as {
      object: {
        register: (ctx: unknown, input: unknown) => Promise<unknown>;
      };
    }
  ).object.register;
  const ctxFor = (key: string) => ({
    key,
    get: async (k: string) => structuredClone(state.get(k) ?? null),
    set: (k: string, v: unknown) => state.set(k, structuredClone(v)),
    date: { now: async () => 1700000000000 },
  });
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
    regFn(ctxFor(sharedSrc.archiveId), {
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
    regFn(ctxFor(sharedSrc.archiveId), {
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
  await regFn(ctxFor(sharedSrc.archiveId), {
    ...baseReg,
    archive: sharedSrc.archive,
  });
  await assert.rejects(
    regFn(ctxFor(sharedSrc.archiveId), {
      ...baseReg,
      archive: { ...sharedSrc.archive, sha256: "0".repeat(64) },
    }),
    /conflicting/i,
  );
});

type HandlerFn = (ctx: unknown, input?: unknown) => Promise<unknown>;
type ServiceDef = { name: string; object?: Record<string, HandlerFn> };

function createRuntimeHarness(
  definitions: ServiceDef[],
  hooks?: {
    beforeRun?: (
      service: string,
      key: string,
      name: string,
    ) => Promise<void> | void;
    afterRun?: (
      service: string,
      key: string,
      name: string,
    ) => Promise<void> | void;
    beforeInvoke?: (service: string, key: string, method: string) => void;
  },
) {
  const byName = new Map(
    definitions.filter((d) => d.object).map((d) => [d.name, d.object!]),
  );
  const stores = new Map<string, Map<string, unknown>>();
  let now = Date.parse("2026-12-19T12:00:00Z");

  const makeCtx = (service: string, key: string) => {
    const id = service + "::" + key;
    const state = stores.get(id) ?? stores.set(id, new Map()).get(id)!;
    let inRun = false;
    const guard = (op: string) => {
      if (inRun)
        throw Error(`Restate ctx.${op} must never be called inside ctx.run`);
    };
    const makeClient =
      (sendOnly: boolean) => (def: { name: string }, target: string) =>
        new Proxy(
          {},
          {
            get: (_t, method: string) => async (input: unknown) => {
              guard(sendOnly ? "objectSendClient" : "objectClient");
              if (sendOnly) return null;
              return invoke(def.name, target, method, input);
            },
          },
        );
    return {
      key,
      get: async (k: string) => {
        guard("get");
        return structuredClone(state.get(k) ?? null);
      },
      set: (k: string, v: unknown) => {
        guard("set");
        state.set(k, structuredClone(v));
      },
      date: {
        now: async () => {
          guard("date.now");
          return now;
        },
      },
      run: async (name: string, fn: () => Promise<unknown>) => {
        guard("run");
        await hooks?.beforeRun?.(service, key, name);
        inRun = true;
        let out: unknown;
        try {
          out = await fn();
        } finally {
          inRun = false;
        }
        await hooks?.afterRun?.(service, key, name);
        return out;
      },
      objectClient: makeClient(false),
      objectSendClient: makeClient(true),
    };
  };

  async function invoke<T = unknown>(
    service: string,
    key: string,
    method: string,
    input?: unknown,
  ): Promise<T> {
    hooks?.beforeInvoke?.(service, key, method);
    const fn = byName.get(service)?.[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(makeCtx(service, key), structuredClone(input))) as T;
  }

  return {
    invoke,
    advanceClock(ms: number) {
      now += ms;
    },
  };
}

function pinalPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      "Sales History": ["sales_history"],
    },
  };
}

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
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax", "Sales History"],
          sources: {
            assessor: {
              list: csvPath,
              batchSize: 1,
              pacing: { minGapMs: 100, concurrency: 1 },
            },
          },
        },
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
    gate: () => ({
      acquire: async () => "permit",
      release: async () => {},
      challenge: async () => {},
    }),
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

  // Delete all local prepare-sources working files; shared consumers still materialize from storage.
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

  t.mock.method(S3Client.prototype, "send", async (cmd: unknown) => {
    if (cmd instanceof PutObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      const body = Buffer.isBuffer(cmd.input.Body)
        ? cmd.input.Body
        : await consumeStream(cmd.input.Body);
      if (key.startsWith("artifacts/")) putCalls++;
      if (objects.has(key) && cmd.input.IfNoneMatch === "*") {
        throw Object.assign(new Error("PreconditionFailed"), {
          name: "PreconditionFailed",
          $metadata: { httpStatusCode: 412 },
        });
      }
      objects.set(key, body);
      if (key.startsWith("artifacts/") && failPutOnceAfterWrite) {
        failPutOnceAfterWrite = false;
        throw Error("simulated socket reset after S3 committed bytes");
      }
      return {};
    }
    if (cmd instanceof GetObjectCommand) {
      const existing = objects.get(cmd.input.Key!);
      if (!existing) {
        throw Object.assign(new Error("NoSuchKey"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      }
      if (cmd.input.Key!.startsWith("artifacts/")) {
        return {
          ContentLength: existing.length,
          Body: chunkedBody(existing, 16),
        };
      }
      return { Body: { transformToByteArray: async () => existing } };
    }
    throw Error("Unexpected S3 command");
  });

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "s3", bucket, region: "us-east-2" },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          state: "AZ",
          retryMs: 1000,
          hosts: ["assessor.pinal.example.org"],
          dataGroups: ["County", "Tax", "Sales History"],
          sources: {
            assessor: {
              list: csvPath,
              batchSize: 1,
              pacing: { minGapMs: 100, concurrency: 1 },
            },
          },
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
    gate: () => ({
      acquire: async () => "permit",
      release: async () => {},
      challenge: async () => {},
    }),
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
        // Remove the staged zip file on disk while keeping pending-handoff.json intact.
        const sourceRoot = join(
          workRoot,
          "prepare-sources",
          "pinal",
          "assessor",
          COMMIT_A,
        );
        const entries = await readdir(sourceRoot);
        for (const e of entries) {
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

  // Record 1: S3 commits bytes then socket resets before pending-handoff records archive.
  failPutOnceAfterWrite = true;
  await advance();
  assert.equal(fetches, 1);
  assert.equal(putCalls, 1);
  // InputArchive must NOT be registered when commit-artifact failed!
  assert.equal(
    (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        {
          transformId: "county",
        },
      )
    ).items.length,
    0,
  );

  // Retry after retryMs: no refetch, 412 idempotence verifies bytes, then crash after commit & lose local prepared/.
  h.advanceClock(2000);
  crashAfterCommitDeleteStagingOnce = true;
  await assert.rejects(
    () => advance(),
    /simulated crash after commit-artifact/,
  );
  assert.equal(fetches, 1);

  // Next retry: local prepared/0001.zip is GONE, yet pending-handoff.json has durable StorageArchiveRef -> registers without refetch or extra PUT!
  const putsBeforeFinalRetry = putCalls;
  await advance();
  assert.equal(fetches, 1);
  assert.equal(putCalls, putsBeforeFinalRetry);
  const items1 = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      {
        transformId: "county",
      },
    )
  ).items;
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

  // Record 2: owner changes between prepare and commit-artifact -> refuses to write S3 or register!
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
  assert.equal(
    (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        {
          transformId: "county",
        },
      )
    ).items.length,
    1,
  );

  // Restore owner, pre-populate conflicting bytes at Record 2's S3 key -> must reject conflict without overwriting or registering!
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
  assert.equal(
    (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        {
          transformId: "county",
        },
      )
    ).items.length,
    1,
  );
});
