import assert from "node:assert/strict";
import fs, { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import { test, type TestContext } from "node:test";
import { setTimeout as wait } from "node:timers/promises";
import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { createArtifactStore } from "../src/artifact-store.ts";
import {
  assembleConsumerId,
  assembledArtifactKey,
  datasetTrackerKey,
  inputArchive,
  sourceArchiveKey,
  sourceArtifactKey,
  transformArtifactKey,
  transformConsumerId,
  type ClaimCleanupResult,
  type InputArchiveStatus,
  type SourceInputPage,
  type StorageArchiveRef,
  type TransformWorkPage,
} from "../src/input-state.ts";
import { transformWorkerKey } from "../src/dataset-dispatch.ts";
import type { CountyPlan } from "../src/county-plan.ts";
import {
  publicationHandoffKey,
  type PublicationHandoffPage,
} from "../src/publication-handoff.ts";
import { readConfig, type SharedInputCountyConfig } from "../src/config.ts";
import { start } from "../src/main.ts";
import {
  elephantCli,
  type AtlasClient,
  type Cli,
  type CountyPage,
} from "../src/mortgage-publish.ts";
import { services } from "../src/services.ts";
import { sharedPublisherKey } from "../src/shared-publisher.ts";
import {
  COMMIT_A,
  COMMIT_B,
  cliFlag,
  createRuntimeHarness,
  fakeAssembleReport,
  fakeTransformReport,
  handleFakeFetch,
  hillsboroughPlan,
  openGate,
  pacing,
  pinalConfig,
  pinalPlan,
  setupSharedNode,
  sha256,
  startRestate,
  validateOk,
  writeOwner,
  type ServiceDef,
} from "./shared-input-harness.ts";

test("filesystem deleteInputArchive deletes only exact verified source/assembled keys, handles already-missing, and rejects transform/legacy/malformed/tampered/symlink targets", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-fs-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const srcFile = join(staging, "src.zip");
  const asmFile = join(staging, "asm.zip");
  const txFile = join(staging, "tx.zip");
  const revBFile = join(staging, "revb.zip");
  await writeFile(srcFile, Buffer.from("PK\x03\x04source-input-1"));
  await writeFile(asmFile, Buffer.from("PK\x03\x04assembled-input-1"));
  await writeFile(txFile, Buffer.from("PK\x03\x04validated-output-1"));
  await writeFile(revBFile, Buffer.from("PK\x03\x04other-revision-1"));

  const srcParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const asmParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_enriched",
    runId: "asm-1",
    recordKey: "parcel-100",
  };
  const srcCommitted = await store.putSourceArchive(srcParams, srcFile);
  const asmCommitted = await store.putAssembledArchive(asmParams, asmFile);
  const revBCommitted = await store.putSourceArchive(
    { ...srcParams, configCommit: COMMIT_B },
    revBFile,
  );
  const txParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId: "county",
    publicationGroup: "County",
    inputArchiveId: srcCommitted.archive.location
      .split("/")
      .at(-1)!
      .replace(/\.zip$/, ""),
  };
  const txCommitted = await store.putTransformOutput(txParams, txFile);

  const legacyPath = join(storageRoot, "documents", "AZ", "pinal", "doc.pdf");
  await mkdir(dirname(legacyPath), { recursive: true });
  await writeFile(legacyPath, Buffer.from("%PDF-1.4\n%%EOF"));

  // Rejects transform outputs, legacy keys, prefixes, malformed keys, and mismatched refs.
  await assert.rejects(
    store.deleteInputArchive(
      txCommitted.archive,
      transformArtifactKey(txParams),
    ),
    /input artifact key|refus|invalid/i,
  );
  assert.equal(
    existsSync(join(storageRoot, txCommitted.archive.location)),
    true,
  );

  await assert.rejects(
    store.deleteInputArchive(
      {
        kind: "storage",
        location: "documents/AZ/pinal/doc.pdf",
        sha256: srcCommitted.archive.sha256,
        bytes: 14,
      },
      "documents/AZ/pinal/doc.pdf",
    ),
    /input artifact key|invalid/i,
  );
  assert.equal(existsSync(legacyPath), true);

  await assert.rejects(
    store.deleteInputArchive(
      {
        ...srcCommitted.archive,
        location: `artifacts/v1/04021/${COMMIT_A}/sources/assessor/`,
      },
      `artifacts/v1/04021/${COMMIT_A}/sources/assessor/`,
    ),
    /input artifact key|invalid/i,
  );

  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey({ ...srcParams, configCommit: COMMIT_B }),
    ),
    /mismatch/i,
  );

  await assert.rejects(
    store.deleteInputArchive(
      {
        kind: "local",
        location: srcFile,
      } as unknown as StorageArchiveRef,
      sourceArtifactKey(srcParams),
    ),
    /storage|invalid/i,
  );
  assert.equal(existsSync(srcFile), true);

  // Rejects integrity mismatch (tampered bytes) without deleting.
  const srcStoredPath = join(storageRoot, srcCommitted.archive.location);
  const originalSrc = await readFile(srcStoredPath);
  await writeFile(srcStoredPath, Buffer.from("PK\x03\x04tampered-input"));
  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey(srcParams),
    ),
    /integrity|mismatch/i,
  );
  assert.equal(existsSync(srcStoredPath), true);
  await writeFile(srcStoredPath, originalSrc);

  // Deletes exact owned source archive, then handles already-missing idempotently.
  const del1 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del1, { alreadyMissing: false });
  assert.equal(existsSync(srcStoredPath), false);

  const del2 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del2, { alreadyMissing: true });

  // Deletes exact owned assembled archive.
  const delAsm = await store.deleteInputArchive(
    asmCommitted.archive,
    assembledArtifactKey(asmParams),
  );
  assert.deepEqual(delAsm, { alreadyMissing: false });
  assert.equal(
    existsSync(join(storageRoot, asmCommitted.archive.location)),
    false,
  );

  // Unrelated revision, transform output, and legacy document remain untouched.
  assert.equal(
    existsSync(join(storageRoot, revBCommitted.archive.location)),
    true,
  );
  assert.equal(
    existsSync(join(storageRoot, txCommitted.archive.location)),
    true,
  );
  assert.equal(existsSync(legacyPath), true);

  // Rejects symlink replacement at target key without unlinking target or link.
  const outsideFile = join(root, "outside.zip");
  await writeFile(outsideFile, originalSrc);
  await symlink(outsideFile, srcStoredPath);
  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey(srcParams),
    ),
    /symlink/i,
  );
  assert.equal(existsSync(outsideFile), true);
});

test("filesystem deleteInputArchive guards inode identity, containment, and alreadyMissing when target changes after hashing before unlink", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-fs-race-"));
  const storageRoot = join(root, "storage");
  const staging = join(root, "staging");
  t.after(() => rm(root, { recursive: true, force: true }));
  await mkdir(staging, { recursive: true });

  const store = createArtifactStore({
    provider: "filesystem",
    root: storageRoot,
  });

  const origReadStream = fs.createReadStream;
  let hook: ((target: string) => void) | undefined;
  let hookedTarget = "";
  fs.createReadStream = function (path, ...args) {
    const stream = origReadStream(path, ...args);
    if (String(path) === hookedTarget && hook) {
      const fn = hook;
      hook = undefined;
      stream.once("end", () => fn(String(path)));
    }
    return stream;
  };
  syncBuiltinESMExports();
  t.after(() => {
    fs.createReadStream = origReadStream;
    syncBuiltinESMExports();
  });

  const staged = join(staging, "src.zip");
  const original = "original";
  const replacement = "replaced";
  await writeFile(staged, original);
  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-race-1",
    recordIndex: 1,
  };
  const { archive } = await store.putSourceArchive(params, staged);
  const target = join(storageRoot, archive.location);
  hookedTarget = target;

  // 1. Atomic rename replacement after hashing finishes fails closed and leaves replacement intact.
  let swapped = false;
  hook = () => {
    fs.writeFileSync(staged, replacement);
    fs.renameSync(staged, target);
    swapped = true;
  };
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /changed|identity|integrity|mismatch/i,
  );
  assert.equal(swapped, true);
  assert.equal(await readFile(target, "utf8"), replacement);

  // 2. Replacing target with a symlink after hashing finishes fails closed without deleting target or symlink.
  await writeFile(target, original);
  const outsideFile = join(root, "outside-swap.zip");
  await writeFile(outsideFile, original);
  hook = () => {
    fs.unlinkSync(target);
    fs.symlinkSync(outsideFile, target);
  };
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /symlink|changed/i,
  );
  assert.equal(existsSync(outsideFile), true);
  assert.equal(fs.lstatSync(target).isSymbolicLink(), true);
  await rm(target);

  // 3. Replacing parent directory with a symlink after hashing finishes fails closed.
  await writeFile(target, original);
  const parentDir = dirname(target);
  const savedParent = parentDir + ".saved";
  const outsideDir = join(root, "outside-dir");
  await mkdir(outsideDir, { recursive: true });
  const outsideTarget = join(outsideDir, archive.location.split("/").at(-1)!);
  await writeFile(outsideTarget, replacement);
  hook = () => {
    fs.renameSync(parentDir, savedParent);
    fs.symlinkSync(outsideDir, parentDir);
  };
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /symlink|changed/i,
  );
  assert.equal(await readFile(outsideTarget, "utf8"), replacement);
  await rm(parentDir);
  await rename(savedParent, parentDir);

  // 4. Disappearing after hashing finishes returns alreadyMissing: true.
  hook = () => {
    fs.unlinkSync(target);
  };
  const gone = await store.deleteInputArchive(archive, archive.location);
  assert.deepEqual(gone, { alreadyMissing: true });
});

function mockS3ForCleanup(
  t: TestContext,
  bucket: string,
  objects: Map<string, Buffer>,
  options?: {
    onHead?: (key: string) => Promise<void> | void;
    headEtag?: (key: string, data: Buffer) => string | undefined;
    onDelete?: (key: string, ifMatch?: string) => Promise<void> | void;
  },
) {
  const calls: string[] = [];
  const deleteIfMatches: (string | undefined)[] = [];
  const etagFor = (data: Buffer) => `"${sha256(data)}"`;
  t.mock.method(S3Client.prototype, "send", async (cmd: unknown) => {
    if (cmd instanceof PutObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      calls.push("put:" + key);
      let data: Buffer;
      if (cmd.input.Body instanceof Readable) {
        const chunks: Buffer[] = [];
        for await (const chunk of cmd.input.Body)
          chunks.push(Buffer.from(chunk as Uint8Array));
        data = Buffer.concat(chunks);
      } else {
        data = Buffer.from(cmd.input.Body as Uint8Array);
      }
      if (objects.has(key) && cmd.input.IfNoneMatch === "*") {
        throw Object.assign(new Error("PreconditionFailed"), {
          name: "PreconditionFailed",
          $metadata: { httpStatusCode: 412 },
        });
      }
      objects.set(key, data);
      return {};
    }
    if (cmd instanceof HeadObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      calls.push("head:" + key);
      const data = objects.get(key);
      if (!data) {
        throw Object.assign(new Error("NotFound"), {
          name: "NotFound",
          $metadata: { httpStatusCode: 404 },
        });
      }
      const res = {
        ETag: options?.headEtag ? options.headEtag(key, data) : etagFor(data),
        ContentLength: data.length,
        ChecksumSHA256: Buffer.from(sha256(data), "hex").toString("base64"),
      };
      await options?.onHead?.(key);
      return res;
    }
    if (cmd instanceof GetObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      calls.push("get:" + key);
      const data = objects.get(key);
      if (!data) {
        throw Object.assign(new Error("NoSuchKey"), {
          name: "NoSuchKey",
          $metadata: { httpStatusCode: 404 },
        });
      }
      if (key.startsWith("artifacts/")) {
        return { ContentLength: data.length, Body: Readable.from([data]) };
      }
      return { Body: { transformToByteArray: async () => data } };
    }
    if (cmd instanceof DeleteObjectCommand) {
      assert.equal(cmd.input.Bucket, bucket);
      const key = cmd.input.Key!;
      calls.push("delete:" + key);
      deleteIfMatches.push(cmd.input.IfMatch);
      await options?.onDelete?.(key, cmd.input.IfMatch);
      const current = objects.get(key);
      if (cmd.input.IfMatch !== undefined) {
        if (!current) {
          throw Object.assign(new Error("NoSuchKey"), {
            name: "NoSuchKey",
            $metadata: { httpStatusCode: 404 },
          });
        }
        if (
          cmd.input.IfMatch !== "*" &&
          cmd.input.IfMatch !== etagFor(current)
        ) {
          throw Object.assign(new Error("PreconditionFailed"), {
            name: "PreconditionFailed",
            $metadata: { httpStatusCode: 412 },
          });
        }
      }
      objects.delete(key);
      return {};
    }
    throw Error(
      "Unexpected S3 command: " +
        (cmd as { constructor?: { name?: string } })?.constructor?.name,
    );
  });
  return { calls, deleteIfMatches };
}

test("mocked S3 deleteInputArchive verifies HeadObject integrity, deletes exact single key, handles NotFound, and refuses tampered or transform keys", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-s3-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const objects = new Map<string, Buffer>();
  const s3 = mockS3ForCleanup(t, "test-bucket", objects);

  const store = createArtifactStore({
    provider: "s3",
    bucket: "test-bucket",
    region: "us-east-1",
  });

  const srcFile = join(root, "src.zip");
  const asmFile = join(root, "asm.zip");
  const txFile = join(root, "tx.zip");
  const srcBytes = Buffer.from("PK\x03\x04s3-source-bytes");
  const asmBytes = Buffer.from("PK\x03\x04s3-assembled-bytes");
  const txBytes = Buffer.from("PK\x03\x04s3-validated-output");
  await writeFile(srcFile, srcBytes);
  await writeFile(asmFile, asmBytes);
  await writeFile(txFile, txBytes);

  const srcParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const asmParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_enriched",
    runId: "asm-1",
    recordKey: "parcel-100",
  };
  const srcCommitted = await store.putSourceArchive(srcParams, srcFile);
  const asmCommitted = await store.putAssembledArchive(asmParams, asmFile);
  const txParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    datasetId: "parcel_detail",
    transformId: "county",
    publicationGroup: "County",
    inputArchiveId: srcCommitted.archive.location
      .split("/")
      .at(-1)!
      .replace(/\.zip$/, ""),
  };
  const txCommitted = await store.putTransformOutput(txParams, txFile);

  // Tampered bytes in S3 fail HeadObject integrity check without calling DeleteObject.
  objects.set(
    srcCommitted.archive.location,
    Buffer.from("PK\x03\x04wrong-bytes-size"),
  );
  await assert.rejects(
    store.deleteInputArchive(
      srcCommitted.archive,
      sourceArtifactKey(srcParams),
    ),
    /integrity|mismatch/i,
  );
  assert.equal(objects.has(srcCommitted.archive.location), true);
  assert.equal(s3.calls.filter((c) => c.startsWith("delete:")).length, 0);
  objects.set(srcCommitted.archive.location, srcBytes);

  // Normal S3 delete uses HeadObject ChecksumSHA256 without downloading GetObject.
  s3.calls.length = 0;
  const del1 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del1, { alreadyMissing: false });
  assert.equal(objects.has(srcCommitted.archive.location), false);
  assert.deepEqual(s3.calls, [
    "head:" + srcCommitted.archive.location,
    "delete:" + srcCommitted.archive.location,
  ]);

  // Already-missing returns alreadyMissing: true without calling DeleteObject.
  s3.calls.length = 0;
  const del2 = await store.deleteInputArchive(
    srcCommitted.archive,
    sourceArtifactKey(srcParams),
  );
  assert.deepEqual(del2, { alreadyMissing: true });
  assert.deepEqual(s3.calls, ["head:" + srcCommitted.archive.location]);

  // Deletes exact assembled archive via HeadObject ChecksumSHA256 + DeleteObject.
  s3.calls.length = 0;
  const delAsm = await store.deleteInputArchive(
    asmCommitted.archive,
    assembledArtifactKey(asmParams),
  );
  assert.deepEqual(delAsm, { alreadyMissing: false });
  assert.equal(objects.has(asmCommitted.archive.location), false);
  assert.deepEqual(s3.calls, [
    "head:" + asmCommitted.archive.location,
    "delete:" + asmCommitted.archive.location,
  ]);

  // Refuses transform outputs; validated output remains intact in S3.
  await assert.rejects(
    store.deleteInputArchive(
      txCommitted.archive,
      transformArtifactKey(txParams),
    ),
    /input artifact key|refus|invalid/i,
  );
  assert.equal(objects.has(txCommitted.archive.location), true);
});

test("mocked S3 deleteInputArchive binds DeleteObject with concrete IfMatch ETag, fails closed on missing/invalid ETag or 412 race, and treats 404 on DeleteObject as alreadyMissing", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-store-s3-etag-"));
  t.after(() => rm(root, { recursive: true, force: true }));

  const objects = new Map<string, Buffer>();
  let badEtag: string | undefined;
  let useBadEtag = false;
  let onHeadAction: ((key: string) => void) | undefined;
  const s3 = mockS3ForCleanup(t, "test-bucket", objects, {
    headEtag: (_key, data) => (useBadEtag ? badEtag : `"${sha256(data)}"`),
    onHead: (key) => {
      const action = onHeadAction;
      onHeadAction = undefined;
      action?.(key);
    },
  });

  const store = createArtifactStore({
    provider: "s3",
    bucket: "test-bucket",
    region: "us-east-1",
  });

  const srcFile = join(root, "src.zip");
  const original = Buffer.from("PK\x03\x04s3-etag-original");
  const replacement = Buffer.from("PK\x03\x04s3-etag-replaced");
  await writeFile(srcFile, original);

  const srcParams = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-etag-1",
    recordIndex: 1,
  };
  const { archive } = await store.putSourceArchive(srcParams, srcFile);

  // Missing or invalid ETags fail closed without issuing DeleteObject.
  for (const invalid of [
    undefined,
    "",
    "   ",
    "*",
    '"*"',
    '""',
    'W/"weak-etag"',
    "unquoted-etag",
    '"a", "b"',
  ]) {
    useBadEtag = true;
    badEtag = invalid;
    s3.calls.length = 0;
    await assert.rejects(
      store.deleteInputArchive(archive, archive.location),
      /etag/i,
    );
    assert.deepEqual(s3.calls, ["head:" + archive.location]);
    assert.deepEqual(objects.get(archive.location), original);
  }
  useBadEtag = false;

  // Replacement between HeadObject and DeleteObject triggers 412 via IfMatch and preserves replacement.
  s3.calls.length = 0;
  s3.deleteIfMatches.length = 0;
  onHeadAction = (key) => {
    objects.set(key, replacement);
  };
  await assert.rejects(
    store.deleteInputArchive(archive, archive.location),
    /precondition|changed|412/i,
  );
  assert.deepEqual(s3.deleteIfMatches, [`"${sha256(original)}"`]);
  assert.deepEqual(objects.get(archive.location), replacement);

  // Disappearing between HeadObject and conditional DeleteObject (404) returns alreadyMissing: true.
  objects.set(archive.location, original);
  s3.deleteIfMatches.length = 0;
  onHeadAction = (key) => {
    objects.delete(key);
  };
  const gone = await store.deleteInputArchive(archive, archive.location);
  assert.deepEqual(gone, { alreadyMissing: true });
  assert.deepEqual(s3.deleteIfMatches, [`"${sha256(original)}"`]);

  // Valid matching ETag deletes with exact IfMatch header.
  objects.set(archive.location, original);
  s3.deleteIfMatches.length = 0;
  const del = await store.deleteInputArchive(archive, archive.location);
  assert.deepEqual(del, { alreadyMissing: false });
  assert.deepEqual(s3.deleteIfMatches, [`"${sha256(original)}"`]);
  assert.equal(objects.has(archive.location), false);
});

test("InputArchive serializes cleanup claim with consumer registration, preserves exact idempotent replays, rejects new readers after claim/delete, and excludes local refs", async () => {
  const h = createRuntimeHarness([inputArchive as unknown as ServiceDef]);
  const county = {
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
  };
  const params = {
    fips: "04021",
    configCommit: COMMIT_A,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
  };
  const arcId = sourceArchiveKey(params);
  const location = sourceArtifactKey(params);
  const ref: StorageArchiveRef = {
    kind: "storage",
    location,
    sha256: sha256("payload-1"),
    bytes: 9,
  };
  const tx = (transformId: string, publicationGroup: string) => ({
    kind: "transform" as const,
    datasetId: "parcel_detail",
    transformId,
    publicationGroup,
  });

  const regInput = {
    kind: "source" as const,
    configCommit: COMMIT_A,
    county,
    sourceId: "assessor",
    runId: "list-1",
    recordIndex: 1,
    recordKey: "r-1",
    row: '{"parcel":"1"}',
    archive: ref,
    consumers: [tx("county", "County"), tx("tax", "Tax")],
  };
  await h.invoke("InputArchive", arcId, "register", regInput);

  // Retained while consumers are pending/ready.
  const s0 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(s0.cleanupEligible, false);
  assert.equal(s0.cleanup.phase, "retained");
  const claimRetained = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimRetained.outcome, "retained");

  // Complete both consumers -> eligible (unclaimed).
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "county"),
    status: "completed",
  });
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "tax"),
    status: "completed",
  });
  const sEligible = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(sEligible.cleanupEligible, true);
  assert.equal(sEligible.cleanup.phase, "eligible");

  // Reference mismatch refuses claim harmlessly without locking archive.
  const claimMismatch = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: sha256("other"),
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimMismatch.outcome, "reference_mismatch");
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", arcId, "status"))
      .cleanup.phase,
    "eligible",
  );

  // Adding a consumer BEFORE claim succeeds and returns archive to retained.
  const expanded = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(expanded.created, false);
  assert.equal(expanded.status.cleanup.phase, "retained");
  const claimAfterExpand = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimAfterExpand.outcome, "retained");

  // Complete the third consumer, then claim cleanup atomically.
  await h.invoke("InputArchive", arcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "sales_history"),
    status: "completed",
  });
  const claimed1 = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimed1.outcome, "claimed");
  assert.equal(claimed1.attempt, 1);

  // Adding a NEW consumer after claim MUST fail closed.
  await assert.rejects(
    h.invoke("InputArchive", arcId, "register", {
      ...regInput,
      consumers: [
        tx("county", "County"),
        tx("tax", "Tax"),
        tx("sales_history", "Sales History"),
        tx("deeds", "Deeds"),
      ],
    }),
    /deleting|cannot add consumer/i,
  );

  // Exact idempotent replay while deleting succeeds without resetting cleanup.
  const replayWhileDeleting = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(replayWhileDeleting.created, false);
  assert.equal(replayWhileDeleting.status.cleanup.phase, "deleting");

  // Failure records backoff; early re-claim returns backoff; due re-claim increments attempt.
  const now = Date.parse("2026-12-19T10:00:00Z");
  await h.invoke("InputArchive", arcId, "failCleanup", {
    attempt: 1,
    error: "S3 503 SlowDown",
    nextRetryAt: now + 5000,
  });
  const claimTooEarly = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimTooEarly.outcome, "backoff");

  h.advanceClock(5000);
  const claimed2 = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimed2.outcome, "claimed");
  assert.equal(claimed2.attempt, 2);

  // Complete cleanup -> deleted; subsequent claims return already_deleted.
  const done = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "completeCleanup",
    { attempt: 2, alreadyMissing: false },
  );
  assert.equal(done.cleanup.phase, "deleted");
  assert.equal(done.cleanup.alreadyMissing, false);

  const claimAfterDelete = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    arcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: location,
      expectedSha256: ref.sha256,
      expectedBytes: ref.bytes,
    },
  );
  assert.equal(claimAfterDelete.outcome, "already_deleted");

  // Adding a NEW consumer after deletion fails closed; exact replay succeeds harmlessly.
  await assert.rejects(
    h.invoke("InputArchive", arcId, "register", {
      ...regInput,
      consumers: [
        tx("county", "County"),
        tx("tax", "Tax"),
        tx("sales_history", "Sales History"),
        tx("deeds", "Deeds"),
      ],
    }),
    /deleted|cannot add consumer/i,
  );
  const replayAfterDelete = await h.invoke<{
    created: boolean;
    status: InputArchiveStatus;
  }>("InputArchive", arcId, "register", {
    ...regInput,
    consumers: [
      tx("county", "County"),
      tx("tax", "Tax"),
      tx("sales_history", "Sales History"),
    ],
  });
  assert.equal(replayAfterDelete.created, false);
  assert.equal(replayAfterDelete.status.cleanup.phase, "deleted");

  // Local compatibility archive reference is never claimed for durable deletion.
  const localParams = { ...params, recordIndex: 2 };
  const localArcId = sourceArchiveKey(localParams);
  await h.invoke("InputArchive", localArcId, "register", {
    ...regInput,
    recordIndex: 2,
    recordKey: "r-2",
    archive: { kind: "local", location: "/tmp/local-compat.zip" },
    consumers: [tx("county", "County")],
  });
  await h.invoke("InputArchive", localArcId, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "county"),
    status: "completed",
  });
  const localStatus = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    localArcId,
    "status",
  );
  assert.equal(localStatus.cleanupEligible, true);
  assert.equal(localStatus.cleanup.phase, "local");
  const claimLocal = await h.invoke<ClaimCleanupResult>(
    "InputArchive",
    localArcId,
    "claimCleanup",
    {
      configCommit: COMMIT_A,
      expectedLocation: "/tmp/local-compat.zip",
      expectedSha256: ref.sha256,
      expectedBytes: 9,
    },
  );
  assert.equal(claimLocal.outcome, "not_storage");
});

function pinalCli(
  prefix: string,
  options?: {
    onTransform?: (tx: string) => { ok: false; report: unknown } | undefined;
    extra?: Cli;
  },
): Cli {
  return async (args, timeoutMs, env) => {
    if (args[0] === "prepare" && args[1] === "fetch")
      return handleFakeFetch(args, (row) => `${prefix}-RAW:${row}`);
    if (args[0] === "transform") {
      const tx = cliFlag(args, "--transform");
      const failRes = options?.onTransform?.(tx);
      if (failRes) return failRes;
      const inputBytes = await readFile(cliFlag(args, "--input-zip"), "utf8");
      await writeFile(
        cliFlag(args, "--output-zip"),
        `${prefix}-TX:${tx}:${inputBytes}`,
      );
      return fakeTransformReport({
        transform: tx,
        dataset: "parcel_detail",
        dataGroup:
          tx === "county" ? "County" : tx === "tax" ? "Tax" : "Sales History",
        state: "AZ",
        county: "Pinal",
        commit: env?.ELEPHANT_CLI_CONFIGURATIONS_REF ?? COMMIT_A,
      });
    }
    if (args[0] === "validate") return validateOk();
    if (options?.extra) return options.extra(args, timeoutMs, env);
    throw Error("Unexpected CLI args: " + args.join(" "));
  };
}

test("shared-mode automatic cleanup retains one source across three consumers while Tax fails and retries, deletes exact source archive once all complete, and keeps all validated outputs intact", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-pinal-3c-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\n00123-45\n");

  let failTaxOnce = true;
  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 1000, ...pinalConfig(csvPath, 1) },
    pinalCli("VALIDATED", {
      onTransform: (tx) => {
        if (tx === "tax" && failTaxOnce) {
          failTaxOnce = false;
          return { ok: false, report: { error: "transient tax parse error" } };
        }
      },
    }),
  );
  t.after(() => runtime.close());

  const plan = pinalPlan(COMMIT_A);
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });

  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const work = await h.invoke<TransformWorkPage>(
    "DatasetTracker",
    dsKey,
    "listTransformWork",
    { transformId: "county" },
  );
  assert.equal(work.items.length, 1);
  const arcId = work.items[0].archiveId;
  const arc0 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(arc0.archive.kind, "storage");
  const srcStoredPath = join(root, arc0.archive.location);
  assert.equal(existsSync(srcStoredPath), true);

  const wakeTx = (transformId: string, publicationGroup: string) =>
    h.invoke(
      "TransformWorker",
      transformWorkerKey("04021", "parcel_detail", transformId, COMMIT_A),
      "wake",
      { c, plan, datasetId: "parcel_detail", transformId, publicationGroup },
    );

  // 1. County completes -> source still retained, no cleanup sent.
  h.sent.length = 0;
  await wakeTx("county", "County");
  assert.equal(h.sent.filter((m) => m.to === "InputCleanup").length, 0);
  assert.equal(existsSync(srcStoredPath), true);

  // 2. Sales History completes -> source still retained by Tax.
  h.sent.length = 0;
  await wakeTx("sales_history", "Sales History");
  assert.equal(h.sent.filter((m) => m.to === "InputCleanup").length, 0);
  assert.equal(existsSync(srcStoredPath), true);

  // 3. Tax fails -> source MUST stay intact while Tax is failed/retrying.
  h.sent.length = 0;
  await wakeTx("tax", "Tax");
  assert.equal(h.sent.filter((m) => m.to === "InputCleanup").length, 0);
  assert.equal(existsSync(srcStoredPath), true);
  const mid = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(mid.cleanup.phase, "retained");
  assert.deepEqual(mid.retainedBy, [
    transformConsumerId("parcel_detail", "tax"),
  ]);

  // 4. Tax retries and succeeds -> async InputCleanup is dispatched (non-blocking).
  h.advanceClock(1000);
  h.sent.length = 0;
  await wakeTx("tax", "Tax");
  const cleanupMsgs = h.sent.filter((m) => m.to === "InputCleanup");
  assert.equal(cleanupMsgs.length, 1);
  assert.equal(cleanupMsgs[0].key, arcId);
  assert.equal(cleanupMsgs[0].method, "cleanup");
  // Non-blocking: source file not yet deleted until InputCleanup executes.
  assert.equal(existsSync(srcStoredPath), true);

  // Execute InputCleanup -> deletes exact source archive and records deleted status.
  const outcome = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    cleanupMsgs[0].key,
    cleanupMsgs[0].method,
    cleanupMsgs[0].input,
  );
  assert.equal(outcome.outcome, "deleted");
  assert.equal(existsSync(srcStoredPath), false);

  const after = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(after.cleanupEligible, true);
  assert.equal(after.cleanup.phase, "deleted");
  assert.equal(after.cleanup.attempt, 1);
  assert.equal(after.cleanup.alreadyMissing, false);

  // All 3 validated transform outputs remain intact in storage and PublicationHandoff.
  for (const group of ["County", "Tax", "Sales History"]) {
    const page = await h.invoke<PublicationHandoffPage>(
      "PublicationHandoff",
      publicationHandoffKey("04021", group),
      "listOutputs",
      { configCommit: COMMIT_A },
    );
    assert.equal(page.items.length, 1);
    assert.equal(existsSync(join(root, page.items[0].archive.location)), true);
  }
});

async function pumpQueue(
  h: ReturnType<typeof createRuntimeHarness>,
  filter: (m: (typeof h.sent)[number]) => boolean,
  maxSteps = 40,
) {
  let ran = 0;
  for (let i = 0; i < maxSteps; i++) {
    const idx = h.sent.findIndex(filter);
    if (idx === -1) break;
    const [msg] = h.sent.splice(idx, 1);
    await h.invoke(msg.to, msg.key, msg.method, msg.input);
    ran++;
  }
  return ran;
}

test("mixed pass-through and explicit assembler retains shared source during slow second fetch, releases source inputs after assembler ack + pass-through, and releases assembled archive after all downstream transforms", async (t) => {
  for (const passThroughFirst of [true, false]) {
    const root = await mkdtemp(
      join(tmpdir(), `cleanup-hills-${passThroughFirst ? "pt" : "asm"}-`),
    );
    t.after(() => rm(root, { recursive: true, force: true }));
    const assessorCsv = join(root, "assessor.csv");
    const permitsCsv = join(root, "permits.csv");
    await writeFile(assessorCsv, "parcel_id\n00501\n");
    await writeFile(permitsCsv, "parcel_id\n00501\n");

    const { c, h, runtime } = await setupSharedNode(
      root,
      "hillsborough",
      {
        state: "FL",
        retryMs: 1000,
        hosts: [
          "assessor.hillsborough.example.org",
          "permits.hillsborough.example.org",
        ],
        dataGroups: ["County", "Tax", "Sales History"],
        sources: {
          assessor: {
            hosts: ["assessor.hillsborough.example.org"],
            list: assessorCsv,
            batchSize: 1,
            pacing,
          },
          permits: {
            hosts: ["permits.hillsborough.example.org"],
            list: permitsCsv,
            batchSize: 1,
            pacing,
          },
        },
      },
      async (args) => {
        if (args[0] === "prepare" && args[1] === "fetch")
          return handleFakeFetch(args, (row, src) => `SRC:${src}:${row}`);
        if (args[0] === "prepare" && args[1] === "assemble") {
          const inputsPath = cliFlag(args, "--inputs");
          const outDir = cliFlag(args, "--output");
          const manifest = JSON.parse(await readFile(inputsPath, "utf8")) as {
            inputs: {
              source_id: string;
              key: string;
              ref: string | null;
              sha256: string;
            }[];
          };
          const recordKey = "00501";
          const digest = sha256(recordKey);
          const relArchive = `records/${digest.slice(0, 2)}/${digest}.zip`;
          const absArchive = join(outDir, relArchive);
          await mkdir(dirname(absArchive), { recursive: true });
          const payload = Buffer.from("ASSEMBLED:00501");
          await writeFile(absArchive, payload);
          const indexLine = JSON.stringify({
            record_key: recordKey,
            archive: relArchive,
            archive_sha256: sha256(payload),
            captures: manifest.inputs.length,
            sources: manifest.inputs.map((inp) => ({
              source_id: inp.source_id,
              key: inp.key,
              ref: inp.ref ?? null,
              sha256: inp.sha256,
            })),
          });
          await writeFile(join(outDir, "index.jsonl"), indexLine + "\n");
          return fakeAssembleReport({
            state: "FL",
            county: "Hillsborough",
            dataset: "parcel_enriched",
            assembler: "by_parcel",
            inputsPath,
            outDir,
            commit: COMMIT_A,
            count: 1,
            sources: { assessor: 1, permits: 1 },
          });
        }
        if (args[0] === "transform") {
          const tx = cliFlag(args, "--transform");
          const inputBytes = await readFile(
            cliFlag(args, "--input-zip"),
            "utf8",
          );
          await writeFile(
            cliFlag(args, "--output-zip"),
            `TX:${tx}:${inputBytes}`,
          );
          const isCounty = tx === "county";
          return fakeTransformReport({
            transform: tx,
            dataset: isCounty ? "parcel_detail" : "parcel_enriched",
            dataGroup: isCounty
              ? "County"
              : tx === "enriched_tax"
                ? "Tax"
                : "Sales History",
            state: "FL",
            county: "Hillsborough",
            commit: COMMIT_A,
          });
        }
        if (args[0] === "validate") return validateOk();
        throw Error("Unexpected CLI args: " + args.join(" "));
      },
    );
    t.after(() => runtime.close());

    const plan = hillsboroughPlan(COMMIT_A);
    const asmKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_A);

    // Fetch assessor first while slow permits source has NOT fetched yet.
    await h.invoke("SourceWorker", "hillsborough~assessor", "advance", {
      c,
      plan,
      sourceId: "assessor",
    });
    const assessorArcId = (
      await h.invoke<SourceInputPage>(
        "DatasetTracker",
        asmKey,
        "listSourceInputs",
        { sourceId: "assessor" },
      )
    ).archiveIds[0];
    const assessorArc = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      assessorArcId,
      "status",
    );
    const assessorPath = join(root, assessorArc.archive.location);
    assert.equal(existsSync(assessorPath), true);

    const runCountyTx = () =>
      h.invoke(
        "TransformWorker",
        transformWorkerKey("12057", "parcel_detail", "county", COMMIT_A),
        "wake",
        {
          c,
          plan,
          datasetId: "parcel_detail",
          transformId: "county",
          publicationGroup: "County",
        },
      );

    if (passThroughFirst) {
      // County pass-through completes while slow permits is still missing.
      h.sent.length = 0;
      await runCountyTx();
      assert.equal(h.sent.filter((m) => m.to === "InputCleanup").length, 0);
      assert.equal(existsSync(assessorPath), true);
      const mid = await h.invoke<InputArchiveStatus>(
        "InputArchive",
        assessorArcId,
        "status",
      );
      assert.deepEqual(mid.retainedBy, [assembleConsumerId("parcel_enriched")]);
    }

    // Now slow permits source finishes.
    await h.invoke("SourceWorker", "hillsborough~permits", "advance", {
      c,
      plan,
      sourceId: "permits",
    });
    const permitsArcId = (
      await h.invoke<SourceInputPage>(
        "DatasetTracker",
        asmKey,
        "listSourceInputs",
        { sourceId: "permits" },
      )
    ).archiveIds[0];
    const permitsArc = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      permitsArcId,
      "status",
    );
    const permitsPath = join(root, permitsArc.archive.location);
    assert.equal(existsSync(permitsPath), true);

    // Pump DatasetAssembler through stage -> assemble -> commit -> ack -> done.
    await pumpQueue(h, (m) => m.to === "DatasetAssembler");
    const asmJob = await h.invoke<{ phase: string }>(
      "DatasetAssembler",
      asmKey,
      "status",
    );
    assert.equal(asmJob.phase, "done");

    // Pump InputCleanup messages dispatched by DatasetAssembler ack.
    await pumpQueue(h, (m) => m.to === "InputCleanup");

    // Permits fed only the assembler -> deleted immediately after assembler ack.
    assert.equal(existsSync(permitsPath), false);
    assert.equal(
      (
        await h.invoke<InputArchiveStatus>(
          "InputArchive",
          permitsArcId,
          "status",
        )
      ).cleanup.phase,
      "deleted",
    );

    if (passThroughFirst) {
      // Assessor had both county and assembler complete -> deleted after assembler ack.
      assert.equal(existsSync(assessorPath), false);
      assert.equal(
        (
          await h.invoke<InputArchiveStatus>(
            "InputArchive",
            assessorArcId,
            "status",
          )
        ).cleanup.phase,
        "deleted",
      );
    } else {
      // Assembler finished BEFORE county pass-through -> assessor MUST STAY INTACT!
      assert.equal(existsSync(assessorPath), true);
      const mid = await h.invoke<InputArchiveStatus>(
        "InputArchive",
        assessorArcId,
        "status",
      );
      assert.deepEqual(mid.retainedBy, [
        transformConsumerId("parcel_detail", "county"),
      ]);
      // Now county completes -> assessor becomes eligible and gets deleted.
      await runCountyTx();
      await pumpQueue(h, (m) => m.to === "InputCleanup");
      assert.equal(existsSync(assessorPath), false);
      assert.equal(
        (
          await h.invoke<InputArchiveStatus>(
            "InputArchive",
            assessorArcId,
            "status",
          )
        ).cleanup.phase,
        "deleted",
      );
    }

    // Assembled archive stays intact until BOTH enriched_tax and enriched_sales complete.
    const asmWork = await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      asmKey,
      "listTransformWork",
      { transformId: "enriched_tax" },
    );
    assert.equal(asmWork.items.length, 1);
    const asmArcId = asmWork.items[0].archiveId;
    const asmArc = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      asmArcId,
      "status",
    );
    const asmPath = join(root, asmArc.archive.location);
    assert.equal(existsSync(asmPath), true);

    await h.invoke(
      "TransformWorker",
      transformWorkerKey("12057", "parcel_enriched", "enriched_tax", COMMIT_A),
      "wake",
      {
        c,
        plan,
        datasetId: "parcel_enriched",
        transformId: "enriched_tax",
        publicationGroup: "Tax",
      },
    );
    await pumpQueue(h, (m) => m.to === "InputCleanup");
    assert.equal(existsSync(asmPath), true);

    await h.invoke(
      "TransformWorker",
      transformWorkerKey(
        "12057",
        "parcel_enriched",
        "enriched_sales",
        COMMIT_A,
      ),
      "wake",
      {
        c,
        plan,
        datasetId: "parcel_enriched",
        transformId: "enriched_sales",
        publicationGroup: "Sales History",
      },
    );
    await pumpQueue(h, (m) => m.to === "InputCleanup");
    assert.equal(existsSync(asmPath), false);
    assert.equal(
      (await h.invoke<InputArchiveStatus>("InputArchive", asmArcId, "status"))
        .cleanup.phase,
      "deleted",
    );

    // All 3 validated outputs remain intact.
    for (const group of ["County", "Tax", "Sales History"]) {
      const page = await h.invoke<PublicationHandoffPage>(
        "PublicationHandoff",
        publicationHandoffKey("12057", group),
        "listOutputs",
        { configCommit: COMMIT_A },
      );
      assert.equal(page.items.length, 1);
      assert.equal(
        existsSync(join(root, page.items[0].archive.location)),
        true,
      );
    }
  }
});

test("SourceWorker reclaims local staging copies safely while coordinating ready checkpoints, receipts, retries, unrelated folders, other revisions, and legacy directories", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-staging-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\nP-001\nP-002\n");

  // Seed unrelated folders, another revision, and a legacy prepare/ directory that MUST stay intact.
  const sourceRootA = join(
    root,
    "prepare-sources",
    "pinal",
    "assessor",
    COMMIT_A,
  );
  const sourceRootB = join(
    root,
    "prepare-sources",
    "pinal",
    "assessor",
    COMMIT_B,
  );
  const unrelatedDir = join(sourceRootA, "keep-unrelated");
  const legacyDir = join(
    root,
    "prepare",
    "pinal",
    "County",
    "2026-12-01",
    "prepared",
  );
  await mkdir(unrelatedDir, { recursive: true });
  await mkdir(sourceRootB, { recursive: true });
  await mkdir(legacyDir, { recursive: true });
  await writeFile(join(unrelatedDir, "notes.txt"), "keep-me");
  await writeFile(join(sourceRootB, "other-rev.zip"), "other-revision-bytes");
  await writeFile(join(legacyDir, "0001.zip"), "legacy-prepared-zip");

  let failRow2Once = true;
  let fetchCount = 0;
  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 1000, ...pinalConfig(csvPath, 1) },
    async (args) => {
      if (args[0] === "prepare" && args[1] === "fetch") {
        fetchCount++;
        const row = await readFile(cliFlag(args, "--input"), "utf8");
        if (row.includes("P-002") && failRow2Once) {
          failRow2Once = false;
          return { ok: false, report: { error: "transient row 2 error" } };
        }
        await writeFile(cliFlag(args, "--output-zip"), "STAGED:" + row);
        return { ok: true, report: { command: "prepare", operation: "fetch" } };
      }
      throw Error("Unexpected CLI args: " + args.join(" "));
    },
  );
  t.after(() => runtime.close());

  const plan = pinalPlan(COMMIT_A);
  const advance = () =>
    h.invoke("SourceWorker", "pinal~assessor", "advance", {
      c,
      plan,
      sourceId: "assessor",
    });

  // Batch 1 (batchSize 1): fetches row 1, commits durable archive, reclaims prepared/0001.zip,
  // but keeps runDir (rows.jsonl, progress.json, empty prepared/) because row 2 remains.
  await advance();
  const runDirs1 = (await readdir(sourceRootA)).filter((n) =>
    n.startsWith("list-"),
  );
  assert.equal(runDirs1.length, 1);
  const runId = runDirs1[0];
  const runDir = join(sourceRootA, runId);
  assert.equal(existsSync(join(runDir, "prepared", "0001.zip")), false);
  assert.equal(existsSync(join(runDir, "records", "0001.json")), false);
  assert.equal(existsSync(join(runDir, "rows.jsonl")), true);
  assert.equal(existsSync(join(runDir, "progress.json")), true);
  assert.equal(
    existsSync(join(sourceRootA, ".completed", "list-fetched.jsonl")),
    true,
  );
  // Durable source archive exists in ArtifactStore even though staging copy was reclaimed.
  const arc1 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    sourceArchiveKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId,
      recordIndex: 1,
    }),
    "status",
  );
  assert.equal(existsSync(join(root, arc1.archive.location)), true);

  // Batch 2: row 2 fails -> retry state in progress.json & rows.jsonl MUST stay intact.
  await advance();
  assert.equal(existsSync(join(runDir, "rows.jsonl")), true);
  const progAfterFail = JSON.parse(
    await readFile(join(runDir, "progress.json"), "utf8"),
  ) as { next: number; failed: { record: number }[] };
  assert.equal(progAfterFail.next, 2);
  assert.equal(progAfterFail.failed.length, 1);
  assert.equal(progAfterFail.failed[0].record, 2);

  // Simulate crash after deliver(2) wrote prepared/0002.zip + pending-handoff.json,
  // BEFORE progress.json cleared ready=2 and BEFORE list-fetched.jsonl appended row 2.
  const row2 = '{"parcel_id":"P-002"}';
  const prepared2 = join(runDir, "prepared", "0002.zip");
  await writeFile(prepared2, "STAGED:" + row2);
  await writeFile(
    join(runDir, "progress.json"),
    JSON.stringify({
      ...progAfterFail,
      failed: [],
      ready: 2,
    }),
  );
  await writeFile(
    join(sourceRootA, "pending-handoff.json"),
    JSON.stringify([
      {
        runId,
        recordIndex: 2,
        row: row2,
        archivePath: prepared2,
      },
    ]),
  );

  // Advance clock past retry backoff; SourceWorker drains pending-handoff, clears ready=2,
  // appends list-fetched.jsonl, reclaims prepared/0002.zip, then finishes receipt and reclaims runDir.
  h.advanceClock(1000);
  const fetchesBeforeDrain = fetchCount;
  await advance();
  await advance();
  assert.equal(
    fetchCount,
    fetchesBeforeDrain,
    "Drained row 2 must not be refetched after ready checkpoint coordination",
  );

  // Finished runDir is reclaimed, while .completed receipt, row ledger, unrelated folders,
  // other revision, and legacy prepare/ remain intact.
  assert.equal(existsSync(runDir), false);
  assert.equal(
    existsSync(join(sourceRootA, ".completed", `${runId}.json`)),
    true,
  );
  const fetchedLedger = await readFile(
    join(sourceRootA, ".completed", "list-fetched.jsonl"),
    "utf8",
  );
  assert.ok(fetchedLedger.includes("P-001"));
  assert.ok(fetchedLedger.includes("P-002"));
  assert.equal(existsSync(join(unrelatedDir, "notes.txt")), true);
  assert.equal(existsSync(join(sourceRootB, "other-rev.zip")), true);
  assert.equal(existsSync(join(legacyDir, "0001.zip")), true);
  const arc2 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    sourceArchiveKey({
      fips: "04021",
      configCommit: COMMIT_A,
      sourceId: "assessor",
      runId,
      recordIndex: 2,
    }),
    "status",
  );
  assert.equal(existsSync(join(root, arc2.archive.location)), true);

  // Tampered pending-handoff archivePath outside sourceRoot fails closed and never deletes outside file.
  await writeFile(csvPath, "parcel_id\nP-001\nP-002\nP-003\n");
  const outsideFile = join(root, "outside-must-stay.zip");
  await writeFile(outsideFile, "outside-data");
  await writeFile(
    join(sourceRootA, "pending-handoff.json"),
    JSON.stringify([
      {
        runId,
        recordIndex: 1,
        row: '{"parcel_id":"P-001"}',
        archivePath: outsideFile,
        archive: arc1.archive,
      },
    ]),
  );
  await advance();
  assert.equal(existsSync(outsideFile), true);
  const swStatus = await h.invoke<{ error?: string }>(
    "SourceWorker",
    "pinal~assessor",
    "status",
  );
  assert.match(
    swStatus.error ?? "",
    /staging|outside|mismatch|unsafe|ack-handoff/i,
  );
});

test("SourceWorker anchors staging validation at work root, rejects symlinked revision/.completed/ledger/lock/pending/receipt before touching them, preserves recovery on replay", async (t) => {
  // 1. Revision root replaced with symlink to COMMIT_B before ack-handoff.
  {
    const root = await mkdtemp(join(tmpdir(), "cleanup-stage-symroot-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const csvPath = join(root, "list.csv");
    await writeFile(csvPath, "parcel_id\nP-001\nP-002\n");
    const parent = join(root, "prepare-sources", "pinal", "assessor");
    const a = join(parent, COMMIT_A);
    const b = join(parent, COMMIT_B);
    let otherZip = "";
    let swapped = false;
    let fetches = 0;

    const { c, h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalConfig(csvPath, 1),
      async (args) => {
        if (args[0] === "prepare" && args[1] === "fetch") fetches++;
        return handleFakeFetch(args, (row) => "capture:" + row);
      },
      {
        beforeRun: async (_svc, _key, step) => {
          if (step !== "ack-handoff" || swapped) return;
          swapped = true;
          const [p] = JSON.parse(
            await readFile(join(a, "pending-handoff.json"), "utf8"),
          ) as { runId: string }[];
          await rename(a, a + ".saved");
          await mkdir(join(b, p.runId, "prepared"), { recursive: true });
          await symlink(b, a);
          otherZip = join(b, p.runId, "prepared", "0001.zip");
          await writeFile(otherZip, "other revision");
        },
      },
    );
    t.after(() => runtime.close());
    const advance = () =>
      h.invoke("SourceWorker", "pinal~assessor", "advance", {
        c,
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      });

    await advance();
    assert.ok(otherZip);
    assert.equal(await readFile(otherZip, "utf8"), "other revision");
    assert.equal(existsSync(join(b, ".lock")), false);
    const err1 = await h.invoke<{ error?: string }>(
      "SourceWorker",
      "pinal~assessor",
      "status",
    );
    assert.match(err1.error ?? "", /symlink|unsafe|staging/i);

    // Replay while still symlinked also fails closed without touching COMMIT_B.
    const blocked1 = (
      await h.invoke<{ blockedUntil?: number }>(
        "SourceWorker",
        "pinal~assessor",
        "status",
      )
    ).blockedUntil!;
    h.advanceClock(c.retryMs + 1);
    await advance();
    const status2 = await h.invoke<{ error?: string; blockedUntil?: number }>(
      "SourceWorker",
      "pinal~assessor",
      "status",
    );
    assert.ok((status2.blockedUntil ?? 0) > blocked1);
    assert.match(status2.error ?? "", /symlink|unsafe|staging/i);
    assert.equal(await readFile(otherZip, "utf8"), "other revision");
    assert.equal(existsSync(join(b, ".lock")), false);

    // Restore valid revision directory; replay drains pending without refetching P-001.
    await rm(a);
    await rename(a + ".saved", a);
    const [pendingSaved] = JSON.parse(
      await readFile(join(a, "pending-handoff.json"), "utf8"),
    ) as { runId: string; archivePath: string }[];
    assert.equal(existsSync(pendingSaved.archivePath), true);
    const fetchesBeforeRecovery = fetches;
    h.advanceClock(c.retryMs + 1);
    await advance();
    assert.equal(
      fetches,
      fetchesBeforeRecovery,
      "Recovery drains P-001 from pending-handoff without refetching it",
    );
    assert.equal(existsSync(pendingSaved.archivePath), false);
    assert.equal(await readFile(otherZip, "utf8"), "other revision");
    await advance();
    assert.equal(fetches, fetchesBeforeRecovery + 1);
  }

  // 2. Ready checkpoint recovery with symlinked .completed leaves B's ledger intact and pending recoverable.
  {
    const root = await mkdtemp(join(tmpdir(), "cleanup-stage-symcomp-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const csvPath = join(root, "list.csv");
    await writeFile(csvPath, "parcel_id\nP-001\nP-002\n");
    const parent = join(root, "prepare-sources", "pinal", "assessor");
    const a = join(parent, COMMIT_A);
    const b = join(parent, COMMIT_B);
    let otherLedger = "";
    let runId = "";
    let swapped = false;
    let fetches = 0;

    const { c, h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalConfig(csvPath, 1),
      async (args) => {
        if (args[0] === "prepare" && args[1] === "fetch") fetches++;
        return handleFakeFetch(args, (row) => "capture:" + row);
      },
      {
        beforeRun: async (_svc, _key, step) => {
          if (step !== "ack-handoff" || swapped) return;
          swapped = true;
          const [p] = JSON.parse(
            await readFile(join(a, "pending-handoff.json"), "utf8"),
          ) as { runId: string }[];
          runId = p.runId;
          const checkpoint = join(a, runId, "progress.json");
          const progress = JSON.parse(await readFile(checkpoint, "utf8"));
          await writeFile(
            checkpoint,
            JSON.stringify({ ...progress, ready: 1 }),
          );
          await rename(join(a, ".completed"), join(a, ".completed.saved"));
          await mkdir(b, { recursive: true });
          await symlink(b, join(a, ".completed"));
          otherLedger = join(b, "list-fetched.jsonl");
          await writeFile(otherLedger, '{"parcel_id":"P-003"}\n');
        },
      },
    );
    t.after(() => runtime.close());
    const advance = () =>
      h.invoke("SourceWorker", "pinal~assessor", "advance", {
        c,
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      });

    await advance();
    assert.equal(
      await readFile(otherLedger, "utf8"),
      '{"parcel_id":"P-003"}\n',
    );
    // Pending handoff, ready checkpoint, and staged ZIP remain intact for recovery.
    const pendingAfter = JSON.parse(
      await readFile(join(a, "pending-handoff.json"), "utf8"),
    ) as { runId: string; archivePath: string }[];
    assert.equal(pendingAfter.length, 1);
    assert.equal(existsSync(pendingAfter[0].archivePath), true);
    const progressAfter = JSON.parse(
      await readFile(join(a, runId, "progress.json"), "utf8"),
    ) as { ready?: number };
    assert.equal(progressAfter.ready, 1);

    // Replay while still symlinked rejects cleanly without mutating B or A.
    const blockedComp = (
      await h.invoke<{ blockedUntil?: number }>(
        "SourceWorker",
        "pinal~assessor",
        "status",
      )
    ).blockedUntil!;
    h.advanceClock(c.retryMs + 1);
    await advance();
    const statusComp = await h.invoke<{
      error?: string;
      blockedUntil?: number;
    }>("SourceWorker", "pinal~assessor", "status");
    assert.ok((statusComp.blockedUntil ?? 0) > blockedComp);
    assert.match(statusComp.error ?? "", /symlink|unsafe|staging/i);
    assert.equal(
      await readFile(otherLedger, "utf8"),
      '{"parcel_id":"P-003"}\n',
    );
    assert.equal(existsSync(pendingAfter[0].archivePath), true);

    // Restore valid .completed; replay completes recovery without refetching P-001.
    await rm(join(a, ".completed"));
    await rename(join(a, ".completed.saved"), join(a, ".completed"));
    const fetchesBeforeRecovery = fetches;
    h.advanceClock(c.retryMs + 1);
    await advance();
    assert.equal(fetches, fetchesBeforeRecovery);
    assert.equal(
      await readFile(otherLedger, "utf8"),
      '{"parcel_id":"P-003"}\n',
    );
    assert.match(
      await readFile(join(a, ".completed", "list-fetched.jsonl"), "utf8"),
      /P-001/,
    );
    assert.equal(existsSync(pendingAfter[0].archivePath), false);
    await advance();
    assert.equal(fetches, fetchesBeforeRecovery + 1);
  }

  // 3. Symlinked ledger file, .lock, pending-handoff.json, and receipt fail closed without touching targets.
  {
    const root = await mkdtemp(join(tmpdir(), "cleanup-stage-symfiles-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const csvPath = join(root, "list.csv");
    await writeFile(csvPath, "parcel_id\nP-001\n");
    const parent = join(root, "prepare-sources", "pinal", "assessor");
    const a = join(parent, COMMIT_A);
    const b = join(parent, COMMIT_B);
    await mkdir(b, { recursive: true });
    const bSentinel = join(b, "sentinel.txt");
    await writeFile(bSentinel, "do-not-touch\n");

    const { c, h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalConfig(csvPath, 1),
      async (args) => handleFakeFetch(args, (row) => "capture:" + row),
    );
    t.after(() => runtime.close());
    const advance = () =>
      h.invoke("SourceWorker", "pinal~assessor", "advance", {
        c,
        plan: pinalPlan(COMMIT_A),
        sourceId: "assessor",
      });

    // Symlinked .lock before lock acquisition
    await mkdir(join(a, ".completed"), { recursive: true });
    await symlink(bSentinel, join(a, ".lock"));
    await advance();
    assert.equal(await readFile(bSentinel, "utf8"), "do-not-touch\n");
    assert.equal(fs.lstatSync(join(a, ".lock")).isSymbolicLink(), true);
    assert.match(
      (
        await h.invoke<{ error?: string }>(
          "SourceWorker",
          "pinal~assessor",
          "status",
        )
      ).error ?? "",
      /symlink|unsafe/i,
    );
    await rm(join(a, ".lock"));

    // Symlinked list-fetched.jsonl
    await symlink(bSentinel, join(a, ".completed", "list-fetched.jsonl"));
    h.advanceClock(c.retryMs + 1);
    await advance();
    assert.equal(await readFile(bSentinel, "utf8"), "do-not-touch\n");
    assert.match(
      (
        await h.invoke<{ error?: string }>(
          "SourceWorker",
          "pinal~assessor",
          "status",
        )
      ).error ?? "",
      /symlink|unsafe/i,
    );
    await rm(join(a, ".completed", "list-fetched.jsonl"));

    // Symlinked pending-handoff.json
    await symlink(bSentinel, join(a, "pending-handoff.json"));
    h.advanceClock(c.retryMs + 1);
    await advance();
    assert.equal(await readFile(bSentinel, "utf8"), "do-not-touch\n");
    assert.match(
      (
        await h.invoke<{ error?: string }>(
          "SourceWorker",
          "pinal~assessor",
          "status",
        )
      ).error ?? "",
      /symlink|unsafe/i,
    );
    await rm(join(a, "pending-handoff.json"));

    // Symlinked receipt .completed/<runId>.json
    const listRunId = "list-" + sha256("parcel_id\nP-001\n").slice(0, 12);
    await symlink(bSentinel, join(a, ".completed", listRunId + ".json"));
    h.advanceClock(c.retryMs + 1);
    await advance();
    assert.equal(await readFile(bSentinel, "utf8"), "do-not-touch\n");
    assert.match(
      (
        await h.invoke<{ error?: string }>(
          "SourceWorker",
          "pinal~assessor",
          "status",
        )
      ).error ?? "",
      /symlink|unsafe/i,
    );
    await rm(join(a, ".completed", listRunId + ".json"));
  }
});

test("mocked S3 cleanup handles transient failures, exponential backoff, lost delete reply, and lost ack reply across crashes", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-s3-retry-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\nS3-001\n");

  const objects = new Map<string, Buffer>();
  objects.set(
    "progress/owners/pinal.json",
    Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
  );
  let deleteAttempt = 0;
  mockS3ForCleanup(t, "cleanup-bucket", objects, {
    onDelete: (key) => {
      deleteAttempt++;
      if (deleteAttempt === 1) {
        throw Error("transient S3 503 before delete");
      }
      if (deleteAttempt === 2) {
        // Delete actually succeeded on S3, then network dropped before reply arrived!
        objects.delete(key);
        throw Error("socket reset after S3 deleted object");
      }
    },
  });

  const cfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: {
        provider: "s3",
        bucket: "cleanup-bucket",
        region: "us-east-1",
      },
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
  const c = {
    ...(cfg.counties.pinal as SharedInputCountyConfig),
    county: "pinal",
  };
  let crashAfterDeleteRunOnce = false;
  const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
    root,
    gate: openGate,
    resolve: async () => ({
      cli: pinalCli("S3"),
      version: "2.11.0-test",
    }),
  });
  t.after(() => runtime.close());
  const h = createRuntimeHarness(runtime.definitions as ServiceDef[], {
    afterRun: (svc, _key, name) => {
      if (
        svc === "InputCleanup" &&
        name === "delete-input-archive" &&
        crashAfterDeleteRunOnce
      ) {
        crashAfterDeleteRunOnce = false;
        throw Error("simulated crash before completeCleanup ack");
      }
    },
  });

  const plan = pinalPlan(COMMIT_A);
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan,
    sourceId: "assessor",
  });
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const arcId = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  const arc0 = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(objects.has(arc0.archive.location), true);

  for (const [tx, group] of [
    ["county", "County"],
    ["tax", "Tax"],
    ["sales_history", "Sales History"],
  ] as const) {
    await h.invoke(
      "TransformWorker",
      transformWorkerKey("04021", "parcel_detail", tx, COMMIT_A),
      "wake",
      {
        c,
        plan,
        datasetId: "parcel_detail",
        transformId: tx,
        publicationGroup: group,
      },
    );
  }
  const msg = h.sent.find((m) => m.to === "InputCleanup")!;
  assert.ok(msg);

  // Attempt 1: transient S3 failure -> retry scheduled with 1000ms backoff.
  h.sent.length = 0;
  const r1 = await h.invoke<{ outcome: string; attempt: number }>(
    "InputCleanup",
    msg.key,
    "cleanup",
    msg.input,
  );
  assert.equal(r1.outcome, "retry_scheduled");
  assert.equal(r1.attempt, 1);
  assert.equal(objects.has(arc0.archive.location), true);
  assert.equal(h.sent.length, 1);
  assert.equal(h.sent[0].delayMs, 1000);

  // Early duplicate trigger before nextRetryAt -> backoff, no extra S3 delete call.
  const rEarly = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msg.key,
    "cleanup",
    msg.input,
  );
  assert.equal(rEarly.outcome, "backoff");
  assert.equal(deleteAttempt, 1);

  // Attempt 2: S3 actually deletes bytes, then drops reply -> exponential backoff 2000ms.
  h.advanceClock(1000);
  h.sent.length = 0;
  const r2 = await h.invoke<{ outcome: string; attempt: number }>(
    "InputCleanup",
    msg.key,
    "cleanup",
    msg.input,
  );
  assert.equal(r2.outcome, "retry_scheduled");
  assert.equal(r2.attempt, 2);
  assert.equal(objects.has(arc0.archive.location), false);
  assert.equal(h.sent[0].delayMs, 2000);

  // Attempt 3: simulate crash right after delete-input-archive (lost ack reply!).
  h.advanceClock(2000);
  crashAfterDeleteRunOnce = true;
  await assert.rejects(
    h.invoke("InputCleanup", msg.key, "cleanup", msg.input),
    /simulated crash before completeCleanup ack/,
  );
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", arcId, "status"))
      .cleanup.phase,
    "deleting",
  );

  // Replay after crash sees alreadyMissing: true and completes cleanly!
  const r3 = await h.invoke<{ outcome: string; attempt: number }>(
    "InputCleanup",
    msg.key,
    "cleanup",
    msg.input,
  );
  assert.equal(r3.outcome, "already_missing");
  const finalStatus = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcId,
    "status",
  );
  assert.equal(finalStatus.cleanup.phase, "deleted");
  assert.equal(finalStatus.cleanup.alreadyMissing, true);

  // Validated transform outputs remain intact in S3.
  for (const group of ["County", "Tax", "Sales History"]) {
    const page = await h.invoke<PublicationHandoffPage>(
      "PublicationHandoff",
      publicationHandoffKey("04021", group),
      "listOutputs",
      { configCommit: COMMIT_A },
    );
    assert.equal(objects.has(page.items[0].archive.location), true);
  }
});

test("InputCleanup re-verifies owner/generation immediately before destructive delete after S3 HeadObject and filesystem hashing, and retries S3 412", async (t) => {
  // Part A: S3 backend — owner flips after HeadObject before DeleteObject, and 412 preserves retry.
  {
    const root = await mkdtemp(join(tmpdir(), "cleanup-recheck-s3-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const csvPath = join(root, "parcels.csv");
    await writeFile(csvPath, "parcel_id\nR-001\n");

    const objects = new Map<string, Buffer>();
    objects.set(
      "progress/owners/pinal.json",
      Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
    );
    let headAction: ((key: string) => void) | undefined;
    const s3 = mockS3ForCleanup(t, "recheck-bucket", objects, {
      onHead: (key) => {
        const fn = headAction;
        headAction = undefined;
        fn?.(key);
      },
    });

    const cfg = readConfig(
      JSON.stringify({
        nodeId: "studio",
        storage: {
          provider: "s3",
          bucket: "recheck-bucket",
          region: "us-east-1",
        },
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
    const c = {
      ...(cfg.counties.pinal as SharedInputCountyConfig),
      county: "pinal",
    };
    const runtime = services(cfg, "http://127.0.0.1:18080", async () => cfg, {
      root,
      gate: openGate,
      resolve: async () => ({
        cli: pinalCli("S3R"),
        version: "2.11.0-test",
      }),
    });
    t.after(() => runtime.close());
    const h = createRuntimeHarness(runtime.definitions as ServiceDef[]);

    const plan = pinalPlan(COMMIT_A);
    await h.invoke("SourceWorker", "pinal~assessor", "advance", {
      c,
      plan,
      sourceId: "assessor",
    });
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const arcId = (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        { transformId: "county" },
      )
    ).items[0].archiveId;
    const arc0 = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      arcId,
      "status",
    );

    for (const [tx, group] of [
      ["county", "County"],
      ["tax", "Tax"],
      ["sales_history", "Sales History"],
    ] as const) {
      await h.invoke(
        "TransformWorker",
        transformWorkerKey("04021", "parcel_detail", tx, COMMIT_A),
        "wake",
        {
          c,
          plan,
          datasetId: "parcel_detail",
          transformId: tx,
          publicationGroup: group,
        },
      );
    }
    const msg = h.sent.find((m) => m.to === "InputCleanup")!;
    assert.ok(msg);

    // Generation flips after HeadObject completes, right before DeleteObject.
    s3.calls.length = 0;
    headAction = () => {
      objects.set(
        "progress/owners/pinal.json",
        Buffer.from(JSON.stringify({ nodeId: "studio", generation: 2 })),
      );
    };
    const aborted = await h.invoke<{ outcome: string }>(
      "InputCleanup",
      msg.key,
      "cleanup",
      msg.input,
    );
    assert.equal(aborted.outcome, "owner_changed");
    assert.equal(
      s3.calls.filter((call) => call.startsWith("delete:")).length,
      0,
      "DeleteObject must not run after post-HEAD ownership change",
    );
    assert.equal(objects.has(arc0.archive.location), true);

    // Restore ownership and trigger S3 412 race -> schedules bounded retry, preserves replacement.
    objects.set(
      "progress/owners/pinal.json",
      Buffer.from(JSON.stringify({ nodeId: "studio", generation: 1 })),
    );
    const replacement = Buffer.from("PK\x03\x04s3-replaced-midflight");
    headAction = (key) => {
      objects.set(key, replacement);
    };
    h.sent.length = 0;
    const retried = await h.invoke<{ outcome: string; attempt: number }>(
      "InputCleanup",
      msg.key,
      "cleanup",
      msg.input,
    );
    assert.equal(retried.outcome, "retry_scheduled");
    assert.deepEqual(objects.get(arc0.archive.location), replacement);
    assert.equal(h.sent.length, 1);
    assert.equal(
      (await h.invoke<InputArchiveStatus>("InputArchive", arcId, "status"))
        .cleanup.phase,
      "deleting",
    );
  }

  // Part B: Filesystem backend — generation flips after hashing completes, right before unlink.
  {
    const root = await mkdtemp(join(tmpdir(), "cleanup-recheck-fs-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const csvPath = join(root, "parcels.csv");
    await writeFile(csvPath, "parcel_id\nRF-001\n");

    const { c, h, runtime } = await setupSharedNode(
      root,
      "pinal",
      pinalConfig(csvPath, 1),
      pinalCli("FSR"),
    );
    t.after(() => runtime.close());
    const plan = pinalPlan(COMMIT_A);
    await h.invoke("SourceWorker", "pinal~assessor", "advance", {
      c,
      plan,
      sourceId: "assessor",
    });
    const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const arcId = (
      await h.invoke<TransformWorkPage>(
        "DatasetTracker",
        dsKey,
        "listTransformWork",
        { transformId: "county" },
      )
    ).items[0].archiveId;
    const arc0 = await h.invoke<InputArchiveStatus>(
      "InputArchive",
      arcId,
      "status",
    );
    const storedPath = join(root, arc0.archive.location);

    for (const [tx, group] of [
      ["county", "County"],
      ["tax", "Tax"],
      ["sales_history", "Sales History"],
    ] as const) {
      await h.invoke(
        "TransformWorker",
        transformWorkerKey("04021", "parcel_detail", tx, COMMIT_A),
        "wake",
        {
          c,
          plan,
          datasetId: "parcel_detail",
          transformId: tx,
          publicationGroup: group,
        },
      );
    }
    const msg = h.sent.find((m) => m.to === "InputCleanup")!;
    assert.ok(msg);

    const origReadStream = fs.createReadStream;
    let flipped = false;
    fs.createReadStream = function (path, ...args) {
      const stream = origReadStream(path, ...args);
      if (String(path) === storedPath && !flipped) {
        stream.once("end", () => {
          flipped = true;
          fs.writeFileSync(
            join(root, "progress", "owners", "pinal.json"),
            JSON.stringify({ nodeId: "studio", generation: 2 }),
          );
        });
      }
      return stream;
    };
    syncBuiltinESMExports();
    try {
      const aborted = await h.invoke<{ outcome: string }>(
        "InputCleanup",
        msg.key,
        "cleanup",
        msg.input,
      );
      assert.equal(flipped, true);
      assert.equal(aborted.outcome, "owner_changed");
      assert.equal(
        existsSync(storedPath),
        true,
        "File must not be unlinked after post-checksum ownership change",
      );
    } finally {
      fs.createReadStream = origReadStream;
      syncBuiltinESMExports();
    }
  }
});

test("queued stale cleanup actions check owner, generation, mid-flight owner flip, reference, eligibility race, and isolate unrelated revisions", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-guards-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\nG-001\n");

  let currentOwner = "studio";
  let currentGeneration = 1;
  let flipMidFlightOnce = false;
  let ownerFilePath = "";

  const baseCfg = readConfig(
    JSON.stringify({
      nodeId: "studio",
      storage: { provider: "filesystem", root },
      counties: {
        pinal: {
          enabled: true,
          owner: "studio",
          generation: 1,
          retryMs: 1000,
          ...pinalConfig(csvPath, 1),
        },
      },
    }),
  );

  const { c, h, ownerFile, runtime } = await setupSharedNode(
    root,
    "pinal",
    { retryMs: 1000, ...pinalConfig(csvPath, 1) },
    pinalCli("GUARD"),
    {
      beforeRun: async (svc, _key, name) => {
        if (
          svc === "InputCleanup" &&
          name === "delete-input-archive" &&
          flipMidFlightOnce
        ) {
          flipMidFlightOnce = false;
          currentGeneration = 2;
          await writeOwner(ownerFilePath, "studio", 2);
        }
      },
    },
    undefined,
    async () => ({
      ...baseCfg,
      counties: {
        pinal: {
          ...baseCfg.counties.pinal,
          owner: currentOwner,
          generation: currentGeneration,
        },
      },
    }),
  );
  ownerFilePath = ownerFile;
  t.after(() => runtime.close());

  // Acquire both COMMIT_A and COMMIT_B archives.
  const planA = pinalPlan(COMMIT_A);
  const planB = pinalPlan(COMMIT_B);
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: planA,
    sourceId: "assessor",
  });
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: planB,
    sourceId: "assessor",
  });

  const dsKeyA = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const dsKeyB = datasetTrackerKey("04021", "parcel_detail", COMMIT_B);
  const arcIdA = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKeyA,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  const arcIdB = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKeyB,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  const arcA = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcIdA,
    "status",
  );
  const arcB = await h.invoke<InputArchiveStatus>(
    "InputArchive",
    arcIdB,
    "status",
  );
  const pathA = join(root, arcA.archive.location);
  const pathB = join(root, arcB.archive.location);

  // Complete all 3 consumers on COMMIT_A.
  h.sent.length = 0;
  for (const [tx, group] of [
    ["county", "County"],
    ["tax", "Tax"],
    ["sales_history", "Sales History"],
  ] as const) {
    await h.invoke(
      "TransformWorker",
      transformWorkerKey("04021", "parcel_detail", tx, COMMIT_A),
      "wake",
      {
        c,
        plan: planA,
        datasetId: "parcel_detail",
        transformId: tx,
        publicationGroup: group,
      },
    );
  }
  const msgA = h.sent.find((m) => m.to === "InputCleanup")!;
  assert.ok(msgA);

  // 1. Stale owner -> harmless owner_changed, archive NOT claimed or deleted.
  currentOwner = "other-node";
  await writeOwner(ownerFile, "other-node", 1);
  const resOwner = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    msgA.input,
  );
  assert.equal(resOwner.outcome, "owner_changed");
  assert.equal(existsSync(pathA), true);
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", arcIdA, "status"))
      .cleanup.phase,
    "eligible",
  );

  // 2. Stale generation -> harmless owner_changed, archive NOT claimed or deleted.
  currentOwner = "studio";
  currentGeneration = 2;
  await writeOwner(ownerFile, "studio", 2);
  const resGen = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    msgA.input,
  );
  assert.equal(resGen.outcome, "owner_changed");
  assert.equal(existsSync(pathA), true);

  // Restore owner/generation 1.
  currentGeneration = 1;
  await writeOwner(ownerFile, "studio", 1);

  // 3. Reference mismatch (wrong configCommit or sha256) -> harmless reference_mismatch.
  const resRef = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    { ...(msgA.input as Record<string, unknown>), configCommit: COMMIT_B },
  );
  assert.equal(resRef.outcome, "reference_mismatch");
  assert.equal(existsSync(pathA), true);

  // 4. Race: new consumer registered BEFORE InputCleanup claims -> harmless retained, bytes stay!
  await h.invoke("InputArchive", arcIdA, "register", {
    kind: "source",
    configCommit: COMMIT_A,
    county: arcA.county,
    sourceId: "assessor",
    runId: arcA.runId,
    recordIndex: arcA.recordIndex,
    recordKey: arcA.recordKey,
    row: arcA.row,
    archive: arcA.archive,
    consumers: [
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "county",
        publicationGroup: "County",
      },
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "tax",
        publicationGroup: "Tax",
      },
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "sales_history",
        publicationGroup: "Sales History",
      },
      {
        kind: "transform",
        datasetId: "parcel_detail",
        transformId: "deeds",
        publicationGroup: "Deeds",
      },
    ],
  });
  const resRace = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    msgA.input,
  );
  assert.equal(resRace.outcome, "retained");
  assert.equal(existsSync(pathA), true);

  // Complete newly added consumer.
  await h.invoke("InputArchive", arcIdA, "setConsumerStatus", {
    consumerId: transformConsumerId("parcel_detail", "deeds"),
    status: "completed",
  });

  // 5. Mid-flight ownership flip right before delete-input-archive -> aborts BEFORE touching storage!
  flipMidFlightOnce = true;
  const resMidFlip = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    msgA.input,
  );
  assert.equal(resMidFlip.outcome, "owner_changed");
  assert.equal(existsSync(pathA), true);

  // 6. Now cleanup runs under the valid generation 2 -> deletes ONLY COMMIT_A, leaving COMMIT_B intact!
  const resGen2 = await h.invoke<{ outcome: string }>(
    "InputCleanup",
    msgA.key,
    "cleanup",
    { ...(msgA.input as Record<string, unknown>), generation: 2 },
  );
  assert.equal(resGen2.outcome, "deleted");
  assert.equal(existsSync(pathA), false);
  assert.equal(existsSync(pathB), true);
  assert.equal(
    (await h.invoke<InputArchiveStatus>("InputArchive", arcIdB, "status"))
      .cleanup.phase,
    "retained",
  );
});

test("County PR merge does not delete shared source input while Tax is unfinished, and validated transform outputs stay intact across publication retries and merges", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "cleanup-pub-retries-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const csvPath = join(root, "parcels.csv");
  await writeFile(csvPath, "parcel_id\nPUB-001\n");

  const plan = pinalPlan(COMMIT_A);
  const planReport = {
    command: "prepare",
    operation: "plan",
    input: { state: "AZ", county: "Pinal", data_groups: plan.dataGroups },
    version: 1,
    config_commit: COMMIT_A,
    sources: plan.sources,
    datasets: plan.datasets,
    transforms: plan.transforms,
    publications: plan.publications,
  };

  let failTaxOnce = true;
  let failProposeOnce = true;
  let prStatus: "open" | "merged" = "open";
  const pages = new Map<string, CountyPage>();
  const atlas: AtlasClient = {
    page: async (_repo, path) => structuredClone(pages.get(path) ?? null),
    propose: async (p) => {
      if (failProposeOnce) {
        failProposeOnce = false;
        throw Error("transient GitHub 502 during Atlas PR propose");
      }
      pages.set(p.path, JSON.parse(p.content) as CountyPage);
      return `https://github.com/${p.repo}/pull/1`;
    },
    status: async () => prStatus,
  };

  const { c, h, runtime } = await setupSharedNode(
    root,
    "pinal",
    {
      retryMs: 1000,
      ...pinalConfig(csvPath, 1),
      publish: {
        enabled: true,
        dryRun: false,
        schedule: { cron: "0 * * * *", timeZone: "UTC" },
      },
    },
    pinalCli("PUB", {
      onTransform: (tx) => {
        if (tx === "tax" && failTaxOnce) {
          failTaxOnce = false;
          return { ok: false, report: { error: "tax still failing" } };
        }
      },
      extra: async (args) => {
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
          return { ok: true, report: { command: "hash", ok: true } };
        }
        if (args[0] === "export-tables") {
          const car = await readFile(args[1], "utf8");
          const cid = "bagu" + sha256(car).slice(0, 16);
          const atlasPagePath = cliFlag(args, "--atlas-page");
          const page: CountyPage = {
            county: cliFlag(args, "--county"),
            state: cliFlag(args, "--state"),
            fips: cliFlag(args, "--fips"),
            groups: {
              county: { cid, schema: "bafkschema", tables: "bafktables" },
            },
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
          await writeFile(
            cliFlag(args, "--output-json"),
            JSON.stringify({ ok: true }),
          );
          return { ok: true, report: { command: "upload", ok: true } };
        }
        throw Error("Unexpected CLI args: " + args.join(" "));
      },
    }),
    undefined,
    atlas,
  );
  t.after(() => runtime.close());

  // Pin plan via HarvestFleet.reconcile, then acquire and run County + failing Tax.
  await h.invoke("HarvestFleet", "studio", "reconcile");
  const pinnedPlan = (await h.invoke<CountyPlan>(
    "HarvestFleet",
    "studio",
    "plan",
    "pinal",
  ))!;
  await h.invoke("SourceWorker", "pinal~assessor", "advance", {
    c,
    plan: pinnedPlan,
    sourceId: "assessor",
  });
  const dsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
  const arcId = (
    await h.invoke<TransformWorkPage>(
      "DatasetTracker",
      dsKey,
      "listTransformWork",
      { transformId: "county" },
    )
  ).items[0].archiveId;
  const srcLocation = (
    await h.invoke<InputArchiveStatus>("InputArchive", arcId, "status")
  ).archive.location;
  const srcPath = join(root, srcLocation);

  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "county", COMMIT_A),
    "wake",
    {
      c,
      plan: pinnedPlan,
      datasetId: "parcel_detail",
      transformId: "county",
      publicationGroup: "County",
    },
  );
  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A),
    "wake",
    {
      c,
      plan: pinnedPlan,
      datasetId: "parcel_detail",
      transformId: "tax",
      publicationGroup: "Tax",
    },
  );

  // Publish County: ingest -> build fails once on Atlas propose -> retry succeeds -> PR merges!
  const pubKey = sharedPublisherKey("04021", "County");
  const runPub = () =>
    h.invoke<{ stage: string; counts: { publishedSlots: number } }>(
      "SharedPublisher",
      pubKey,
      "run",
      {},
    );
  let pubStatus = await runPub();
  if (pubStatus.stage === "ingesting") pubStatus = await runPub();
  assert.equal(pubStatus.stage, "failed", JSON.stringify(pubStatus));

  h.advanceClock(60000);
  pubStatus = await runPub();
  if (pubStatus.stage === "ingesting") pubStatus = await runPub();
  assert.equal(pubStatus.stage, "published");

  prStatus = "merged";
  h.advanceClock(3600000);
  await h.invoke("SharedPublisher", pubKey, "nudge", {
    expectedOwner: "studio",
    expectedGeneration: 1,
    expectedConfigCommit: COMMIT_A,
  });
  pubStatus = await h.invoke<{
    stage: string;
    counts: { publishedSlots: number };
  }>("SharedPublisher", pubKey, "status");
  assert.equal(pubStatus.counts.publishedSlots, 1);

  // County PR merged, yet shared source archive MUST STAY INTACT because Tax & Sales History remain!
  assert.equal(existsSync(srcPath), true);

  // Complete Tax and Sales History -> InputCleanup deletes ONLY the source archive.
  h.advanceClock(1000);
  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "tax", COMMIT_A),
    "wake",
    {
      c,
      plan: pinnedPlan,
      datasetId: "parcel_detail",
      transformId: "tax",
      publicationGroup: "Tax",
    },
  );
  await h.invoke(
    "TransformWorker",
    transformWorkerKey("04021", "parcel_detail", "sales_history", COMMIT_A),
    "wake",
    {
      c,
      plan: pinnedPlan,
      datasetId: "parcel_detail",
      transformId: "sales_history",
      publicationGroup: "Sales History",
    },
  );
  await pumpQueue(h, (m) => m.to === "InputCleanup");
  assert.equal(existsSync(srcPath), false);

  // Validated County, Tax, and Sales History outputs MUST ALL STAY INTACT!
  for (const group of ["County", "Tax", "Sales History"]) {
    const page = await h.invoke<PublicationHandoffPage>(
      "PublicationHandoff",
      publicationHandoffKey("04021", group),
      "listOutputs",
      { configCommit: COMMIT_A },
    );
    assert.equal(page.items.length, 1);
    assert.equal(existsSync(join(root, page.items[0].archive.location)), true);
  }
});

const restateBin = process.env.RESTATE_SERVER;

test(
  "real local Restate automatically cleans up durable source and assembled inputs, reclaims staging, and preserves validated outputs",
  { skip: !restateBin, timeout: 60000 },
  async (t) => {
    const root = await mkdtemp(join(tmpdir(), "cleanup-restate-e2e-"));
    const { port, ingress, admin } = await startRestate(t, restateBin!, root);
    let app: Awaited<ReturnType<typeof start>> | undefined;
    t.after(async () => {
      await app?.close();
    });

    const pinalCsv = join(root, "pinal.csv");
    const hillsAssessorCsv = join(root, "hills-assessor.csv");
    const hillsPermitsCsv = join(root, "hills-permits.csv");
    await writeFile(pinalCsv, "parcel_id\nR-001\n");
    await writeFile(hillsAssessorCsv, "parcel_id\nH-501\n");
    await writeFile(hillsPermitsCsv, "parcel_id\nH-501\n");

    const fakeCliPath = join(root, "fake-cli.mjs");
    await writeFile(
      fakeCliPath,
      `#!${process.execPath}
import { createHash } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
const args = process.argv.slice(2).filter((a) => a !== "--json");
const flag = (k) => args[args.indexOf(k) + 1];
const sha = (v) => createHash("sha256").update(v).digest("hex");
if (args[0] === "prepare" && args.includes("--plan")) {
  const county = (flag("--county") ?? "").toLowerCase();
  if (county === "pinal") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "AZ", county: "Pinal", data_groups: ["County", "Tax", "Sales History"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_A)},
      sources: { assessor: { mode: "direct", host: "assessor.pinal.example.org" } },
      datasets: { parcel_detail: { sources: ["assessor"] } },
      transforms: {
        county: { dataset: "parcel_detail" },
        tax: { dataset: "parcel_detail" },
        sales_history: { dataset: "parcel_detail" },
      },
      publications: { County: ["county"], Tax: ["tax"], "Sales History": ["sales_history"] },
    }));
    process.exit(0);
  }
  if (county === "hillsborough") {
    process.stdout.write(JSON.stringify({
      command: "prepare",
      operation: "plan",
      input: { state: "FL", county: "Hillsborough", data_groups: ["County", "Tax"] },
      version: 1,
      config_commit: ${JSON.stringify(COMMIT_B)},
      sources: {
        assessor: { mode: "direct", host: "assessor.hills.example.org" },
        permits: { mode: "direct", host: "permits.hills.example.org" },
      },
      datasets: {
        parcel_detail: { sources: ["assessor"] },
        parcel_enriched: { sources: ["assessor", "permits"], assemble: "by_parcel" },
      },
      transforms: {
        county: { dataset: "parcel_detail" },
        enriched_tax: { dataset: "parcel_enriched" },
      },
      publications: { County: ["county"], Tax: ["enriched_tax"] },
    }));
    process.exit(0);
  }
}
if (args[0] === "prepare" && args[1] === "fetch") {
  const row = readFileSync(flag("--input"), "utf8");
  writeFileSync(flag("--output-zip"), "RAW:" + flag("--source") + ":" + row);
  process.stdout.write(JSON.stringify({ command: "prepare", operation: "fetch" }));
  process.exit(0);
}
if (args[0] === "prepare" && args[1] === "assemble") {
  const inputsPath = flag("--inputs");
  const outDir = flag("--output");
  const manifest = JSON.parse(readFileSync(inputsPath, "utf8"));
  const key = "H-501";
  const digest = sha(key);
  const rel = "records/" + digest.slice(0, 2) + "/" + digest + ".zip";
  const abs = join(outDir, rel);
  mkdirSync(dirname(abs), { recursive: true });
  const bytes = Buffer.from("ASM:" + key);
  writeFileSync(abs, bytes);
  writeFileSync(join(outDir, "index.jsonl"), JSON.stringify({
    record_key: key,
    archive: rel,
    archive_sha256: sha(bytes),
    captures: manifest.inputs.length,
    sources: manifest.inputs.map((i) => ({ source_id: i.source_id, key: i.key, ref: i.ref ?? null, sha256: i.sha256 })),
  }) + "\\n");
  process.stdout.write(JSON.stringify({
    command: "prepare",
    operation: "assemble",
    input: { state: "FL", county: "Hillsborough", dataset: "parcel_enriched", inputs: inputsPath },
    config_commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
    script: {
      assembler: "by_parcel",
      step: "assemble",
      state: "FL",
      county: "Hillsborough",
      repository: "elephant-xyz/cli-configurations",
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/FL/Hillsborough/assemblers/by_parcel/handler.js",
      sha256: sha("by_parcel"),
    },
    output_dir: outDir,
    index: join(outDir, "index.jsonl"),
    count: 1,
    sources: { assessor: 1, permits: 1 },
  }));
  process.exit(0);
}
if (args[0] === "transform") {
  const tid = flag("--transform");
  const county = flag("--county");
  const state = flag("--state");
  const raw = readFileSync(flag("--input-zip"), "utf8");
  const ds = tid === "enriched_tax" ? "parcel_enriched" : "parcel_detail";
  const group = tid === "county" ? "County" : tid === "sales_history" ? "Sales History" : "Tax";
  writeFileSync(flag("--output-zip"), "TX:" + tid + ":" + raw);
  process.stdout.write(JSON.stringify({
    command: "transform",
    mode: "handler",
    script: {
      transform: tid,
      dataset: ds,
      data_group: group,
      step: "transform",
      state,
      county,
      commit: process.env.ELEPHANT_CLI_CONFIGURATIONS_REF,
      path: "states/" + state + "/" + county + "/transforms/" + tid + "/handler.js",
      sha256: sha(tid),
    },
  }));
  process.exit(0);
}
if (args[0] === "validate") {
  process.stdout.write(JSON.stringify({ command: "validate", valid: true, error_count: 0, data_groups: 1 }));
  process.exit(0);
}
process.exit(2);
`,
    );
    await chmod(fakeCliPath, 0o755);

    const configPath = join(root, "config.yaml");
    await writeFile(
      configPath,
      JSON.stringify({
        nodeId: "testnode",
        storage: { provider: "filesystem", root },
        counties: {
          pinal: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            ...pinalConfig(pinalCsv, 1),
          },
          hillsborough: {
            enabled: true,
            owner: "testnode",
            retryMs: 1000,
            state: "FL",
            hosts: ["assessor.hills.example.org", "permits.hills.example.org"],
            dataGroups: ["County", "Tax"],
            sources: {
              assessor: {
                hosts: ["assessor.hills.example.org"],
                list: hillsAssessorCsv,
                batchSize: 1,
                pacing,
              },
              permits: {
                hosts: ["permits.hills.example.org"],
                list: hillsPermitsCsv,
                batchSize: 1,
                pacing,
              },
            },
          },
        },
      }),
    );

    const realCli = elephantCli(fakeCliPath);
    app = await start({
      config: configPath,
      admin,
      ingress,
      port: port + 3,
      interval: 150,
      serviceOptions: {
        root,
        resolve: async () => ({ cli: realCli, version: "2.11.0-local" }),
      },
    });

    const getJson = <T>(path: string, body?: unknown) =>
      fetch(
        ingress + path,
        body !== undefined
          ? {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify(body),
            }
          : undefined,
      )
        .then((res) => (res.ok ? (res.json() as Promise<T>) : null))
        .catch(() => null);

    const pinalDsKey = datasetTrackerKey("04021", "parcel_detail", COMMIT_A);
    const hillsAsmKey = datasetTrackerKey("12057", "parcel_enriched", COMMIT_B);

    let pinalArcId = "";
    let hillsAssessorArcId = "";
    let hillsPermitsArcId = "";
    let hillsAsmArcId = "";
    let allCleaned = false;

    for (let i = 0; i < 200; i++) {
      const [pWork, hAss, hPer, hAsmWork] = await Promise.all([
        getJson<TransformWorkPage>(
          `/DatasetTracker/${pinalDsKey}/listTransformWork`,
          {
            transformId: "county",
          },
        ),
        getJson<SourceInputPage>(
          `/DatasetTracker/${hillsAsmKey}/listSourceInputs`,
          {
            sourceId: "assessor",
          },
        ),
        getJson<SourceInputPage>(
          `/DatasetTracker/${hillsAsmKey}/listSourceInputs`,
          {
            sourceId: "permits",
          },
        ),
        getJson<TransformWorkPage>(
          `/DatasetTracker/${hillsAsmKey}/listTransformWork`,
          {
            transformId: "enriched_tax",
          },
        ),
      ]);
      pinalArcId = pWork?.items[0]?.archiveId ?? "";
      hillsAssessorArcId = hAss?.archiveIds[0] ?? "";
      hillsPermitsArcId = hPer?.archiveIds[0] ?? "";
      hillsAsmArcId = hAsmWork?.items[0]?.archiveId ?? "";
      if (
        pinalArcId &&
        hillsAssessorArcId &&
        hillsPermitsArcId &&
        hillsAsmArcId
      ) {
        const statuses = await Promise.all(
          [
            pinalArcId,
            hillsAssessorArcId,
            hillsPermitsArcId,
            hillsAsmArcId,
          ].map((id) =>
            getJson<InputArchiveStatus>(`/InputArchive/${id}/status`),
          ),
        );
        if (statuses.every((s) => s?.cleanup.phase === "deleted")) {
          allCleaned = true;
          break;
        }
      }
      await wait(100);
    }

    assert.equal(
      allCleaned,
      true,
      "all durable source and assembled input archives must be automatically deleted in Restate",
    );

    // Confirm durable input files are physically gone and InputArchive.status().cleanup reports deleted.
    for (const id of [
      pinalArcId,
      hillsAssessorArcId,
      hillsPermitsArcId,
      hillsAsmArcId,
    ]) {
      const arc = (await getJson<InputArchiveStatus>(
        `/InputArchive/${id}/status`,
      ))!;
      assert.equal(arc.cleanup.phase, "deleted");
      assert.equal(arc.cleanup.attempt, 1);
      assert.equal(arc.cleanup.alreadyMissing, false);
      assert.equal(existsSync(join(root, arc.archive.location)), false);
    }

    // Confirm local staging run directories were reclaimed while .completed receipts remain.
    const pinalSourceDir = join(
      root,
      "prepare-sources",
      "pinal",
      "assessor",
      COMMIT_A,
    );
    const pinalEntries = await readdir(pinalSourceDir);
    assert.equal(
      pinalEntries.some((n) => n.startsWith("list-")),
      false,
      "finished staging runDir should be reclaimed",
    );
    assert.ok(pinalEntries.includes(".completed"));
    assert.equal(
      existsSync(join(pinalSourceDir, ".completed", "list-fetched.jsonl")),
      true,
    );

    // Confirm ALL validated transform outputs remain intact on disk and in PublicationHandoff.
    for (const [fips, group, commit] of [
      ["04021", "County", COMMIT_A],
      ["04021", "Tax", COMMIT_A],
      ["04021", "Sales History", COMMIT_A],
      ["12057", "County", COMMIT_B],
      ["12057", "Tax", COMMIT_B],
    ] as const) {
      const page = (await getJson<PublicationHandoffPage>(
        `/PublicationHandoff/${publicationHandoffKey(fips, group)}/listOutputs`,
        { configCommit: commit },
      ))!;
      assert.equal(page.items.length, 1);
      assert.equal(
        existsSync(join(root, page.items[0].archive.location)),
        true,
      );
    }
  },
);
