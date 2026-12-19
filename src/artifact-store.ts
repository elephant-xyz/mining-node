import {
  AbortMultipartUploadCommand,
  CompleteMultipartUploadCommand,
  CreateMultipartUploadCommand,
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
  UploadPartCommand,
  type S3ServiceException,
} from "@aws-sdk/client-s3";
import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { link, lstat, mkdir, open, rename, unlink } from "node:fs/promises";
import {
  dirname,
  isAbsolute,
  join,
  relative,
  resolve as resolvePath,
  sep,
} from "node:path";
import { logicalIdPattern, type Config } from "./config.ts";
import { FULL_COMMIT_SHA } from "./county-plan.ts";
import {
  ARTIFACT_STORAGE_PREFIX,
  assembledArchiveKey,
  isSafeStorageKey,
  sourceArchiveKey,
  type ArchiveRef,
  type StorageArchiveRef,
} from "./input-state.ts";

const DEFAULT_MULTIPART_THRESHOLD_BYTES = 64 * 1024 * 1024;
const DEFAULT_PART_SIZE_BYTES = 16 * 1024 * 1024;
const FIPS_RE = /^\d{5}$/;
const SHA256_HEX_RE = /^[0-9a-f]{64}$/;
const INPUT_ARCHIVE_ID_RE = /^[sa]-[0-9a-f]{64}$/;

export type ArtifactStorageConfig = Config["storage"];

export type ArtifactStoreOptions = {
  multipartThresholdBytes?: number;
  partSizeBytes?: number;
};

export type SourceArtifactParams = {
  fips: string;
  configCommit: string;
  sourceId: string;
  runId: string;
  recordIndex: number;
};

export type AssembledArtifactParams = {
  fips: string;
  configCommit: string;
  datasetId: string;
  runId: string;
  recordKey: string;
};

export type TransformArtifactParams = {
  fips: string;
  configCommit: string;
  datasetId: string;
  transformId: string;
  publicationGroup: string;
  inputArchiveId: string;
};

export type StoredArchive = {
  archiveId: string;
  archive: StorageArchiveRef;
  created: boolean;
};

export type StoredTransformOutput = {
  outputId: string;
  archive: StorageArchiveRef;
  created: boolean;
};

export type MaterializedArtifact = {
  path: string;
  sha256: string;
  bytes: number;
};

export type ArtifactStore = {
  putSourceArchive(
    params: SourceArtifactParams,
    localPath: string,
  ): Promise<StoredArchive>;
  putAssembledArchive(
    params: AssembledArtifactParams,
    localPath: string,
  ): Promise<StoredArchive>;
  putTransformOutput(
    params: TransformArtifactParams,
    localPath: string,
  ): Promise<StoredTransformOutput>;
  materialize(ref: ArchiveRef, destPath: string): Promise<MaterializedArtifact>;
};

class SizeLimitError extends Error {}

const sourceKeyFor = (params: SourceArtifactParams, archiveId: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${params.fips}/${params.configCommit}/sources/${params.sourceId}/${archiveId}.zip`;

const assembledKeyFor = (params: AssembledArtifactParams, archiveId: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${params.fips}/${params.configCommit}/datasets/${params.datasetId}/${archiveId}.zip`;

const transformKeyFor = (params: TransformArtifactParams, outputId: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${params.fips}/${params.configCommit}/transforms/${params.datasetId}/${params.transformId}/${outputId}.zip`;

export function sourceArtifactKey(params: SourceArtifactParams): string {
  return sourceKeyFor(params, sourceArchiveKey(params));
}

export function assembledArtifactKey(params: AssembledArtifactParams): string {
  return assembledKeyFor(params, assembledArchiveKey(params));
}

export function transformOutputKey(params: TransformArtifactParams): string {
  if (typeof params.fips !== "string" || !FIPS_RE.test(params.fips))
    throw Error("Invalid canonical FIPS: " + String(params.fips));
  if (
    typeof params.configCommit !== "string" ||
    !FULL_COMMIT_SHA.test(params.configCommit)
  )
    throw Error("Invalid pinned config commit: " + String(params.configCommit));
  if (
    typeof params.datasetId !== "string" ||
    !logicalIdPattern.test(params.datasetId)
  )
    throw Error("Invalid datasetId: " + String(params.datasetId));
  if (
    typeof params.transformId !== "string" ||
    !logicalIdPattern.test(params.transformId)
  )
    throw Error("Invalid transformId: " + String(params.transformId));
  if (
    typeof params.publicationGroup !== "string" ||
    !params.publicationGroup.trim()
  )
    throw Error("Invalid publicationGroup: expected non-empty string");
  if (
    typeof params.inputArchiveId !== "string" ||
    !INPUT_ARCHIVE_ID_RE.test(params.inputArchiveId)
  )
    throw Error("Invalid inputArchiveId: " + String(params.inputArchiveId));
  const digest = createHash("sha256")
    .update(
      JSON.stringify([
        "transform",
        params.fips,
        params.configCommit,
        params.datasetId,
        params.transformId,
        params.publicationGroup,
        params.inputArchiveId,
      ]),
    )
    .digest("hex");
  return "t-" + digest;
}

export function transformArtifactKey(params: TransformArtifactParams): string {
  return transformKeyFor(params, transformOutputKey(params));
}

function assertStorageKey(key: string) {
  if (!isSafeStorageKey(key)) throw Error("Invalid artifact key: " + key);
}

function sha256Base64(hex: string) {
  return Buffer.from(hex, "hex").toString("base64");
}

function isS3NotFound(error: unknown): boolean {
  const err = error as Partial<S3ServiceException> | undefined;
  return (
    err?.name === "NoSuchKey" ||
    err?.name === "NotFound" ||
    err?.$metadata?.httpStatusCode === 404
  );
}

function isS3PreconditionFailed(error: unknown): boolean {
  const err = error as Partial<S3ServiceException> | undefined;
  return (
    err?.name === "PreconditionFailed" || err?.$metadata?.httpStatusCode === 412
  );
}

function toAsyncByteStream(body: unknown): AsyncIterable<Uint8Array> {
  if (
    body &&
    typeof (body as AsyncIterable<Uint8Array>)[Symbol.asyncIterator] ===
      "function"
  )
    return body as AsyncIterable<Uint8Array>;
  if (
    body &&
    typeof (body as { transformToWebStream?: () => AsyncIterable<Uint8Array> })
      .transformToWebStream === "function"
  )
    return (
      body as { transformToWebStream: () => AsyncIterable<Uint8Array> }
    ).transformToWebStream();
  throw Error("Unsupported S3 response body stream");
}

function closeStream(body: unknown) {
  if (body && typeof (body as { destroy?: () => void }).destroy === "function")
    (body as { destroy: () => void }).destroy();
  else if (
    body &&
    typeof (body as { cancel?: () => Promise<void> }).cancel === "function"
  )
    void (body as { cancel: () => Promise<void> }).cancel().catch(() => {});
}

async function hashStream(
  chunks: AsyncIterable<Uint8Array>,
  maxBytes?: number,
): Promise<{ sha256: string; bytes: number }> {
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const raw of chunks) {
    const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
    bytes += buf.length;
    if (maxBytes !== undefined && bytes > maxBytes)
      throw new SizeLimitError("Artifact size exceeds expected byte length");
    hash.update(buf);
  }
  return { sha256: hash.digest("hex"), bytes };
}

async function hashFileRange(
  filePath: string,
  start?: number,
  end?: number,
): Promise<{ sha256: string; bytes: number }> {
  return hashStream(createReadStream(filePath, { start, end }));
}

async function streamToTemp(
  chunks: AsyncIterable<Uint8Array>,
  tempPath: string,
  maxBytes?: number,
): Promise<{ sha256: string; bytes: number }> {
  const fh = await open(tempPath, "wx", 0o600);
  const hash = createHash("sha256");
  let bytes = 0;
  try {
    for await (const raw of chunks) {
      const buf = Buffer.isBuffer(raw) ? raw : Buffer.from(raw);
      bytes += buf.length;
      if (maxBytes !== undefined && bytes > maxBytes)
        throw Error("Artifact size exceeds expected byte length");
      hash.update(buf);
      let offset = 0;
      while (offset < buf.length) {
        const { bytesWritten } = await fh.write(
          buf,
          offset,
          buf.length - offset,
        );
        offset += bytesWritten;
      }
    }
    await fh.sync();
  } finally {
    await fh.close();
  }
  return { sha256: hash.digest("hex"), bytes };
}

async function assertRegularFile(filePath: string, label: string) {
  let st;
  try {
    st = await lstat(filePath);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT")
      throw Error(`Missing ${label}: ${filePath}`);
    throw e;
  }
  if (!st.isFile()) throw Error(`${label} must be a regular file: ${filePath}`);
  if (st.size <= 0) throw Error(`${label} is empty: ${filePath}`);
  return st;
}

type StorageBackend = {
  putFile(
    key: string,
    localPath: string,
  ): Promise<{ sha256: string; bytes: number; created: boolean }>;
  readStream(
    key: string,
    expectedBytes: number,
  ): Promise<AsyncIterable<Uint8Array>>;
};

function filesystemBackend(root: string): StorageBackend {
  const resolvedRoot = resolvePath(root);

  async function pathFor(key: string): Promise<string> {
    assertStorageKey(key);
    let current = resolvedRoot;
    for (const segment of key.split("/")) {
      current = join(current, segment);
      try {
        if ((await lstat(current)).isSymbolicLink())
          throw Error("Artifact key crosses a symlink");
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === "ENOENT") break;
        throw e;
      }
    }
    const target = resolvePath(resolvedRoot, key);
    const rel = relative(resolvedRoot, target);
    if (!rel || rel === ".." || rel.startsWith(".." + sep) || isAbsolute(rel))
      throw Error("Artifact key escapes storage root");
    return target;
  }

  return {
    async putFile(key, localPath) {
      const srcStat = await assertRegularFile(localPath, "staged artifact");
      const target = await pathFor(key);
      await mkdir(dirname(target), { recursive: true });
      const temp = join(dirname(target), ".artifact-" + randomUUID());
      try {
        const { sha256, bytes } = await streamToTemp(
          createReadStream(localPath),
          temp,
        );
        if (bytes <= 0 || bytes !== srcStat.size)
          throw Error("Staged artifact changed while committing");
        try {
          await link(temp, target);
          return { sha256, bytes, created: true };
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
        }
        const existingPath = await pathFor(key);
        const existingStat = await lstat(existingPath);
        if (!existingStat.isFile()) throw Error("Artifact conflict at " + key);
        const existing = await hashFileRange(existingPath);
        if (existing.bytes !== bytes || existing.sha256 !== sha256)
          throw Error("Artifact conflict at " + key);
        return { sha256, bytes, created: false };
      } finally {
        await unlink(temp).catch(() => {});
      }
    },

    async readStream(key, expectedBytes) {
      const target = await pathFor(key);
      let st;
      try {
        st = await lstat(target);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === "ENOENT")
          throw Error("Missing artifact: " + key);
        throw e;
      }
      if (!st.isFile()) throw Error("Corrupt artifact (not a file): " + key);
      if (st.size !== expectedBytes)
        throw Error(
          `Corrupt artifact size mismatch for ${key}: expected ${expectedBytes}, got ${st.size}`,
        );
      return createReadStream(target);
    },
  };
}

function s3Backend(
  bucket: string,
  region: string,
  multipartThresholdBytes: number,
  partSizeBytes: number,
): StorageBackend {
  const client = new S3Client({ region });

  async function verifyExisting(
    key: string,
    expected: { sha256: string; bytes: number },
  ): Promise<{ sha256: string; bytes: number; created: false }> {
    const result = await client.send(
      new GetObjectCommand({ Bucket: bucket, Key: key }),
    );
    if (!result.Body) throw Error("Missing S3 response body for " + key);
    if (
      result.ContentLength !== undefined &&
      result.ContentLength !== expected.bytes
    ) {
      closeStream(result.Body);
      throw Error("Artifact conflict at " + key);
    }
    let existing: { sha256: string; bytes: number };
    try {
      existing = await hashStream(
        toAsyncByteStream(result.Body),
        expected.bytes,
      );
    } catch (e) {
      closeStream(result.Body);
      if (e instanceof SizeLimitError)
        throw Error("Artifact conflict at " + key);
      throw e;
    }
    if (
      existing.bytes !== expected.bytes ||
      existing.sha256 !== expected.sha256
    )
      throw Error("Artifact conflict at " + key);
    return { ...expected, created: false };
  }

  return {
    async putFile(key, localPath) {
      assertStorageKey(key);
      const srcStat = await assertRegularFile(localPath, "staged artifact");
      const { sha256, bytes } = await hashFileRange(localPath);
      if (bytes <= 0 || bytes !== srcStat.size)
        throw Error("Staged artifact changed while committing");

      if (bytes <= multipartThresholdBytes) {
        try {
          await client.send(
            new PutObjectCommand({
              Bucket: bucket,
              Key: key,
              Body: createReadStream(localPath),
              ContentLength: bytes,
              ChecksumSHA256: sha256Base64(sha256),
              IfNoneMatch: "*",
              ContentType: "application/zip",
            }),
          );
          return { sha256, bytes, created: true };
        } catch (e) {
          if (isS3PreconditionFailed(e))
            return verifyExisting(key, { sha256, bytes });
          throw e;
        }
      }

      // For large multipart artifacts, check whether the key already exists before uploading parts.
      try {
        const head = await client.send(
          new HeadObjectCommand({ Bucket: bucket, Key: key }),
        );
        if (head.ContentLength !== undefined && head.ContentLength !== bytes)
          throw Error("Artifact conflict at " + key);
        return await verifyExisting(key, { sha256, bytes });
      } catch (e) {
        if (!isS3NotFound(e)) throw e;
      }

      const created = await client.send(
        new CreateMultipartUploadCommand({
          Bucket: bucket,
          Key: key,
          ContentType: "application/zip",
          ChecksumAlgorithm: "SHA256",
        }),
      );
      const uploadId = created.UploadId;
      if (!uploadId) throw Error("Missing S3 UploadId for " + key);

      try {
        const parts: {
          PartNumber: number;
          ETag?: string;
          ChecksumSHA256: string;
        }[] = [];
        for (let offset = 0, partNumber = 1; offset < bytes; partNumber++) {
          const end = Math.min(bytes, offset + partSizeBytes) - 1;
          const expectedLength = end - offset + 1;
          const partHash = await hashFileRange(localPath, offset, end);
          if (partHash.bytes !== expectedLength)
            throw Error("Staged artifact changed during multipart upload");
          const partChecksum = sha256Base64(partHash.sha256);
          const uploaded = await client.send(
            new UploadPartCommand({
              Bucket: bucket,
              Key: key,
              UploadId: uploadId,
              PartNumber: partNumber,
              Body: createReadStream(localPath, { start: offset, end }),
              ContentLength: expectedLength,
              ChecksumSHA256: partChecksum,
            }),
          );
          parts.push({
            PartNumber: partNumber,
            ETag: uploaded.ETag,
            ChecksumSHA256: partChecksum,
          });
          offset = end + 1;
        }
        await client.send(
          new CompleteMultipartUploadCommand({
            Bucket: bucket,
            Key: key,
            UploadId: uploadId,
            IfNoneMatch: "*",
            MultipartUpload: { Parts: parts },
          }),
        );
        return { sha256, bytes, created: true };
      } catch (e) {
        await client
          .send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: key,
              UploadId: uploadId,
            }),
          )
          .catch(() => {});
        if (isS3PreconditionFailed(e))
          return verifyExisting(key, { sha256, bytes });
        throw e;
      }
    },

    async readStream(key, expectedBytes) {
      assertStorageKey(key);
      let result;
      try {
        result = await client.send(
          new GetObjectCommand({ Bucket: bucket, Key: key }),
        );
      } catch (e) {
        if (isS3NotFound(e)) throw Error("Missing artifact: " + key);
        throw e;
      }
      if (!result.Body) throw Error("Missing S3 response body for " + key);
      if (
        result.ContentLength !== undefined &&
        result.ContentLength !== expectedBytes
      ) {
        closeStream(result.Body);
        throw Error(
          `Corrupt artifact size mismatch for ${key}: expected ${expectedBytes}, got ${result.ContentLength}`,
        );
      }
      return toAsyncByteStream(result.Body);
    },
  };
}

function assertPositiveOption(value: number, label: string) {
  if (!Number.isSafeInteger(value) || value <= 0)
    throw Error(`Invalid ${label}: expected positive integer`);
}

export function createArtifactStore(
  config: ArtifactStorageConfig,
  options?: ArtifactStoreOptions,
): ArtifactStore {
  const multipartThresholdBytes =
    options?.multipartThresholdBytes ?? DEFAULT_MULTIPART_THRESHOLD_BYTES;
  const partSizeBytes = options?.partSizeBytes ?? DEFAULT_PART_SIZE_BYTES;
  assertPositiveOption(multipartThresholdBytes, "multipartThresholdBytes");
  assertPositiveOption(partSizeBytes, "partSizeBytes");

  const backend =
    config.provider === "filesystem"
      ? filesystemBackend(config.root)
      : s3Backend(
          config.bucket,
          config.region,
          multipartThresholdBytes,
          partSizeBytes,
        );

  async function commitStorage(
    key: string,
    localPath: string,
  ): Promise<{ archive: StorageArchiveRef; created: boolean }> {
    assertStorageKey(key);
    const { sha256, bytes, created } = await backend.putFile(key, localPath);
    return {
      archive: { kind: "storage", location: key, sha256, bytes },
      created,
    };
  }

  return {
    async putSourceArchive(params, localPath) {
      const archiveId = sourceArchiveKey(params);
      const { archive, created } = await commitStorage(
        sourceKeyFor(params, archiveId),
        localPath,
      );
      return { archiveId, archive, created };
    },

    async putAssembledArchive(params, localPath) {
      const archiveId = assembledArchiveKey(params);
      const { archive, created } = await commitStorage(
        assembledKeyFor(params, archiveId),
        localPath,
      );
      return { archiveId, archive, created };
    },

    async putTransformOutput(params, localPath) {
      const outputId = transformOutputKey(params);
      const { archive, created } = await commitStorage(
        transformKeyFor(params, outputId),
        localPath,
      );
      return { outputId, archive, created };
    },

    async materialize(ref, destPath) {
      if (typeof destPath !== "string" || !destPath.trim())
        throw Error("Invalid materialization path");
      let stream: AsyncIterable<Uint8Array>;
      let expectedBytes: number | undefined;
      let expectedSha256: string | undefined;
      let label: string;
      if (ref.kind === "storage") {
        assertStorageKey(ref.location);
        if (
          typeof ref.sha256 !== "string" ||
          !SHA256_HEX_RE.test(ref.sha256) ||
          !Number.isSafeInteger(ref.bytes) ||
          ref.bytes <= 0
        )
          throw Error("Invalid storage archive reference");
        expectedBytes = ref.bytes;
        expectedSha256 = ref.sha256;
        label = ref.location;
        stream = await backend.readStream(ref.location, ref.bytes);
      } else if (ref.kind === "local") {
        if (typeof ref.location !== "string" || !ref.location.trim())
          throw Error("Invalid local archive reference");
        if (
          ref.sha256 !== undefined &&
          (typeof ref.sha256 !== "string" || !SHA256_HEX_RE.test(ref.sha256))
        )
          throw Error("Invalid local archive sha256");
        if (
          ref.bytes !== undefined &&
          (!Number.isSafeInteger(ref.bytes) || ref.bytes <= 0)
        )
          throw Error("Invalid local archive bytes");
        const st = await assertRegularFile(ref.location, "local artifact");
        if (ref.bytes !== undefined && st.size !== ref.bytes)
          throw Error(
            `Corrupt artifact size mismatch for ${ref.location}: expected ${ref.bytes}, got ${st.size}`,
          );
        expectedBytes = ref.bytes;
        expectedSha256 = ref.sha256;
        label = ref.location;
        stream = createReadStream(ref.location);
      } else {
        throw Error("Invalid archive reference");
      }

      await mkdir(dirname(destPath), { recursive: true });
      const temp = join(dirname(destPath), ".materialize-" + randomUUID());
      try {
        const { sha256, bytes } = await streamToTemp(
          stream,
          temp,
          expectedBytes,
        );
        if (
          bytes <= 0 ||
          (expectedBytes !== undefined && bytes !== expectedBytes) ||
          (expectedSha256 !== undefined && sha256 !== expectedSha256)
        )
          throw Error("Corrupt artifact integrity mismatch for " + label);
        await rename(temp, destPath);
        return { path: destPath, sha256, bytes };
      } catch (e) {
        closeStream(stream);
        await unlink(temp).catch(() => {});
        throw e;
      }
    },
  };
}
