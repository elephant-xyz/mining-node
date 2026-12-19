import {
  GetObjectCommand,
  PutObjectCommand,
  S3Client,
  type S3ServiceException,
} from "@aws-sdk/client-s3";
import { createHash, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { link, lstat, mkdir, open, rename, unlink } from "node:fs/promises";
import { dirname, join, resolve as resolvePath } from "node:path";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { pathFor } from "./archive.ts";
import type { Config } from "./config.ts";
import {
  ARTIFACT_STORAGE_PREFIX,
  assembledArchiveKey,
  assertArchiveRef,
  isSafeStorageKey,
  sourceArchiveKey,
  transformOutputKey,
  type ArchiveRef,
  type StorageArchiveRef,
} from "./input-state.ts";

export { transformOutputKey };

export type ArtifactStorageConfig = Config["storage"];
export type SourceArtifactParams = Parameters<typeof sourceArchiveKey>[0];
export type AssembledArtifactParams = Parameters<typeof assembledArchiveKey>[0];
export type TransformArtifactParams = Parameters<typeof transformOutputKey>[0];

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

const sourceKeyFor = (p: SourceArtifactParams, id: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/sources/${p.sourceId}/${id}.zip`;

const assembledKeyFor = (p: AssembledArtifactParams, id: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/datasets/${p.datasetId}/${id}.zip`;

const transformKeyFor = (p: TransformArtifactParams, id: string) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/transforms/${p.datasetId}/${p.transformId}/${id}.zip`;

export const sourceArtifactKey = (p: SourceArtifactParams) =>
  sourceKeyFor(p, sourceArchiveKey(p));

export const assembledArtifactKey = (p: AssembledArtifactParams) =>
  assembledKeyFor(p, assembledArchiveKey(p));

export const transformArtifactKey = (p: TransformArtifactParams) =>
  transformKeyFor(p, transformOutputKey(p));

function assertStorageKey(key: string) {
  if (!isSafeStorageKey(key)) throw Error("Invalid artifact key: " + key);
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

async function hashStream(
  stream: Readable,
): Promise<{ sha256: string; bytes: number }> {
  const hash = createHash("sha256");
  let bytes = 0;
  try {
    for await (const chunk of stream) {
      const part = chunk as Uint8Array;
      bytes += part.length;
      hash.update(part);
    }
    return { sha256: hash.digest("hex"), bytes };
  } catch (e) {
    stream.destroy();
    throw e;
  }
}

async function streamToTemp(
  src: Readable,
  tempPath: string,
  { flush = false, maxBytes }: { flush?: boolean; maxBytes?: number } = {},
): Promise<{ sha256: string; bytes: number }> {
  const hash = createHash("sha256");
  let bytes = 0;
  await pipeline(
    src,
    async function* (chunks: AsyncIterable<Uint8Array>) {
      for await (const chunk of chunks) {
        bytes += chunk.length;
        if (maxBytes !== undefined && bytes > maxBytes)
          throw Error("Corrupt artifact size mismatch");
        hash.update(chunk);
        yield chunk;
      }
    },
    createWriteStream(tempPath, { flags: "wx", mode: 0o600, flush }),
  );
  return { sha256: hash.digest("hex"), bytes };
}

async function fsyncDir(dir: string) {
  const fh = await open(dir, "r");
  try {
    await fh.sync();
  } finally {
    await fh.close();
  }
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
  readStream(key: string): Promise<{ stream: Readable; bytes?: number }>;
};

function filesystemBackend(root: string): StorageBackend {
  const resolvedRoot = resolvePath(root);

  return {
    async putFile(key, localPath) {
      assertStorageKey(key);
      const srcStat = await assertRegularFile(localPath, "staged artifact");
      const target = await pathFor(resolvedRoot, key);
      const dir = dirname(target);
      await mkdir(dir, { recursive: true });
      const temp = join(dir, ".artifact-" + randomUUID());
      try {
        const { sha256, bytes } = await streamToTemp(
          createReadStream(localPath),
          temp,
          { flush: true },
        );
        if (bytes !== srcStat.size)
          throw Error("Staged artifact changed while committing");
        try {
          await link(temp, target);
          await fsyncDir(dir);
          return { sha256, bytes, created: true };
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
          return { sha256, bytes, created: false };
        }
      } finally {
        await unlink(temp).catch(() => {});
      }
    },

    async readStream(key) {
      assertStorageKey(key);
      const target = await pathFor(resolvedRoot, key);
      let st;
      try {
        st = await lstat(target);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === "ENOENT")
          throw Error("Missing artifact: " + key);
        throw e;
      }
      if (!st.isFile()) throw Error("Corrupt artifact (not a file): " + key);
      return { stream: createReadStream(target), bytes: st.size };
    },
  };
}

function s3Backend(bucket: string, region: string): StorageBackend {
  const client = new S3Client({ region });

  return {
    async putFile(key, localPath) {
      assertStorageKey(key);
      const srcStat = await assertRegularFile(localPath, "staged artifact");
      const { sha256, bytes } = await hashStream(createReadStream(localPath));
      if (bytes !== srcStat.size)
        throw Error("Staged artifact changed while committing");

      // ponytail: single PutObject, 5 GiB ceiling; multipart when an archive exceeds it
      const body = createReadStream(localPath);
      try {
        await client.send(
          new PutObjectCommand({
            Bucket: bucket,
            Key: key,
            Body: body,
            ContentLength: bytes,
            ChecksumSHA256: Buffer.from(sha256, "hex").toString("base64"),
            IfNoneMatch: "*",
            ContentType: "application/zip",
          }),
        );
        return { sha256, bytes, created: true };
      } catch (e) {
        if (isS3PreconditionFailed(e)) return { sha256, bytes, created: false };
        throw e;
      } finally {
        body.destroy();
      }
    },

    async readStream(key) {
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
      return {
        stream: result.Body as Readable,
        bytes: result.ContentLength,
      };
    },
  };
}

export function createArtifactStore(
  config: ArtifactStorageConfig,
): ArtifactStore {
  const backend =
    config.provider === "filesystem"
      ? filesystemBackend(config.root)
      : s3Backend(config.bucket, config.region);

  async function commitStorage(
    key: string,
    localPath: string,
  ): Promise<{ archive: StorageArchiveRef; created: boolean }> {
    const { sha256, bytes, created } = await backend.putFile(key, localPath);
    if (!created) {
      const existing = await backend.readStream(key);
      if (existing.bytes !== undefined && existing.bytes !== bytes) {
        existing.stream.destroy();
        throw Error("Artifact conflict at " + key);
      }
      const actual = await hashStream(existing.stream);
      if (actual.bytes !== bytes || actual.sha256 !== sha256)
        throw Error("Artifact conflict at " + key);
    }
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
      assertArchiveRef(ref);
      const source =
        ref.kind === "storage"
          ? await backend.readStream(ref.location)
          : {
              stream: createReadStream(
                (await assertRegularFile(ref.location, "local artifact"),
                ref.location),
              ),
              bytes: undefined,
            };
      if (
        ref.bytes !== undefined &&
        source.bytes !== undefined &&
        source.bytes !== ref.bytes
      ) {
        source.stream.destroy();
        throw Error(
          `Corrupt artifact size mismatch for ${ref.location}: expected ${ref.bytes}, got ${source.bytes}`,
        );
      }
      const dir = dirname(destPath);
      const temp = join(dir, ".materialize-" + randomUUID());
      try {
        await mkdir(dir, { recursive: true });
        const { sha256, bytes } = await streamToTemp(source.stream, temp, {
          maxBytes: ref.bytes,
        });
        if (
          bytes <= 0 ||
          (ref.bytes !== undefined && bytes !== ref.bytes) ||
          (ref.sha256 !== undefined && sha256 !== ref.sha256)
        )
          throw Error(
            "Corrupt artifact integrity mismatch for " + ref.location,
          );
        await rename(temp, destPath);
        return { path: destPath, sha256, bytes };
      } catch (e) {
        source.stream.destroy();
        await unlink(temp).catch(() => {});
        throw e;
      }
    },
  };
}
