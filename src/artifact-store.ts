import {
  GetObjectCommand,
  PutObjectCommand,
  S3Client,
  type S3ServiceException,
} from "@aws-sdk/client-s3";
import { createHash, randomUUID } from "node:crypto";
import { createReadStream, createWriteStream } from "node:fs";
import { link, lstat, mkdir, open, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { pathFor } from "./archive.ts";
import type { Config } from "./config.ts";
import {
  ARTIFACT_STORAGE_PREFIX,
  assembledArchiveKey,
  assertArchiveRef,
  sourceArchiveKey,
  transformOutputKey,
  type ArchiveRef,
  type StorageArchiveRef,
} from "./input-state.ts";

export type SourceArtifactParams = Parameters<typeof sourceArchiveKey>[0];
export type AssembledArtifactParams = Parameters<typeof assembledArchiveKey>[0];
export type TransformArtifactParams = Parameters<typeof transformOutputKey>[0];

export type StoredArtifact = {
  archive: StorageArchiveRef;
  created: boolean;
};

export type MaterializedArtifact = {
  path: string;
  sha256: string;
  bytes: number;
};

export const sourceArtifactKey = (p: SourceArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/sources/${p.sourceId}/${sourceArchiveKey(p)}.zip`;

export const assembledArtifactKey = (p: AssembledArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/datasets/${p.datasetId}/${assembledArchiveKey(p)}.zip`;

export const transformArtifactKey = (p: TransformArtifactParams) =>
  `${ARTIFACT_STORAGE_PREFIX}${p.fips}/${p.configCommit}/transforms/${p.datasetId}/${p.transformId}/${transformOutputKey(p)}.zip`;

async function hashStream(
  stream: Readable,
): Promise<{ sha256: string; bytes: number }> {
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const chunk of stream) {
    const part = chunk as Uint8Array;
    bytes += part.length;
    hash.update(part);
  }
  return { sha256: hash.digest("hex"), bytes };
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
    createWriteStream(tempPath, { flags: "wx", flush }),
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
}

type StorageBackend = {
  putFile(
    key: string,
    localPath: string,
  ): Promise<{ sha256: string; bytes: number; created: boolean }>;
  readStream(key: string): Promise<Readable>;
};

function filesystemBackend(root: string): StorageBackend {
  return {
    async putFile(key, localPath) {
      await assertRegularFile(localPath, "staged artifact");
      const target = await pathFor(root, key);
      const dir = dirname(target);
      await mkdir(dir, { recursive: true });
      const temp = join(dir, ".artifact-" + randomUUID());
      try {
        const { sha256, bytes } = await streamToTemp(
          createReadStream(localPath),
          temp,
          { flush: true },
        );
        let created = true;
        try {
          await link(temp, target);
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
          created = false;
        }
        await fsyncDir(dir);
        return { sha256, bytes, created };
      } finally {
        await unlink(temp).catch(() => {});
      }
    },

    async readStream(key) {
      const target = await pathFor(root, key);
      await assertRegularFile(target, "artifact");
      return createReadStream(target);
    },
  };
}

function s3Backend(bucket: string, region: string): StorageBackend {
  const client = new S3Client({ region });

  return {
    async putFile(key, localPath) {
      await assertRegularFile(localPath, "staged artifact");
      const { sha256, bytes } = await hashStream(createReadStream(localPath));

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
        if ((e as S3ServiceException).$metadata?.httpStatusCode === 412)
          return { sha256, bytes, created: false };
        throw e;
      } finally {
        body.destroy();
      }
    },

    async readStream(key) {
      let result;
      try {
        result = await client.send(
          new GetObjectCommand({ Bucket: bucket, Key: key }),
        );
      } catch (e) {
        if ((e as Error).name === "NoSuchKey")
          throw Error("Missing artifact: " + key);
        throw e;
      }
      if (!result.Body) throw Error("Missing S3 response body for " + key);
      return result.Body as Readable;
    },
  };
}

export function createArtifactStore(config: Config["storage"]) {
  const backend =
    config.provider === "filesystem"
      ? filesystemBackend(config.root)
      : s3Backend(config.bucket, config.region);

  async function commitStorage(
    key: string,
    localPath: string,
  ): Promise<StoredArtifact> {
    const { sha256, bytes, created } = await backend.putFile(key, localPath);
    if (!created) {
      const actual = await hashStream(await backend.readStream(key));
      if (actual.bytes !== bytes || actual.sha256 !== sha256)
        throw Error("Artifact conflict at " + key);
    }
    return {
      archive: { kind: "storage", location: key, sha256, bytes },
      created,
    };
  }

  return {
    putSourceArchive: async (p: SourceArtifactParams, localPath: string) =>
      commitStorage(sourceArtifactKey(p), localPath),

    putAssembledArchive: async (
      p: AssembledArtifactParams,
      localPath: string,
    ) => commitStorage(assembledArtifactKey(p), localPath),

    putTransformOutput: async (p: TransformArtifactParams, localPath: string) =>
      commitStorage(transformArtifactKey(p), localPath),

    async materialize(
      ref: ArchiveRef,
      destPath: string,
    ): Promise<MaterializedArtifact> {
      assertArchiveRef(ref);
      const stream =
        ref.kind === "storage"
          ? await backend.readStream(ref.location)
          : (await assertRegularFile(ref.location, "local artifact"),
            createReadStream(ref.location));
      const dir = dirname(destPath);
      const temp = join(dir, ".materialize-" + randomUUID());
      try {
        await mkdir(dir, { recursive: true });
        const { sha256, bytes } = await streamToTemp(stream, temp, {
          maxBytes: ref.bytes,
        });
        if (
          (ref.bytes !== undefined && bytes !== ref.bytes) ||
          (ref.sha256 !== undefined && sha256 !== ref.sha256)
        )
          throw Error(
            "Corrupt artifact integrity mismatch for " + ref.location,
          );
        await rename(temp, destPath);
        return { path: destPath, sha256, bytes };
      } catch (e) {
        stream.destroy();
        await unlink(temp).catch(() => {});
        throw e;
      }
    },
  };
}

export type ArtifactStore = ReturnType<typeof createArtifactStore>;
