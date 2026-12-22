import { createHash, randomUUID } from "node:crypto";
import {
  constants as fsConstants,
  createReadStream,
  createWriteStream,
  type BigIntStats,
} from "node:fs";
import { link, lstat, mkdir, open, rename, unlink } from "node:fs/promises";
import { dirname, join, resolve, sep } from "node:path";
import type { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { pathForStat } from "./archive.ts";
import type { Config } from "./config.ts";
import {
  assembledArtifactKey,
  assertArchiveRef,
  isInputArtifactKey,
  sourceArtifactKey,
  transformArtifactKey,
  type ArchiveRef,
  type AssembledArtifactParams,
  type SourceArtifactParams,
  type StorageArchiveRef,
  type TransformArtifactParams,
} from "./input-state.ts";

export type ArtifactIntegrity = {
  sha256: string;
  bytes: number;
};

export type PutArtifactOptions = {
  /** Link directly into storage when on the same filesystem, then unlink `localPath`. */
  consume?: boolean;
  label?: string;
};

export type ArtifactStoreOps = {
  link?: typeof link;
};

export type DeleteInputArchiveResult = {
  alreadyMissing: boolean;
};

export async function hashStream(stream: Readable, maxBytes?: number) {
  const hash = createHash("sha256");
  let bytes = 0;
  for await (const chunk of stream) {
    const part = chunk as Uint8Array;
    bytes += part.length;
    if (maxBytes !== undefined && bytes > maxBytes) break;
    hash.update(part);
  }
  return { sha256: hash.digest("hex"), bytes };
}

async function streamToTemp(
  src: Readable,
  tempPath: string,
  { flush = false, maxBytes }: { flush?: boolean; maxBytes?: number } = {},
) {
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

export async function fsyncDir(dir: string) {
  const fh = await open(dir, "r");
  try {
    await fh.sync();
  } finally {
    await fh.close();
  }
}

export class StagedArtifactError extends Error {}
export class MissingArtifact extends StagedArtifactError {}

async function assertRegularFile(filePath: string, label: string) {
  let st;
  try {
    st = await lstat(filePath);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT")
      throw new MissingArtifact(`Missing ${label}: ${filePath}`);
    throw e;
  }
  if (!st.isFile())
    throw new StagedArtifactError(
      `${label} must be a regular file: ${filePath}`,
    );
  if (st.size <= 0)
    throw new StagedArtifactError(`${label} is empty: ${filePath}`);
  return st;
}

async function inspectAndSyncStaged(
  localPath: string,
  label: string,
  expected?: ArtifactIntegrity,
) {
  let fh;
  try {
    fh = await open(
      localPath,
      fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK,
    );
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT")
      throw new MissingArtifact(`Missing ${label}: ${localPath}`);
    if (code === "ELOOP")
      throw new StagedArtifactError(
        `${label} must be a regular file: ${localPath}`,
      );
    throw e;
  }
  try {
    const st = await fh.stat({ bigint: true });
    if (!st.isFile())
      throw new StagedArtifactError(
        `${label} must be a regular file: ${localPath}`,
      );
    if (st.size <= 0n)
      throw new StagedArtifactError(`${label} is empty: ${localPath}`);
    const size = Number(st.size);
    if (expected && size !== expected.bytes)
      throw Error("Staged artifact changed before commit: " + localPath);
    const { sha256, bytes } = await hashStream(
      createReadStream(localPath, {
        fd: fh,
        autoClose: false,
        highWaterMark: 256 * 1024,
      }),
      expected?.bytes ?? size,
    );
    if (bytes <= 0)
      throw new StagedArtifactError(`${label} is empty: ${localPath}`);
    if (
      bytes !== size ||
      (expected && (bytes !== expected.bytes || sha256 !== expected.sha256))
    )
      throw Error("Staged artifact changed before commit: " + localPath);
    await fh.sync();
    return { sha256, bytes, nlink: st.nlink };
  } finally {
    await fh.close();
  }
}

export async function inspectArtifactFile(
  localPath: string,
  label = "staged artifact",
): Promise<ArtifactIntegrity> {
  await assertRegularFile(localPath, label);
  return hashStream(createReadStream(localPath));
}

type StorageBackend = {
  putFile(
    key: string,
    localPath: string,
    expected?: ArtifactIntegrity,
    options?: PutArtifactOptions,
  ): Promise<{ sha256: string; bytes: number; created: boolean }>;
  readStream(key: string): Promise<Readable>;
  deleteFile(
    key: string,
    expected: ArtifactIntegrity,
    beforeDelete?: () => Promise<void>,
  ): Promise<DeleteInputArchiveResult>;
};

function sameFileIdentity(a: BigIntStats, b: BigIntStats): boolean {
  return (
    a.dev === b.dev &&
    a.ino === b.ino &&
    a.size === b.size &&
    a.mtimeNs === b.mtimeNs &&
    a.ctimeNs === b.ctimeNs
  );
}

function filesystemBackend(
  root: string,
  ops?: ArtifactStoreOps,
): StorageBackend {
  const linkFile = ops?.link ?? link;
  const resolvedRoot = resolve(root);
  const rootPrefix = resolvedRoot.endsWith(sep)
    ? resolvedRoot
    : resolvedRoot + sep;
  async function containedPathStat(key: string) {
    const resolved = await pathForStat(root, key);
    if (!resolve(resolved.path).startsWith(rootPrefix))
      throw Error("Artifact key escapes storage root: " + key);
    return resolved;
  }
  async function containedPath(key: string) {
    return (await containedPathStat(key)).path;
  }

  async function copyToTarget(
    target: string,
    dir: string,
    parentExists: boolean,
    localPath: string,
    expected?: ArtifactIntegrity,
  ) {
    if (!parentExists) await mkdir(dir, { recursive: true });
    const temp = join(dir, ".artifact-" + randomUUID());
    try {
      const write = () =>
        streamToTemp(createReadStream(localPath), temp, {
          flush: true,
          maxBytes: expected?.bytes,
        });
      let streamed;
      try {
        streamed = await write();
      } catch (e) {
        if (!parentExists || (e as NodeJS.ErrnoException).code !== "ENOENT")
          throw e;
        await mkdir(dir, { recursive: true });
        streamed = await write();
      }
      const { sha256, bytes } = streamed;
      if (expected && (bytes !== expected.bytes || sha256 !== expected.sha256))
        throw Error("Staged artifact changed before commit: " + localPath);
      let created = true;
      try {
        await linkFile(temp, target);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
        created = false;
      }
      await fsyncDir(dir);
      return { sha256, bytes, created };
    } finally {
      await unlink(temp).catch(() => {});
    }
  }

  return {
    async putFile(key, localPath, expected, options) {
      const label = options?.label ?? "staged artifact";
      if (options?.consume) {
        const [stagedRes, targetRes] = await Promise.allSettled([
          inspectAndSyncStaged(localPath, label, expected),
          containedPathStat(key),
        ]);
        if (stagedRes.status === "rejected") throw stagedRes.reason;
        if (targetRes.status === "rejected") throw targetRes.reason;
        const { sha256, bytes, nlink } = stagedRes.value;
        const { path: target, parentExists } = targetRes.value;
        const dir = dirname(target);
        if (nlink === 1n) {
          if (!parentExists) await mkdir(dir, { recursive: true });
          for (let attempt = 0; ; attempt++) {
            try {
              await linkFile(localPath, target);
              await fsyncDir(dir);
              return { sha256, bytes, created: true };
            } catch (e) {
              const code = (e as NodeJS.ErrnoException).code;
              if (code === "EEXIST") {
                await fsyncDir(dir);
                return { sha256, bytes, created: false };
              }
              if (code === "EXDEV")
                return copyToTarget(target, dir, true, localPath, {
                  sha256,
                  bytes,
                });
              if (code === "ENOENT" && parentExists && attempt === 0) {
                await mkdir(dir, { recursive: true });
                continue;
              }
              throw e;
            }
          }
        }
        return copyToTarget(target, dir, parentExists, localPath, {
          sha256,
          bytes,
        });
      }

      const st = await assertRegularFile(localPath, label);
      if (expected && st.size !== expected.bytes)
        throw Error("Staged artifact changed before commit: " + localPath);
      const { path: target, parentExists } = await containedPathStat(key);
      return copyToTarget(
        target,
        dirname(target),
        parentExists,
        localPath,
        expected,
      );
    },

    async readStream(key) {
      const { path: target, stat } = await containedPathStat(key);
      if (!stat) throw new MissingArtifact(`Missing artifact: ${target}`);
      if (!stat.isFile())
        throw new StagedArtifactError(
          `artifact must be a regular file: ${target}`,
        );
      if (stat.size <= 0)
        throw new StagedArtifactError(`artifact is empty: ${target}`);
      return createReadStream(target);
    },

    async deleteFile(key, expected, beforeDelete) {
      const target = await containedPath(key);
      let fh;
      try {
        fh = await open(
          target,
          fsConstants.O_RDONLY |
            fsConstants.O_NOFOLLOW |
            fsConstants.O_NONBLOCK,
        );
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === "ENOENT")
          return { alreadyMissing: true };
        throw e;
      }
      let stBefore: BigIntStats;
      try {
        stBefore = await fh.stat({ bigint: true });
        if (!stBefore.isFile())
          throw Error("Refusing to delete non-regular artifact: " + key);
        const actual = await hashStream(
          createReadStream(target, { fd: fh, autoClose: false }),
          expected.bytes,
        );
        if (
          actual.bytes !== expected.bytes ||
          actual.sha256 !== expected.sha256
        )
          throw Error("Artifact integrity mismatch before delete for " + key);
      } finally {
        await fh.close();
      }
      await beforeDelete?.();
      // POSIX has no atomic unlink-if-inode-matches syscall; re-verify
      // containment and inode identity immediately before unlink to minimize
      // the residual kernel TOCTOU window.
      const checkedTarget = await containedPath(key);
      try {
        const stNow = await lstat(checkedTarget, { bigint: true });
        if (!sameFileIdentity(stBefore, stNow))
          throw Error("Artifact changed before delete for " + key);
        await unlink(checkedTarget);
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code === "ENOENT")
          return { alreadyMissing: true };
        throw e;
      }
      await fsyncDir(dirname(checkedTarget)).catch((e) => {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      });
      return { alreadyMissing: false };
    },
  };
}

export async function retireAdoptedZip(
  work: string,
  name: string,
  expected: ArtifactIntegrity,
  beforeDelete: () => Promise<void>,
) {
  if (!/^[a-zA-Z0-9_-]+-[0-9]+\.zip$/.test(name))
    throw Error("Invalid legacy record name");
  return filesystemBackend(work).deleteFile(
    "legacy-validated/" + name,
    expected,
    beforeDelete,
  );
}

export function createArtifactStore(
  config: Config["storage"],
  ops?: ArtifactStoreOps,
) {
  const backend = filesystemBackend(config.root, ops);

  async function verifyStored(
    key: string,
    sha256: string,
    bytes: number,
    mismatchMessage: string,
  ) {
    const actual = await hashStream(await backend.readStream(key), bytes);
    if (actual.bytes !== bytes || actual.sha256 !== sha256)
      throw Error(mismatchMessage);
  }

  async function commitStorage(
    key: string,
    localPath: string,
    expected?: ArtifactIntegrity,
    options?: PutArtifactOptions,
  ) {
    const { sha256, bytes, created } = await backend.putFile(
      key,
      localPath,
      expected,
      options,
    );
    if (!created) {
      await verifyStored(key, sha256, bytes, "Artifact conflict at " + key);
    }
    if (options?.consume) {
      await unlink(localPath).catch((e) => {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      });
    }
    const archive: StorageArchiveRef = {
      kind: "storage",
      location: key,
      sha256,
      bytes,
    };
    return { archive, created };
  }

  return {
    putSourceArchive: async (
      p: SourceArtifactParams,
      localPath: string,
      expected?: ArtifactIntegrity,
      options?: PutArtifactOptions,
    ) => commitStorage(sourceArtifactKey(p), localPath, expected, options),

    /** The ZIP an interrupted fetch already stored, if any. */
    async storedSourceArchive(
      p: SourceArtifactParams,
    ): Promise<StorageArchiveRef | null> {
      const location = sourceArtifactKey(p);
      const stream = await backend.readStream(location).catch((e) => {
        if (e instanceof MissingArtifact) return null;
        throw e;
      });
      return (
        stream && { kind: "storage", location, ...(await hashStream(stream)) }
      );
    },

    putAssembledArchive: async (
      p: AssembledArtifactParams,
      localPath: string,
      expected?: ArtifactIntegrity,
    ) => commitStorage(assembledArtifactKey(p), localPath, expected),

    putTransformOutput: async (p: TransformArtifactParams, localPath: string) =>
      commitStorage(transformArtifactKey(p), localPath),

    async verifyArchive(ref: StorageArchiveRef) {
      await verifyStored(
        ref.location,
        ref.sha256,
        ref.bytes,
        "Corrupt artifact integrity mismatch for " + ref.location,
      );
      return ref;
    },
    async retireTransform(
      ref: StorageArchiveRef,
      params: TransformArtifactParams,
      beforeDelete: () => Promise<void>,
    ) {
      const key = transformArtifactKey(params);
      if (ref.kind !== "storage")
        throw Error("Invalid transform storage reference");
      assertArchiveRef(ref, key);
      return backend.deleteFile(key, ref, beforeDelete);
    },

    async deleteInputArchive(
      ref: StorageArchiveRef,
      expectedKey: string,
      beforeDelete?: () => Promise<void>,
    ): Promise<DeleteInputArchiveResult> {
      if (!isInputArtifactKey(expectedKey))
        throw Error(
          "Refusing to delete non-input artifact key: " + expectedKey,
        );
      if (ref?.kind !== "storage")
        throw Error("Refusing to delete non-storage archive reference");
      assertArchiveRef(ref, expectedKey);
      return backend.deleteFile(
        expectedKey,
        {
          sha256: ref.sha256,
          bytes: ref.bytes,
        },
        beforeDelete,
      );
    },

    async materialize(ref: ArchiveRef, destPath: string) {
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
