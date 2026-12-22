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
import { pathFor } from "./archive.ts";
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

async function syncDirOnce(dir: string) {
  const fh = await open(dir, "r");
  try {
    await fh.sync();
  } finally {
    await fh.close();
  }
}

/**
 * Coalesces concurrent directory fsyncs with two-phase group commit: callers
 * arriving while a sync is already running share one follow-up sync that starts
 * strictly after they arrived, so every caller's prior link/rename is durable.
 */
export function createDirFsyncer(
  sync: (dir: string) => Promise<void> = syncDirOnce,
) {
  type Slot = { pending?: PromiseWithResolvers<void> };
  const active = new Map<string, Slot>();
  return function fsyncDir(dir: string): Promise<void> {
    const key = resolve(dir);
    const existing = active.get(key);
    if (existing) {
      existing.pending ??= Promise.withResolvers<void>();
      return existing.pending.promise;
    }
    const slot: Slot = {};
    active.set(key, slot);
    const run = async () => {
      try {
        await sync(key);
      } finally {
        if (slot.pending) {
          const batch = slot.pending;
          delete slot.pending;
          void run().then(
            () => batch.resolve(),
            (err) => batch.reject(err),
          );
        } else {
          active.delete(key);
        }
      }
    };
    return run();
  };
}

export const fsyncDir = createDirFsyncer();

export class MissingArtifact extends Error {}

async function assertRegularFile(filePath: string, label: string) {
  let st;
  try {
    st = await lstat(filePath);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT")
      throw new MissingArtifact(`Missing ${label}: ${filePath}`);
    throw e;
  }
  if (!st.isFile()) throw Error(`${label} must be a regular file: ${filePath}`);
  if (st.size <= 0) throw Error(`${label} is empty: ${filePath}`);
  return st;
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

function filesystemBackend(root: string): StorageBackend {
  const resolvedRoot = resolve(root);
  const rootPrefix = resolvedRoot.endsWith(sep)
    ? resolvedRoot
    : resolvedRoot + sep;
  async function containedPath(key: string) {
    const target = await pathFor(root, key);
    if (!resolve(target).startsWith(rootPrefix))
      throw Error("Artifact key escapes storage root: " + key);
    return target;
  }

  return {
    async putFile(key, localPath, expected) {
      const target = await containedPath(key);
      const dir = dirname(target);
      await mkdir(dir, { recursive: true });
      const temp = join(dir, ".artifact-" + randomUUID());
      try {
        const { sha256, bytes } = await streamToTemp(
          createReadStream(localPath),
          temp,
          { flush: true, maxBytes: expected?.bytes },
        );
        if (
          expected &&
          (bytes !== expected.bytes || sha256 !== expected.sha256)
        )
          throw Error("Staged artifact changed before commit: " + localPath);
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
      const target = await containedPath(key);
      await assertRegularFile(target, "artifact");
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

export function createArtifactStore(config: Config["storage"]) {
  const backend = filesystemBackend(config.root);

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
  ) {
    const st = await assertRegularFile(localPath, "staged artifact");
    if (expected && st.size !== expected.bytes)
      throw Error("Staged artifact changed before commit: " + localPath);
    const { sha256, bytes, created } = await backend.putFile(
      key,
      localPath,
      expected,
    );
    if (!created) {
      await verifyStored(key, sha256, bytes, "Artifact conflict at " + key);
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
    ) => commitStorage(sourceArtifactKey(p), localPath, expected),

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
