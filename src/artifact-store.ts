import { createHash, randomUUID } from "node:crypto";
import {
  constants as fsConstants,
  createReadStream,
  createWriteStream,
  type BigIntStats,
} from "node:fs";
import {
  link,
  lstat,
  mkdir,
  open,
  readdir,
  rename,
  unlink,
} from "node:fs/promises";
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

export type MaterializeOptions = {
  /**
   * Hard-link immutable storage artifacts when on the same filesystem, falling
   * back to a verified streaming copy on EXDEV/EMLINK/unsupported FS or local refs.
   * Callers must treat the materialized path as read-only.
   */
  link?: boolean;
  /** Skip per-file `mkdir(dirname(destPath), { recursive: true })` when the parent directory already exists. */
  dirExists?: boolean;
};

const LINK_FALLBACK_CODES = new Set([
  "EEXIST",
  "EXDEV",
  "EMLINK",
  "EPERM",
  "ENOTSUP",
  "EOPNOTSUPP",
]);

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
          throw new ArtifactIntegrityError("Corrupt artifact size mismatch");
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
export class StagedArtifactError extends Error {}
export class ArtifactIntegrityError extends Error {}

function assertReadableFileStat(
  stat: BigIntStats | null,
  target: string,
  label = "artifact",
): asserts stat is BigIntStats {
  if (!stat) throw new MissingArtifact(`Missing ${label}: ${target}`);
  if (!stat.isFile())
    throw new ArtifactIntegrityError(
      `${label} must be a regular file: ${target}`,
    );
  if (stat.size <= 0n)
    throw new ArtifactIntegrityError(`${label} is empty: ${target}`);
}

async function streamCopyToDest(
  stream: Readable,
  destPath: string,
  expected: { bytes?: number; sha256?: string },
  mismatchMessage: string,
) {
  const dir = dirname(destPath);
  const temp = join(dir, ".materialize-" + randomUUID());
  try {
    await mkdir(dir, { recursive: true });
    const { sha256, bytes } = await streamToTemp(stream, temp, {
      maxBytes: expected.bytes,
    });
    if (
      (expected.bytes !== undefined && bytes !== expected.bytes) ||
      (expected.sha256 !== undefined && sha256 !== expected.sha256)
    )
      throw new ArtifactIntegrityError(mismatchMessage);
    await rename(temp, destPath);
    return { path: destPath, sha256, bytes };
  } catch (e) {
    stream.destroy();
    await unlink(temp).catch(() => {});
    throw e;
  }
}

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
      throw new StagedArtifactError(`Missing ${label}: ${localPath}`);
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
    const expectedSize = Number(st.size);
    const { sha256, bytes } = await hashStream(
      createReadStream(localPath, {
        fd: fh,
        autoClose: false,
        highWaterMark: 256 * 1024,
      }),
      expectedSize,
    );
    if (
      bytes !== expectedSize ||
      (expected && (bytes !== expected.bytes || sha256 !== expected.sha256))
    )
      throw new StagedArtifactError(
        "Staged artifact changed before commit: " + localPath,
      );
    await fh.sync();
    return { sha256, bytes, stat: st };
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
  ): Promise<{
    sha256: string;
    bytes: number;
    created: boolean;
    consumed?: boolean;
  }>;
  readStream(key: string): Promise<Readable>;
  /** The file itself, once it is known to be whole by its size. */
  storedPath(
    key: string,
    bytes: number,
    options?: { label?: string; mismatchMessage?: string },
  ): Promise<string>;
  linkTo(
    key: string,
    destPath: string,
    expected: ArtifactIntegrity,
    options?: { dirExists?: boolean; label?: string; mismatchMessage?: string },
  ): Promise<boolean>;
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

function sameLinkedFile(
  inspected: BigIntStats,
  linked: BigIntStats,
  expectedNlink: bigint,
): boolean {
  // POSIX link(2)/unlink(2) update ctime and nlink while preserving dev/ino/size/mtimeNs.
  return (
    inspected.dev === linked.dev &&
    inspected.ino === linked.ino &&
    inspected.size === linked.size &&
    inspected.mtimeNs === linked.mtimeNs &&
    linked.nlink === expectedNlink
  );
}

function filesystemBackend(root: string, linkFile = link): StorageBackend {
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
    localPath: string,
    expected?: ArtifactIntegrity,
  ) {
    await mkdir(dir, { recursive: true });
    const temp = join(dir, ".artifact-" + randomUUID());
    try {
      const { sha256, bytes } = await streamToTemp(
        createReadStream(localPath),
        temp,
        { flush: true, maxBytes: expected?.bytes },
      );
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
        const [{ sha256, bytes, stat: inspected }, target] = await Promise.all([
          inspectAndSyncStaged(localPath, label, expected),
          containedPath(key),
        ]);
        const dir = dirname(target);
        if (inspected.nlink === 1n) {
          await mkdir(dir, { recursive: true });
          let created = true;
          try {
            await linkFile(localPath, target);
          } catch (e) {
            const code = (e as NodeJS.ErrnoException).code;
            if (code === "EEXIST") created = false;
            else if (code === "EXDEV")
              return copyToTarget(target, dir, localPath, { sha256, bytes });
            else throw e;
          }
          if (created) {
            const targetStat = await lstat(target, { bigint: true });
            if (!sameLinkedFile(inspected, targetStat, 2n)) {
              await unlink(target).catch(() => {});
              throw new StagedArtifactError(
                "Staged artifact changed before commit: " + localPath,
              );
            }
          }
          await fsyncDir(dir);
          if (created) {
            await unlink(localPath);
            // Re-verify after detaching the scratch path so an in-place write
            // during fsyncDir cannot enter permanent storage undetected.
            const detachedStat = await lstat(target, { bigint: true });
            if (!sameLinkedFile(inspected, detachedStat, 1n)) {
              await unlink(target).catch(() => {});
              throw new StagedArtifactError(
                "Staged artifact changed before commit: " + localPath,
              );
            }
            return { sha256, bytes, created, consumed: true };
          }
          return { sha256, bytes, created };
        }
        return copyToTarget(target, dir, localPath, { sha256, bytes });
      }

      const st = await assertRegularFile(localPath, label);
      if (expected && st.size !== expected.bytes)
        throw Error("Staged artifact changed before commit: " + localPath);
      const target = await containedPath(key);
      return copyToTarget(target, dirname(target), localPath, expected);
    },

    async readStream(key) {
      const { path: target, stat } = await containedPathStat(key);
      assertReadableFileStat(stat, target);
      return createReadStream(target);
    },

    async storedPath(key, bytes, options) {
      const { path: target, stat } = await containedPathStat(key);
      assertReadableFileStat(stat, target, options?.label);
      if (stat.size !== BigInt(bytes))
        throw new ArtifactIntegrityError(
          options?.mismatchMessage ??
            `Corrupt artifact size mismatch for ${key}`,
        );
      return target;
    },

    async linkTo(key, destPath, expected, options) {
      const target = await this.storedPath(key, expected.bytes, options);
      if (!options?.dirExists)
        await mkdir(dirname(destPath), { recursive: true });
      try {
        await linkFile(target, destPath);
        return true;
      } catch (e) {
        const code = (e as NodeJS.ErrnoException).code;
        if (code && LINK_FALLBACK_CODES.has(code)) return false;
        throw e;
      }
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
          throw new ArtifactIntegrityError(
            "Artifact integrity mismatch before delete for " + key,
          );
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

export async function materializeAdoptedZip(
  work: string,
  name: string,
  destPath: string,
  expected: ArtifactIntegrity,
  options?: { dirExists?: boolean; linkFile?: typeof link },
) {
  if (!name || name === "." || name === ".." || /[/\\]/.test(name))
    throw new ArtifactIntegrityError("Invalid legacy record name");
  const key = "legacy-validated/" + name;
  const mismatch = `Adopted legacy archive corrupted: ${name}`;
  const backend = filesystemBackend(work, options?.linkFile);
  let linked: boolean;
  try {
    linked = await backend.linkTo(key, destPath, expected, {
      dirExists: options?.dirExists,
      label: "legacy validated file",
      mismatchMessage: mismatch,
    });
  } catch (e) {
    if (e instanceof Error && /symlink/i.test(e.message))
      throw new ArtifactIntegrityError(e.message);
    throw e;
  }
  if (linked) return { path: destPath, ...expected };
  return streamCopyToDest(
    await backend.readStream(key),
    destPath,
    expected,
    mismatch,
  );
}

export function createArtifactStore(
  config: Config["storage"],
  linkFile = link,
) {
  const backend = filesystemBackend(config.root, linkFile);

  async function verifyStored(
    key: string,
    sha256: string,
    bytes: number,
    mismatchMessage: string,
  ) {
    const actual = await hashStream(await backend.readStream(key), bytes);
    if (actual.bytes !== bytes || actual.sha256 !== sha256)
      throw new ArtifactIntegrityError(mismatchMessage);
  }

  async function commitStorage(
    key: string,
    localPath: string,
    expected?: ArtifactIntegrity,
    options?: PutArtifactOptions,
  ) {
    const { sha256, bytes, created, consumed } = await backend.putFile(
      key,
      localPath,
      expected,
      options,
    );
    if (!created) {
      await verifyStored(key, sha256, bytes, "Artifact conflict at " + key);
    }
    if (options?.consume && !consumed) await unlink(localPath);
    const archive: StorageArchiveRef = {
      kind: "storage",
      location: key,
      sha256,
      bytes,
    };
    return { archive, created };
  }

  async function storedArchive(
    location: string,
  ): Promise<StorageArchiveRef | null> {
    const stream = await backend.readStream(location).catch((e) => {
      if (e instanceof MissingArtifact) return null;
      throw e;
    });
    return (
      stream && { kind: "storage", location, ...(await hashStream(stream)) }
    );
  }

  return {
    putSourceArchive: async (
      p: SourceArtifactParams,
      localPath: string,
      expected?: ArtifactIntegrity,
      options?: PutArtifactOptions,
    ) => commitStorage(sourceArtifactKey(p), localPath, expected, options),

    /** The ZIP an interrupted fetch already stored, if any. */
    storedSourceArchive: (p: SourceArtifactParams) =>
      storedArchive(sourceArtifactKey(p)),

    /** The ZIP an interrupted assembly commit already stored, if any. */
    storedAssembledArchive: (p: AssembledArtifactParams) =>
      storedArchive(assembledArtifactKey(p)),

    /** Whether permanent storage already holds any assembled ZIP for this dataset version. */
    async hasAssembledArchives(
      p: Pick<AssembledArtifactParams, "fips" | "configCommit" | "datasetId">,
    ): Promise<boolean> {
      const dir = dirname(
        join(
          config.root,
          assembledArtifactKey({ ...p, runId: "probe", recordKey: "probe" }),
        ),
      );
      const entries = await readdir(dir).catch((e: NodeJS.ErrnoException) => {
        if (e.code === "ENOENT") return [];
        throw e;
      });
      return entries.some((name) => name.endsWith(".zip"));
    },

    putAssembledArchive: async (
      p: AssembledArtifactParams,
      localPath: string,
      expected?: ArtifactIntegrity,
      options?: PutArtifactOptions,
    ) => commitStorage(assembledArtifactKey(p), localPath, expected, options),

    putTransformOutput: async (
      p: TransformArtifactParams,
      localPath: string,
      options?: PutArtifactOptions,
    ) => commitStorage(transformArtifactKey(p), localPath, undefined, options),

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

    /** The stored file itself. Only read it, and nothing may delete it meanwhile. */
    async storedPath(ref: StorageArchiveRef) {
      assertArchiveRef(ref);
      return backend.storedPath(ref.location, ref.bytes);
    },

    async materialize(
      ref: ArchiveRef,
      destPath: string,
      options?: MaterializeOptions,
    ) {
      assertArchiveRef(ref);
      if (options?.link && ref.kind === "storage") {
        const linked = await backend.linkTo(ref.location, destPath, ref, {
          dirExists: options.dirExists,
        });
        if (linked)
          return { path: destPath, sha256: ref.sha256, bytes: ref.bytes };
      }
      const stream =
        ref.kind === "storage"
          ? await backend.readStream(ref.location)
          : (await assertRegularFile(ref.location, "local artifact"),
            createReadStream(ref.location));
      return streamCopyToDest(
        stream,
        destPath,
        ref,
        "Corrupt artifact integrity mismatch for " + ref.location,
      );
    },
  };
}

export type ArtifactStore = ReturnType<typeof createArtifactStore>;
