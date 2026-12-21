import { type Stats } from "node:fs";
import {
  lstat,
  readdir,
  readFile,
  realpath,
  rmdir,
  unlink,
} from "node:fs/promises";
import { basename, dirname, join, relative, resolve, sep } from "node:path";
import { isCliInUse } from "./elephant-cli.ts";
import { lock } from "./mortgage-publish.ts";

import type { GarbageCollectionConfig as NodeGcConfig } from "./config.ts";

export type GarbageCollectionConfig = Pick<
  NodeGcConfig,
  "enabled" | "dryRun" | "retention" | "limits"
>;

export type GarbageCollectionInput = {
  root: string;
  config: GarbageCollectionConfig;
  now?: number;
};

export type GarbageCollectionResult = {
  scanned: number;
  eligible: number;
  deleted: number;
  bytesEligible: number;
  bytesDeleted: number;
  skipped: number;
  errors: string[];
};

const MS_PER_HOUR = 3_600_000;
const MS_PER_DAY = 86_400_000;
const FIPS_RE = /^\d{5}$/;
const FULL_COMMIT_RE = /^[0-9a-f]{40}$/;
const LOGICAL_ID_RE = /^[a-z][a-z0-9_-]{0,63}$/;
const COUNTY_SLUG_RE = /^[a-z0-9][a-z0-9-]{0,62}$/;
const GROUP_KEY_RE = /^[a-z0-9_]+$/;
const UUID_RE = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
const TRANSFORM_ATTEMPT_RE = new RegExp(`^[sa]-[0-9a-f]{64}-${UUID_RE}$`, "i");
const CAR_TEMP_RE = new RegExp(
  `^\\.(?:(?:download|tmp)-${UUID_RE}\\.car|validate-${UUID_RE}\\.csv|retired-${UUID_RE}\\.tmp)$`,
  "i",
);
const MATERIALIZE_TMP_RE = new RegExp(`^\\.materialize-${UUID_RE}$`, "i");
const LOCK_TMP_RE = new RegExp(`^\\.lock\\.${UUID_RE}$`, "i");
const SQLITE_PROTECTED_RE = /^catalog\.sqlite(?:-(?:wal|shm|journal))?$/;
const ROTATED_NODE_LOG_RE =
  /^(?:xyz\.elephant\.miner\.(?:node|restate|proxy\.[A-Za-z0-9._-]+)|mining-node)\.log(?:\.\d+|[-.]\d{4}-?\d{2}-?\d{2}(?:\.\d+)?)(?:\.(?:gz|bz2|xz|zst))?$/;
const SEMVER_RE = /^(0|[1-9]\d{0,7})\.(0|[1-9]\d{0,7})\.(0|[1-9]\d{0,7})$/;
const RELEASE_CONTROL_RE = /^[a-zA-Z0-9][.a-zA-Z0-9-]*$/;
const INSTALL_TMP_RE = /^\.install-[A-Za-z0-9._-]+$/;
const CLI_BINARY_RE = /^(\d+\.\d+\.\d+)-([a-f0-9]{64})$/;
const CLI_ARCHIVE_RE = /^([a-f0-9]{64})\.tar\.gz$/;
const CLI_STAGE_TMP_RE = new RegExp(
  `^(?:\\d+\\.\\d+\\.\\d+-[a-f0-9]{64}|[a-f0-9]{64}\\.tar\\.gz)\\.${UUID_RE}$`,
  "i",
);
const KNOWN_TRANSFORM_SCRATCH_FILES = new Set([
  "input.zip",
  "output.zip",
  "validate.csv",
]);

type Category =
  | "publish-shared"
  | "publish-runs"
  | "transform-work"
  | "logs"
  | "cli"
  | "releases";

type FileDeleteUnit = {
  kind: "file";
  path: string;
  bytes: number;
  mtimeMs: number;
  dev: number;
  ino: number;
  requiresTransformLock?: boolean;
};

type DirDeleteUnit = {
  kind: "dir";
  path: string;
  bytes: number;
  mtimeMs: number;
  lockSelf?: boolean;
  allowOnlyTransformScratch?: boolean;
  enforceScratchAge?: boolean;
  releaseCheck?: { releasesDir: string; version: string };
};

type DeleteUnit = FileDeleteUnit | DirDeleteUnit;

type CandidateBucket = {
  category: Category;
  key: string;
  lockDir?: string;
  transformLockDir?: string;
  items: DeleteUnit[];
};

function emptyResult(): GarbageCollectionResult {
  return {
    scanned: 0,
    eligible: 0,
    deleted: 0,
    bytesEligible: 0,
    bytesDeleted: 0,
    skipped: 0,
    errors: [],
  };
}

function validateConfig(config: GarbageCollectionConfig, now: number) {
  if (!Number.isFinite(now))
    throw new Error("Invalid garbage collection clock");
  const { retention, limits } = config;
  for (const [name, value] of [
    ["abandonedScratchHours", retention.abandonedScratchHours],
    ["temporaryFilesHours", retention.temporaryFilesHours],
    ["previousCarDays", retention.previousCarDays],
    ["logsDays", retention.logsDays],
  ] as const) {
    if (!Number.isFinite(value) || value < 0)
      throw new Error(`Invalid garbage collection retention.${name}`);
  }
  for (const [name, value] of [
    ["cliVersions", retention.cliVersions],
    ["nodeVersions", retention.nodeVersions],
  ] as const) {
    if (!Number.isSafeInteger(value) || value < 0)
      throw new Error(`Invalid garbage collection retention.${name}`);
  }
  if (retention.failedInputsDays !== null)
    throw new Error("failedInputsDays must be null");
  if (
    !Number.isSafeInteger(limits.maxConcurrentDeletes) ||
    limits.maxConcurrentDeletes < 1
  )
    throw new Error("Invalid garbage collection limits.maxConcurrentDeletes");
  if (!Number.isSafeInteger(limits.batchSize) || limits.batchSize < 0)
    throw new Error("Invalid garbage collection limits.batchSize");
}

async function safeLstat(path: string): Promise<Stats | null> {
  try {
    return await lstat(path);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw e;
  }
}

function isWithinRoot(canonicalRoot: string, realTarget: string): boolean {
  const prefix = canonicalRoot.endsWith(sep)
    ? canonicalRoot
    : canonicalRoot + sep;
  return realTarget === canonicalRoot || realTarget.startsWith(prefix);
}

function isPidAlive(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  if (pid === process.pid) return true;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return (e as NodeJS.ErrnoException).code === "EPERM";
  }
}

type LockState = "free" | "stale" | "active" | "unsafe";

async function readLockState(dir: string): Promise<LockState> {
  const lockPath = join(dir, ".lock");
  const st = await safeLstat(lockPath);
  if (!st) return "free";
  if (st.isSymbolicLink() || !st.isFile()) return "unsafe";
  let raw: string;
  try {
    raw = (await readFile(lockPath, "utf8")).trim();
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return "free";
    return "unsafe";
  }
  if (!/^[1-9]\d{0,9}$/.test(raw)) return "unsafe";
  return isPidAlive(Number(raw)) ? "active" : "stale";
}

function isLockContention(error: unknown): boolean {
  const msg = error instanceof Error ? error.message : String(error);
  return (
    msg.startsWith("Another publish is running") ||
    msg.startsWith("Cannot lock ")
  );
}

async function noSymlinkSegments(
  resolvedRoot: string,
  targetPath: string,
): Promise<boolean> {
  const rel = relative(resolvedRoot, targetPath);
  if (!rel || rel.startsWith("..") || rel.includes("\0")) return false;
  let current = resolvedRoot;
  for (const segment of rel.split(sep)) {
    if (!segment || segment === "." || segment === "..") return false;
    current = join(current, segment);
    const st = await safeLstat(current);
    if (!st || st.isSymbolicLink()) return false;
  }
  return true;
}

async function tryAcquireManagedLock(
  resolvedRoot: string,
  dir: string,
): Promise<
  | { status: "acquired"; release: () => Promise<void> }
  | { status: "busy" }
  | { status: "error"; message: string }
> {
  if (!(await noSymlinkSegments(resolvedRoot, dir))) return { status: "busy" };
  const dirStat = await safeLstat(dir);
  if (!dirStat || dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    return { status: "busy" };
  }
  const currentLock = await readLockState(dir);
  if (currentLock === "active" || currentLock === "unsafe") {
    return { status: "busy" };
  }
  try {
    return { status: "acquired", release: await lock(dir) };
  } catch (e) {
    if (isLockContention(e)) return { status: "busy" };
    return {
      status: "error",
      message: e instanceof Error ? e.message : String(e),
    };
  }
}

async function listSubdirs(
  dir: string,
  pattern: RegExp,
  result: GarbageCollectionResult,
): Promise<string[]> {
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return [];
    throw e;
  }
  const names: string[] = [];
  for (const entry of entries) {
    if (
      entry.isSymbolicLink() ||
      !entry.isDirectory() ||
      !pattern.test(entry.name)
    ) {
      result.skipped++;
      continue;
    }
    names.push(entry.name);
  }
  return names.sort();
}

function isAbandonedTempName(name: string, allowMaterialize: boolean): boolean {
  if (SQLITE_PROTECTED_RE.test(name)) return false;
  if (name.endsWith(".tmp") && name.length > 4) return true;
  if (LOCK_TMP_RE.test(name)) return true;
  if (allowMaterialize && MATERIALIZE_TMP_RE.test(name)) return true;
  return false;
}

function isOldEnough(mtimeMs: number, now: number, maxAgeMs: number): boolean {
  return mtimeMs <= now && now - mtimeMs >= maxAgeMs;
}

function isAllowedTransformScratchFile(name: string): boolean {
  return (
    name === ".lock" ||
    KNOWN_TRANSFORM_SCRATCH_FILES.has(name) ||
    isAbandonedTempName(name, true)
  );
}

function parseSemver(version: string): [number, number, number] | null {
  const m = SEMVER_RE.exec(version);
  if (!m) return null;
  return [Number(m[1]), Number(m[2]), Number(m[3])];
}

function compareSemver(a: string, b: string): number {
  const pa = parseSemver(a);
  const pb = parseSemver(b);
  if (!pa || !pb) return a < b ? -1 : a > b ? 1 : 0;
  for (let i = 0; i < 3; i++) {
    if (pa[i] !== pb[i]) return pa[i] - pb[i];
  }
  return 0;
}

function sortUnits(items: DeleteUnit[]): DeleteUnit[] {
  return items.sort((a, b) =>
    a.mtimeMs !== b.mtimeMs
      ? a.mtimeMs - b.mtimeMs
      : a.path < b.path
        ? -1
        : a.path > b.path
          ? 1
          : 0,
  );
}

type TreeWalkResult =
  | {
      safe: true;
      files: { path: string; bytes: number; isLock: boolean }[];
      dirs: string[];
      bytes: number;
      newestMtimeMs: number;
    }
  | { safe: false };

async function walkContainedTree(
  rootDir: string,
  options: {
    allowSubdirs: boolean;
    ignoreRootLock?: boolean;
    initialRootMtimeMs?: number;
    allowFile?: (name: string) => boolean;
  },
): Promise<TreeWalkResult> {
  const rootStat = await safeLstat(rootDir);
  if (!rootStat || rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    return { safe: false };
  }
  const files: { path: string; bytes: number; isLock: boolean }[] = [];
  const dirs: string[] = [];
  let bytes = 0;
  let newestMtimeMs = options.initialRootMtimeMs ?? rootStat.mtimeMs;

  async function walk(current: string): Promise<boolean> {
    let entries;
    try {
      entries = await readdir(current, { withFileTypes: true });
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code === "ENOENT") return false;
      throw e;
    }
    for (const entry of entries) {
      const full = join(current, entry.name);
      const st = await safeLstat(full);
      if (!st) return false;
      // npm creates links here on every install. Treat them as unlink-only
      // leaves in managed releases and never traverse the link target.
      const binLink =
        st.isSymbolicLink() &&
        options.allowSubdirs &&
        current.endsWith(sep + join("node_modules", ".bin"));
      if (st.isDirectory()) {
        if (!options.allowSubdirs) return false;
        if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
        if (!(await walk(full))) return false;
        dirs.push(full);
      } else if (st.isFile() || binLink) {
        if (options.allowFile && !options.allowFile(entry.name)) return false;
        const isLock = Boolean(
          options.ignoreRootLock &&
          current === rootDir &&
          entry.name === ".lock",
        );
        if (!isLock) {
          if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
          bytes += st.size;
        }
        files.push({ path: full, bytes: isLock ? 0 : st.size, isLock });
      } else {
        return false;
      }
    }
    return true;
  }

  if (!(await walk(rootDir))) return { safe: false };
  return { safe: true, files, dirs, bytes, newestMtimeMs };
}

async function scanWorkspaceDir(
  dir: string,
  options: {
    carCache?: boolean;
    allowZip: boolean;
    allowMaterialize: boolean;
    strictScratchDir: boolean;
    tempCutoffMs: number;
    now: number;
    requiresTransformLock?: boolean;
  },
  result: GarbageCollectionResult,
): Promise<FileDeleteUnit[]> {
  const dirStat = await safeLstat(dir);
  if (!dirStat) return [];
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    result.skipped++;
    return [];
  }
  const entries = await readdir(dir, { withFileTypes: true });
  const candidates: FileDeleteUnit[] = [];
  for (const entry of entries) {
    const isZip = options.allowZip && entry.name.endsWith(".zip");
    const isTemp = options.carCache
      ? CAR_TEMP_RE.test(entry.name)
      : isAbandonedTempName(entry.name, options.allowMaterialize);
    if (!isZip && !isTemp) {
      if (entry.isSymbolicLink() || options.strictScratchDir) {
        result.scanned++;
        result.skipped++;
      }
      continue;
    }
    result.scanned++;
    if (entry.isSymbolicLink() || !entry.isFile()) {
      result.skipped++;
      continue;
    }
    const filePath = join(dir, entry.name);
    const st = await safeLstat(filePath);
    if (!st || st.isSymbolicLink() || !st.isFile()) {
      result.skipped++;
      continue;
    }
    if (isTemp && !isOldEnough(st.mtimeMs, options.now, options.tempCutoffMs)) {
      continue;
    }
    candidates.push({
      kind: "file",
      path: filePath,
      bytes: st.size,
      mtimeMs: st.mtimeMs,
      dev: st.dev,
      ino: st.ino,
      ...(options.requiresTransformLock ? { requiresTransformLock: true } : {}),
    });
  }
  return candidates;
}

async function scanPublisherWorkspaces(
  resolvedRoot: string,
  kind: "publish-shared" | "publish-runs",
  parentPattern: RegExp,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket[]> {
  const baseDir = join(resolvedRoot, kind);
  const baseStat = await safeLstat(baseDir);
  if (!baseStat) return [];
  if (baseStat.isSymbolicLink() || !baseStat.isDirectory()) {
    result.skipped++;
    return [];
  }
  const tempCutoffMs = config.retention.temporaryFilesHours * MS_PER_HOUR;
  const buckets: CandidateBucket[] = [];

  for (const parent of await listSubdirs(baseDir, parentPattern, result)) {
    const parentDir = join(baseDir, parent);
    for (const group of await listSubdirs(parentDir, GROUP_KEY_RE, result)) {
      const workDir = join(parentDir, group);
      const lockState = await readLockState(workDir);
      if (lockState === "active" || lockState === "unsafe") {
        result.skipped++;
        continue;
      }
      const transformDir = join(workDir, "transform");
      let transformBlocked = false;
      if (kind === "publish-runs") {
        const tStat = await safeLstat(transformDir);
        if (tStat?.isSymbolicLink()) {
          transformBlocked = true;
        } else if (tStat?.isDirectory()) {
          const tLock = await readLockState(transformDir);
          transformBlocked = tLock === "active" || tLock === "unsafe";
        }
      }

      const candidates: FileDeleteUnit[] = [];
      if (transformBlocked) {
        const skippedRoot = await scanWorkspaceDir(
          workDir,
          {
            allowZip: false,
            allowMaterialize: false,
            strictScratchDir: false,
            tempCutoffMs,
            now,
          },
          emptyResult(),
        );
        result.scanned += skippedRoot.length;
        result.skipped += skippedRoot.length;
      } else {
        candidates.push(
          ...(await scanWorkspaceDir(
            workDir,
            {
              allowZip: false,
              allowMaterialize: false,
              strictScratchDir: false,
              tempCutoffMs,
              now,
              requiresTransformLock: kind === "publish-runs",
            },
            result,
          )),
        );
      }

      candidates.push(
        ...(await scanWorkspaceDir(
          join(workDir, "group"),
          {
            allowZip: true,
            allowMaterialize: true,
            strictScratchDir: true,
            tempCutoffMs,
            now,
          },
          result,
        )),
      );
      if (kind === "publish-shared")
        candidates.push(
          ...(await scanWorkspaceDir(
            join(workDir, "cars"),
            {
              carCache: true,
              allowZip: false,
              allowMaterialize: false,
              strictScratchDir: false,
              tempCutoffMs,
              now,
            },
            result,
          )),
        );
      const outStat = await safeLstat(join(workDir, "out"));
      if (outStat?.isSymbolicLink()) {
        result.skipped++;
      } else if (outStat?.isDirectory()) {
        candidates.push(
          ...(await scanWorkspaceDir(
            join(workDir, "out"),
            {
              allowZip: false,
              allowMaterialize: false,
              strictScratchDir: false,
              tempCutoffMs,
              now,
            },
            result,
          )),
        );
        candidates.push(
          ...(await scanWorkspaceDir(
            join(workDir, "out", "hashed"),
            {
              allowZip: true,
              allowMaterialize: false,
              strictScratchDir: true,
              tempCutoffMs,
              now,
            },
            result,
          )),
        );
      }
      if (!candidates.length) continue;

      buckets.push({
        category: kind,
        key: `${kind}:${parent}:${group}`,
        lockDir: workDir,
        ...(kind === "publish-runs" ? { transformLockDir: transformDir } : {}),
        items: sortUnits(candidates),
      });
    }
  }
  return buckets;
}

async function scanTransformScratch(
  resolvedRoot: string,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket[]> {
  const baseDir = join(resolvedRoot, "transform-work");
  const baseStat = await safeLstat(baseDir);
  if (!baseStat) return [];
  if (baseStat.isSymbolicLink() || !baseStat.isDirectory()) {
    result.skipped++;
    return [];
  }
  const cutoffMs = config.retention.abandonedScratchHours * MS_PER_HOUR;
  const buckets: CandidateBucket[] = [];

  for (const fips of await listSubdirs(baseDir, FIPS_RE, result)) {
    const fipsDir = join(baseDir, fips);
    for (const commit of await listSubdirs(fipsDir, FULL_COMMIT_RE, result)) {
      const commitDir = join(fipsDir, commit);
      for (const dataset of await listSubdirs(
        commitDir,
        LOGICAL_ID_RE,
        result,
      )) {
        const datasetDir = join(commitDir, dataset);
        for (const transformId of await listSubdirs(
          datasetDir,
          LOGICAL_ID_RE,
          result,
        )) {
          const txDir = join(datasetDir, transformId);
          const items: DirDeleteUnit[] = [];
          for (const attempt of await listSubdirs(
            txDir,
            TRANSFORM_ATTEMPT_RE,
            result,
          )) {
            result.scanned++;
            const attemptDir = join(txDir, attempt);
            const lockState = await readLockState(attemptDir);
            if (lockState === "active" || lockState === "unsafe") {
              result.skipped++;
              continue;
            }
            const tree = await walkContainedTree(attemptDir, {
              allowSubdirs: false,
              ignoreRootLock: true,
              allowFile: isAllowedTransformScratchFile,
            });
            if (!tree.safe) {
              result.skipped++;
              continue;
            }
            if (!isOldEnough(tree.newestMtimeMs, now, cutoffMs)) continue;
            items.push({
              kind: "dir",
              path: attemptDir,
              bytes: tree.bytes,
              mtimeMs: tree.newestMtimeMs,
              lockSelf: true,
              allowOnlyTransformScratch: true,
              enforceScratchAge: true,
            });
          }
          if (items.length) {
            buckets.push({
              category: "transform-work",
              key: `transform-work:${fips}:${commit}:${dataset}:${transformId}`,
              items: sortUnits(items),
            });
          }
        }
      }
    }
  }
  return buckets;
}

async function scanRotatedLogs(
  resolvedRoot: string,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket[]> {
  const logsDir = join(resolvedRoot, "logs");
  const dirStat = await safeLstat(logsDir);
  if (!dirStat) return [];
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    result.skipped++;
    return [];
  }
  const cutoffMs = config.retention.logsDays * MS_PER_DAY;
  const entries = await readdir(logsDir, { withFileTypes: true });
  const items: FileDeleteUnit[] = [];
  for (const entry of entries) {
    result.scanned++;
    if (
      entry.isSymbolicLink() ||
      !entry.isFile() ||
      !ROTATED_NODE_LOG_RE.test(entry.name)
    ) {
      result.skipped++;
      continue;
    }
    const filePath = join(logsDir, entry.name);
    const st = await safeLstat(filePath);
    if (!st || st.isSymbolicLink() || !st.isFile()) {
      result.skipped++;
      continue;
    }
    if (!isOldEnough(st.mtimeMs, now, cutoffMs)) continue;
    items.push({
      kind: "file",
      path: filePath,
      bytes: st.size,
      mtimeMs: st.mtimeMs,
      dev: st.dev,
      ino: st.ino,
    });
  }
  if (!items.length) return [];
  return [{ category: "logs", key: "logs", items: sortUnits(items) }];
}

async function scanSingleCliCache(
  cacheDir: string,
  bucketKey: string,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket | null> {
  const dirStat = await safeLstat(cacheDir);
  if (!dirStat) return null;
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    result.skipped++;
    return null;
  }

  // MortgagePublisher journals an executable path between Restate steps.
  // Its workspace can outlive this process and cannot tell us which pin is live.
  const mayResumeMortgage =
    bucketKey === "cli:publish" &&
    (await readdir(dirname(cacheDir), { withFileTypes: true })).some(
      (entry) => entry.isDirectory() && !entry.name.startsWith("."),
    );
  const entries = await readdir(cacheDir, { withFileTypes: true });
  const binaries: {
    version: string;
    hash: string;
    unit: FileDeleteUnit;
  }[] = [];
  const archives = new Map<string, FileDeleteUnit>();
  const items: FileDeleteUnit[] = [];
  const tempCutoffMs = config.retention.temporaryFilesHours * MS_PER_HOUR;
  for (const entry of entries) {
    result.scanned++;
    if (entry.isSymbolicLink() || !entry.isFile()) {
      result.skipped++;
      continue;
    }
    const filePath = join(cacheDir, entry.name);
    const st = await safeLstat(filePath);
    if (!st || st.isSymbolicLink() || !st.isFile()) {
      result.skipped++;
      continue;
    }
    const unit: FileDeleteUnit = {
      kind: "file",
      path: filePath,
      bytes: st.size,
      mtimeMs: st.mtimeMs,
      dev: st.dev,
      ino: st.ino,
    };

    const binMatch = CLI_BINARY_RE.exec(entry.name);
    if (binMatch && parseSemver(binMatch[1])) {
      binaries.push({ version: binMatch[1], hash: binMatch[2], unit });
      continue;
    }
    const archiveMatch = CLI_ARCHIVE_RE.exec(entry.name);
    if (archiveMatch) {
      archives.set(archiveMatch[1], unit);
      continue;
    }
    if (CLI_STAGE_TMP_RE.test(entry.name)) {
      if (isOldEnough(st.mtimeMs, now, tempCutoffMs)) items.push(unit);
      continue;
    }
    result.skipped++;
  }

  // Group by semver; if duplicate hashes exist for one version, skip all as anomalous.
  const byVersion = new Map<string, typeof binaries>();
  for (const bin of binaries) {
    const list = byVersion.get(bin.version) ?? [];
    list.push(bin);
    byVersion.set(bin.version, list);
  }

  const retainedHashes = new Set<string>();
  const evictedHashes = new Set<string>();
  const cleanVersions: { version: string; bin: (typeof binaries)[number] }[] =
    [];

  for (const [version, group] of byVersion) {
    if (group.length > 1) {
      result.skipped += group.length;
      for (const b of group) retainedHashes.add(b.hash);
    } else {
      cleanVersions.push({ version, bin: group[0] });
    }
  }

  cleanVersions.sort((a, b) => compareSemver(b.version, a.version));
  const requestedKeep = config.retention.cliVersions;
  const effectiveKeep = Math.max(1, requestedKeep);
  if (requestedKeep < 1 && cleanVersions.length > 0) {
    result.skipped++;
  }

  for (let i = 0; i < cleanVersions.length; i++) {
    const { bin } = cleanVersions[i];
    if (i < effectiveKeep || isCliInUse(bin.unit.path)) {
      retainedHashes.add(bin.hash);
      if (i >= effectiveKeep) result.skipped++;
    } else {
      evictedHashes.add(bin.hash);
      if (mayResumeMortgage) result.skipped++;
      else items.push(bin.unit);
    }
  }

  for (const [hash, archiveUnit] of archives) {
    if (retainedHashes.has(hash)) continue;
    if (
      evictedHashes.has(hash) ||
      isOldEnough(archiveUnit.mtimeMs, now, tempCutoffMs)
    ) {
      items.push(archiveUnit);
    }
  }

  if (!items.length) return null;
  return { category: "cli", key: bucketKey, items: sortUnits(items) };
}

async function scanCliCaches(
  resolvedRoot: string,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket[]> {
  const buckets: CandidateBucket[] = [];
  const rootCache = await scanSingleCliCache(
    join(resolvedRoot, ".elephant-cli"),
    "cli:root",
    config,
    now,
    result,
  );
  if (rootCache) buckets.push(rootCache);

  const publishStat = await safeLstat(join(resolvedRoot, "publish"));
  if (publishStat?.isSymbolicLink()) {
    result.skipped++;
  } else if (publishStat?.isDirectory()) {
    const publishCache = await scanSingleCliCache(
      join(resolvedRoot, "publish", ".elephant-cli"),
      "cli:publish",
      config,
      now,
      result,
    );
    if (publishCache) buckets.push(publishCache);
  }
  return buckets;
}

async function readReleaseControlFile(
  releasesDir: string,
  name: "current" | "pending",
): Promise<
  { status: "ok"; value: string } | { status: "missing" } | { status: "unsafe" }
> {
  const filePath = join(releasesDir, name);
  const st = await safeLstat(filePath);
  if (!st) return { status: "missing" };
  if (st.isSymbolicLink() || !st.isFile()) return { status: "unsafe" };
  let raw: string;
  try {
    raw = (await readFile(filePath, "utf8")).trim();
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT")
      return { status: "missing" };
    return { status: "unsafe" };
  }
  if (!RELEASE_CONTROL_RE.test(raw)) return { status: "unsafe" };
  return { status: "ok", value: raw };
}

async function isManagedNodeReleaseDir(dir: string): Promise<boolean> {
  const srcStat = await safeLstat(join(dir, "src"));
  if (!srcStat || srcStat.isSymbolicLink() || !srcStat.isDirectory())
    return false;
  const appStat = await safeLstat(join(dir, "src", "app.ts"));
  if (!appStat || appStat.isSymbolicLink() || !appStat.isFile()) return false;
  const pkgStat = await safeLstat(join(dir, "package.json"));
  if (!pkgStat || pkgStat.isSymbolicLink() || !pkgStat.isFile()) return false;
  return true;
}

async function scanNodeReleases(
  resolvedRoot: string,
  config: GarbageCollectionConfig,
  now: number,
  result: GarbageCollectionResult,
): Promise<CandidateBucket[]> {
  const releasesDir = join(resolvedRoot, "releases");
  const dirStat = await safeLstat(releasesDir);
  if (!dirStat) return [];
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
    result.skipped++;
    return [];
  }

  const currentCtl = await readReleaseControlFile(releasesDir, "current");
  if (currentCtl.status !== "ok") {
    result.skipped++;
    return [];
  }
  const pendingCtl = await readReleaseControlFile(releasesDir, "pending");
  if (pendingCtl.status === "unsafe") {
    result.skipped++;
    return [];
  }

  const current = currentCtl.value;
  const pending = pendingCtl.status === "ok" ? pendingCtl.value : null;
  const currentIsSemver = parseSemver(current) !== null;
  const scratchCutoffMs = config.retention.abandonedScratchHours * MS_PER_HOUR;
  const runningScript = process.argv[1] ? resolve(process.argv[1]) : null;

  const entries = await readdir(releasesDir, { withFileTypes: true });
  const belowCurrent: { version: string; unit: DirDeleteUnit }[] = [];
  const items: DirDeleteUnit[] = [];

  for (const entry of entries) {
    if (
      entry.name === "current" ||
      entry.name === "pending" ||
      entry.name === "rejected"
    ) {
      continue;
    }
    result.scanned++;
    if (entry.isSymbolicLink() || !entry.isDirectory()) {
      result.skipped++;
      continue;
    }
    const fullPath = join(releasesDir, entry.name);

    if (INSTALL_TMP_RE.test(entry.name)) {
      const tree = await walkContainedTree(fullPath, { allowSubdirs: true });
      if (!tree.safe) {
        result.skipped++;
        continue;
      }
      if (isOldEnough(tree.newestMtimeMs, now, scratchCutoffMs)) {
        items.push({
          kind: "dir",
          path: fullPath,
          bytes: tree.bytes,
          mtimeMs: tree.newestMtimeMs,
          enforceScratchAge: true,
        });
      }
      continue;
    }

    if (!SEMVER_RE.test(entry.name)) {
      result.skipped++;
      continue;
    }
    if (entry.name === current || entry.name === pending) continue;

    const resolvedDir = resolve(fullPath);
    if (runningScript && runningScript.startsWith(resolvedDir + sep)) {
      result.skipped++;
      continue;
    }
    if (!currentIsSemver || compareSemver(entry.name, current) > 0) {
      result.skipped++;
      continue;
    }
    if (!(await isManagedNodeReleaseDir(fullPath))) {
      result.skipped++;
      continue;
    }
    const tree = await walkContainedTree(fullPath, { allowSubdirs: true });
    if (!tree.safe) {
      result.skipped++;
      continue;
    }
    belowCurrent.push({
      version: entry.name,
      unit: {
        kind: "dir",
        path: fullPath,
        bytes: tree.bytes,
        mtimeMs: tree.newestMtimeMs,
        releaseCheck: { releasesDir, version: entry.name },
      },
    });
  }

  belowCurrent.sort((a, b) => compareSemver(b.version, a.version));
  const requestedBelow = Math.max(0, config.retention.nodeVersions - 1);
  // Always keep at least one rollback release below current.
  const effectiveBelow = Math.max(1, requestedBelow);
  if (requestedBelow < 1 && belowCurrent.length > 0) {
    result.skipped++;
  }
  for (let i = effectiveBelow; i < belowCurrent.length; i++) {
    items.push(belowCurrent[i].unit);
  }

  if (!items.length) return [];
  return [{ category: "releases", key: "releases", items: sortUnits(items) }];
}

async function verifyContainedFile(
  resolvedRoot: string,
  canonicalRoot: string,
  candidate: FileDeleteUnit,
): Promise<"ok" | "missing" | "unsafe"> {
  const st = await safeLstat(candidate.path);
  if (!st) return "missing";
  if (st.isSymbolicLink() || !st.isFile()) return "unsafe";
  if (!(await noSymlinkSegments(resolvedRoot, candidate.path))) return "unsafe";
  const realParent = await realpath(dirname(candidate.path)).catch(() => null);
  if (!realParent || !isWithinRoot(canonicalRoot, realParent)) return "unsafe";
  if (
    st.dev !== candidate.dev ||
    st.ino !== candidate.ino ||
    st.size !== candidate.bytes ||
    st.mtimeMs !== candidate.mtimeMs
  )
    return "unsafe";
  return "ok";
}

async function deleteContainedDir(
  resolvedRoot: string,
  canonicalRoot: string,
  unit: DirDeleteUnit,
  cutoffMs: number,
  now: number,
): Promise<{ status: "deleted" | "missing" | "unsafe"; bytes: number }> {
  const initialStat = await safeLstat(unit.path);
  if (!initialStat) return { status: "missing", bytes: 0 };
  if (
    initialStat.isSymbolicLink() ||
    !initialStat.isDirectory() ||
    !(await noSymlinkSegments(resolvedRoot, unit.path))
  ) {
    return { status: "unsafe", bytes: 0 };
  }
  const realDir = await realpath(unit.path).catch(() => null);
  if (
    !realDir ||
    realDir === canonicalRoot ||
    !isWithinRoot(canonicalRoot, realDir)
  ) {
    return { status: "unsafe", bytes: 0 };
  }

  if (unit.releaseCheck) {
    const { releasesDir, version } = unit.releaseCheck;
    const cur = await readReleaseControlFile(releasesDir, "current");
    const pend = await readReleaseControlFile(releasesDir, "pending");
    if (
      cur.status !== "ok" ||
      pend.status === "unsafe" ||
      cur.value === version ||
      (pend.status === "ok" && pend.value === version) ||
      !parseSemver(cur.value) ||
      compareSemver(version, cur.value) >= 0
    ) {
      return { status: "unsafe", bytes: 0 };
    }
  }

  let releaseSelf: (() => Promise<void>) | undefined;
  if (unit.lockSelf) {
    const acquired = await tryAcquireManagedLock(resolvedRoot, unit.path);
    if (acquired.status === "busy") return { status: "unsafe", bytes: 0 };
    if (acquired.status === "error") throw new Error(acquired.message);
    releaseSelf = acquired.release;
  }

  try {
    const tree = await walkContainedTree(unit.path, {
      allowSubdirs: !unit.allowOnlyTransformScratch,
      ignoreRootLock: Boolean(unit.lockSelf),
      initialRootMtimeMs: initialStat.mtimeMs,
      allowFile: unit.allowOnlyTransformScratch
        ? isAllowedTransformScratchFile
        : undefined,
    });
    if (!tree.safe) return { status: "unsafe", bytes: 0 };
    if (
      unit.enforceScratchAge &&
      !isOldEnough(tree.newestMtimeMs, now, cutoffMs)
    ) {
      return { status: "unsafe", bytes: 0 };
    }

    let bytesDeleted = 0;
    for (const file of tree.files) {
      if (file.isLock) continue;
      await unlink(file.path).catch((e) => {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      });
      bytesDeleted += file.bytes;
    }
    for (const dir of tree.dirs) {
      await rmdir(dir).catch((e) => {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      });
    }
    if (unit.lockSelf) {
      await unlink(join(unit.path, ".lock")).catch((e) => {
        if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
      });
    }
    await rmdir(unit.path).catch((e) => {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    });
    return { status: "deleted", bytes: bytesDeleted };
  } finally {
    await releaseSelf?.().catch(() => {});
  }
}

type SelectedBucket = Omit<CandidateBucket, "items"> & {
  items: DeleteUnit[];
};

function selectFairBatch(
  buckets: CandidateBucket[],
  batchSize: number,
): SelectedBucket[] {
  if (batchSize <= 0 || !buckets.length) return [];

  // Two-level round-robin: rotate across categories, and within each category
  // rotate across buckets so no single large county or category can starve others.
  const categoryOrder: Category[] = [];
  const byCategory = new Map<
    Category,
    { buckets: { bucket: CandidateBucket; next: number }[]; nextBucket: number }
  >();
  for (const bucket of buckets) {
    if (!bucket.items.length) continue;
    let group = byCategory.get(bucket.category);
    if (!group) {
      group = { buckets: [], nextBucket: 0 };
      byCategory.set(bucket.category, group);
      categoryOrder.push(bucket.category);
    }
    group.buckets.push({ bucket, next: 0 });
  }

  const chosen = new Map<string, SelectedBucket>();
  let remaining = batchSize;
  let activeCategories = categoryOrder.slice();

  while (remaining > 0 && activeCategories.length > 0) {
    const nextRound: Category[] = [];
    for (const cat of activeCategories) {
      if (remaining <= 0) break;
      const group = byCategory.get(cat)!;
      let picked = false;
      for (let tries = 0; tries < group.buckets.length; tries++) {
        const idx = (group.nextBucket + tries) % group.buckets.length;
        const entry = group.buckets[idx];
        if (entry.next < entry.bucket.items.length) {
          const item = entry.bucket.items[entry.next++];
          let target = chosen.get(entry.bucket.key);
          if (!target) {
            target = {
              category: entry.bucket.category,
              key: entry.bucket.key,
              lockDir: entry.bucket.lockDir,
              transformLockDir: entry.bucket.transformLockDir,
              items: [],
            };
            chosen.set(entry.bucket.key, target);
          }
          target.items.push(item);
          remaining--;
          group.nextBucket = (idx + 1) % group.buckets.length;
          picked = true;
          break;
        }
      }
      if (
        picked &&
        group.buckets.some((entry) => entry.next < entry.bucket.items.length)
      ) {
        nextRound.push(cat);
      }
    }
    activeCategories = nextRound;
  }

  return [...chosen.values()];
}

function createSemaphore(limit: number) {
  let active = 0;
  const waiters: (() => void)[] = [];
  return async <T>(fn: () => Promise<T>): Promise<T> => {
    while (active >= limit) {
      await new Promise<void>((res) => waiters.push(res));
    }
    active++;
    try {
      return await fn();
    } finally {
      active--;
      waiters.shift()?.();
    }
  };
}

async function executeBucket(
  resolvedRoot: string,
  canonicalRoot: string,
  bucket: SelectedBucket,
  config: GarbageCollectionConfig,
  now: number,
  withPermit: <T>(fn: () => Promise<T>) => Promise<T>,
  result: GarbageCollectionResult,
) {
  let releaseWork: (() => Promise<void>) | undefined;
  let releaseTransform: (() => Promise<void>) | undefined;
  let skipTransformProtected = false;

  if (bucket.lockDir) {
    const acquired = await tryAcquireManagedLock(resolvedRoot, bucket.lockDir);
    if (acquired.status === "busy") {
      result.skipped += bucket.items.length;
      return;
    }
    if (acquired.status === "error") {
      result.errors.push(`lock ${bucket.key}: ${acquired.message}`);
      return;
    }
    releaseWork = acquired.release;
  }

  try {
    if (
      bucket.transformLockDir &&
      bucket.items.some((c) => c.kind === "file" && c.requiresTransformLock)
    ) {
      const tStat = await safeLstat(bucket.transformLockDir);
      if (tStat?.isSymbolicLink()) {
        skipTransformProtected = true;
      } else if (tStat?.isDirectory()) {
        const acquired = await tryAcquireManagedLock(
          resolvedRoot,
          bucket.transformLockDir,
        );
        if (acquired.status === "busy") {
          skipTransformProtected = true;
        } else if (acquired.status === "error") {
          skipTransformProtected = true;
          result.errors.push(
            `lock ${bucket.key}/transform: ${acquired.message}`,
          );
        } else {
          releaseTransform = acquired.release;
        }
      }
    }

    const scratchCutoffMs =
      config.retention.abandonedScratchHours * MS_PER_HOUR;

    await Promise.all(
      bucket.items.map((item) =>
        withPermit(async () => {
          if (
            item.kind === "file" &&
            item.requiresTransformLock &&
            skipTransformProtected
          ) {
            result.skipped++;
            return;
          }
          try {
            if (item.kind === "dir") {
              const out = await deleteContainedDir(
                resolvedRoot,
                canonicalRoot,
                item,
                scratchCutoffMs,
                now,
              );
              if (out.status === "missing") return;
              if (out.status === "unsafe") {
                result.skipped++;
                return;
              }
              result.deleted++;
              result.bytesDeleted += out.bytes;
              return;
            }
            const verdict = await verifyContainedFile(
              resolvedRoot,
              canonicalRoot,
              item,
            );
            if (verdict === "missing") return;
            if (
              verdict === "unsafe" ||
              (bucket.category === "cli" && isCliInUse(item.path))
            ) {
              result.skipped++;
              return;
            }
            await unlink(item.path);
            result.deleted++;
            result.bytesDeleted += item.bytes;
          } catch (e) {
            if ((e as NodeJS.ErrnoException).code === "ENOENT") return;
            result.errors.push(
              `delete ${relative(resolvedRoot, item.path)}: ${e instanceof Error ? e.message : String(e)}`,
            );
          }
        }),
      ),
    );
  } finally {
    await releaseTransform?.();
    await releaseWork?.();
  }
}

export async function collectGarbage({
  root,
  config,
  now = Date.now(),
}: GarbageCollectionInput): Promise<GarbageCollectionResult> {
  validateConfig(config, now);
  if (!config.enabled) return emptyResult();

  const resolvedRoot = resolve(root);
  const rootStat = await safeLstat(resolvedRoot);
  if (!rootStat) return emptyResult();
  if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
    return { ...emptyResult(), skipped: 1 };
  }
  // install-macos.sh starts the node in the installation root. Only the
  // supervisor's explicit sibling releases path authorizes this layout.
  const installRoot =
    basename(resolvedRoot) === "data" &&
    process.env.MINING_RELEASES === join(dirname(resolvedRoot), "releases")
      ? dirname(resolvedRoot)
      : resolvedRoot;
  const canonicalRoot = await realpath(installRoot);
  const result = emptyResult();

  const buckets: CandidateBucket[] = [
    ...(await scanPublisherWorkspaces(
      resolvedRoot,
      "publish-shared",
      FIPS_RE,
      config,
      now,
      result,
    )),
    ...(await scanPublisherWorkspaces(
      resolvedRoot,
      "publish-runs",
      COUNTY_SLUG_RE,
      config,
      now,
      result,
    )),
    ...(await scanTransformScratch(resolvedRoot, config, now, result)),
    ...(await scanRotatedLogs(installRoot, config, now, result)),
    ...(await scanCliCaches(resolvedRoot, config, now, result)),
    ...(await scanNodeReleases(installRoot, config, now, result)),
  ];

  for (const bucket of buckets) {
    result.eligible += bucket.items.length;
    for (const item of bucket.items) result.bytesEligible += item.bytes;
  }

  if (config.dryRun || config.limits.batchSize === 0) return result;

  const selected = selectFairBatch(buckets, config.limits.batchSize);
  const withPermit = createSemaphore(config.limits.maxConcurrentDeletes);
  await Promise.all(
    selected.map((bucket) =>
      executeBucket(
        installRoot,
        canonicalRoot,
        bucket,
        config,
        now,
        withPermit,
        result,
      ),
    ),
  );

  return result;
}
