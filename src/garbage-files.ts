import { type Dirent, type Stats } from "node:fs";
import {
  lstat,
  readdir,
  readFile,
  realpath,
  rm,
  unlink,
} from "node:fs/promises";
import { basename, dirname, join, relative, resolve, sep } from "node:path";
import { isCliInUse } from "./elephant-cli.ts";
import { lock, lockOwnerAlive } from "./mortgage-publish.ts";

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
const MATERIALIZE_TMP_RE = new RegExp(`^\\.materialize-${UUID_RE}$`, "i");
const CAR_TEMP_RE = new RegExp(
  `^\\.(?:(?:download|tmp)-${UUID_RE}\\.car|validate-${UUID_RE}\\.csv|retired-${UUID_RE}\\.tmp)$`,
  "i",
);
const LOCK_TMP_RE = new RegExp(`^\\.lock\\.${UUID_RE}$`, "i");
const ROTATED_NODE_LOG_RE =
  /^xyz\.elephant\.miner\.(?:node|restate|proxy\.[A-Za-z0-9._-]+)\.log(?:\.\d+|[-.]\d{4}-?\d{2}-?\d{2}(?:\.\d+)?)(?:\.(?:gz|bz2|xz|zst))?$/;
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
  "params.json",
  "record.json",
  "rows.jsonl",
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
  scratch?: boolean;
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

type SweepCtx = {
  root: string;
  canonicalRoot: string;
  config: GarbageCollectionConfig;
  now: number;
  result: GarbageCollectionResult;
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
  ] as const) {
    if (!Number.isFinite(value) || value <= 0)
      throw new Error(`Invalid garbage collection retention.${name}`);
  }
  for (const [name, value] of [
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

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

async function safeLstat(path: string): Promise<Stats | null> {
  try {
    return await lstat(path);
  } catch (e) {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw e;
  }
}

function isWithinDir(baseDir: string, target: string): boolean {
  const prefix = baseDir.endsWith(sep) ? baseDir : baseDir + sep;
  return target === baseDir || target.startsWith(prefix);
}

function freedBytes(st: Stats): number {
  return st.nlink > 1 ? 0 : st.size;
}

async function isLockedOrUnsafe(dir: string): Promise<boolean> {
  try {
    const lockPath = join(dir, ".lock");
    const st = await safeLstat(lockPath);
    if (!st) return false;
    if (!st.isFile()) return true;
    const raw = (await readFile(lockPath, "utf8")).trim();
    return !/^[1-9]\d{0,9}$/.test(raw) || lockOwnerAlive(lockPath, Number(raw));
  } catch (e) {
    return (e as NodeJS.ErrnoException).code !== "ENOENT";
  }
}

function isLockContention(error: unknown): boolean {
  const msg = errorMessage(error);
  return (
    msg.startsWith("Another publish is running") ||
    msg.startsWith("Cannot lock ")
  );
}

async function noSymlinkSegments(
  root: string,
  targetPath: string,
): Promise<boolean> {
  const rel = relative(root, targetPath);
  if (!rel || rel.startsWith("..")) return false;
  let current = root;
  for (const segment of rel.split(sep)) {
    current = join(current, segment);
    const st = await safeLstat(current);
    if (!st || st.isSymbolicLink()) return false;
  }
  return true;
}

async function tryAcquireManagedLock(
  root: string,
  dir: string,
): Promise<
  | { status: "acquired"; release: () => Promise<void> }
  | { status: "busy" }
  | { status: "error"; message: string }
> {
  if (!(await noSymlinkSegments(root, dir))) return { status: "busy" };
  const dirStat = await safeLstat(dir);
  if (!dirStat || !dirStat.isDirectory() || (await isLockedOrUnsafe(dir))) {
    return { status: "busy" };
  }
  try {
    return { status: "acquired", release: await lock(dir) };
  } catch (e) {
    if (isLockContention(e)) return { status: "busy" };
    return { status: "error", message: errorMessage(e) };
  }
}

async function listDir(dir: string, ctx: SweepCtx): Promise<Dirent[] | null> {
  try {
    const st = await lstat(dir);
    if (!st.isDirectory()) {
      ctx.result.skipped++;
      return null;
    }
    return await readdir(dir, { withFileTypes: true });
  } catch (e) {
    const code = (e as NodeJS.ErrnoException).code;
    if (code === "ENOENT" || code === "ENOTDIR") return null;
    ctx.result.errors.push(
      `scan ${relative(ctx.root, dir)}: ${errorMessage(e)}`,
    );
    return null;
  }
}

async function listSubdirs(
  dir: string,
  pattern: RegExp,
  ctx: SweepCtx,
): Promise<string[]> {
  const entries = await listDir(dir, ctx);
  if (!entries) return [];
  const names: string[] = [];
  for (const entry of entries) {
    if (!entry.isDirectory() || !pattern.test(entry.name)) {
      ctx.result.skipped++;
      continue;
    }
    names.push(entry.name);
  }
  return names.sort();
}

function isAbandonedTempName(name: string, allowMaterialize: boolean): boolean {
  if (name.endsWith(".tmp") && name.length > 4) return true;
  if (LOCK_TMP_RE.test(name)) return true;
  return allowMaterialize && MATERIALIZE_TMP_RE.test(name);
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

function compareSemver(a: string, b: string): number {
  return a.localeCompare(b, "en", { numeric: true });
}

function sortUnits(items: DeleteUnit[]): DeleteUnit[] {
  return items.sort(
    (a, b) =>
      a.mtimeMs - b.mtimeMs || (a.path < b.path ? -1 : a.path > b.path ? 1 : 0),
  );
}

async function fileUnit(
  path: string,
  ctx: SweepCtx,
): Promise<FileDeleteUnit | null> {
  let st: Stats | null;
  try {
    st = await safeLstat(path);
  } catch (e) {
    ctx.result.errors.push(
      `scan ${relative(ctx.root, path)}: ${errorMessage(e)}`,
    );
    ctx.result.skipped++;
    return null;
  }
  if (!st?.isFile()) {
    ctx.result.skipped++;
    return null;
  }
  return {
    kind: "file",
    path,
    bytes: freedBytes(st),
    mtimeMs: st.mtimeMs,
    dev: st.dev,
    ino: st.ino,
  };
}

async function inspectContainedTree(
  rootDir: string,
  options: { scratch?: boolean; initialRootMtimeMs?: number } = {},
): Promise<
  { safe: true; bytes: number; newestMtimeMs: number } | { safe: false }
> {
  const rootStat = await safeLstat(rootDir).catch(() => null);
  if (!rootStat || !rootStat.isDirectory()) return { safe: false };
  let bytes = 0;
  let newestMtimeMs = options.initialRootMtimeMs ?? rootStat.mtimeMs;

  async function walk(current: string): Promise<boolean> {
    let entries: Dirent[];
    try {
      entries = await readdir(current, { withFileTypes: true });
    } catch {
      return false;
    }
    for (const entry of entries) {
      const full = join(current, entry.name);
      const st = await safeLstat(full).catch(() => null);
      if (!st) return false;
      if (st.isSymbolicLink()) {
        if (options.scratch) return false;
        // Releases (npm ci --omit=dev) contain node_modules/.bin symlinks;
        // rm -rf unlinks symlinks directly without following targets.
        if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
        continue;
      }
      if (st.isDirectory()) {
        if (options.scratch) return false;
        if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
        if (!(await walk(full))) return false;
      } else if (st.isFile()) {
        if (options.scratch && !isAllowedTransformScratchFile(entry.name)) {
          return false;
        }
        const isLock = Boolean(
          options.scratch && current === rootDir && entry.name === ".lock",
        );
        if (!isLock) {
          if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
          bytes += freedBytes(st);
        }
      } else {
        return false;
      }
    }
    return true;
  }

  if (!(await walk(rootDir))) return { safe: false };
  return { safe: true, bytes, newestMtimeMs };
}

async function scanWorkspaceDir(
  dir: string,
  ctx: SweepCtx,
  options: {
    carCache?: boolean;
    zip?: boolean;
    materialize?: boolean;
    requiresTransformLock?: boolean;
  } = {},
): Promise<FileDeleteUnit[]> {
  const entries = await listDir(dir, ctx);
  if (!entries) return [];
  const tempCutoffMs = ctx.config.retention.temporaryFilesHours * MS_PER_HOUR;
  const candidates: FileDeleteUnit[] = [];
  for (const entry of entries) {
    const isZip = Boolean(options.zip && entry.name.endsWith(".zip"));
    const isTemp = options.carCache
      ? CAR_TEMP_RE.test(entry.name)
      : isAbandonedTempName(entry.name, Boolean(options.materialize));
    if (!isZip && !isTemp) {
      if (entry.isSymbolicLink() || options.zip) {
        ctx.result.scanned++;
        ctx.result.skipped++;
      }
      continue;
    }
    ctx.result.scanned++;
    const unit = await fileUnit(join(dir, entry.name), ctx);
    if (!unit) continue;
    if (isTemp && !isOldEnough(unit.mtimeMs, ctx.now, tempCutoffMs)) continue;
    candidates.push(
      options.requiresTransformLock
        ? { ...unit, requiresTransformLock: true }
        : unit,
    );
  }
  return candidates;
}

async function scanPublisherWorkspaces(
  kind: "publish-shared" | "publish-runs",
  parentPattern: RegExp,
  ctx: SweepCtx,
): Promise<CandidateBucket[]> {
  const baseDir = join(ctx.root, kind);
  const buckets: CandidateBucket[] = [];

  for (const parent of await listSubdirs(baseDir, parentPattern, ctx)) {
    const parentDir = join(baseDir, parent);
    for (const group of await listSubdirs(parentDir, GROUP_KEY_RE, ctx)) {
      const workDir = join(parentDir, group);
      if (await isLockedOrUnsafe(workDir)) {
        ctx.result.skipped++;
        continue;
      }
      const transformDir = join(workDir, "transform");
      let transformBlocked = false;
      if (kind === "publish-runs") {
        const tStat = await safeLstat(transformDir).catch(() => null);
        if (tStat) {
          transformBlocked =
            !tStat.isDirectory() || (await isLockedOrUnsafe(transformDir));
        }
      }

      const candidates: FileDeleteUnit[] = [];
      const rootTemps = await scanWorkspaceDir(workDir, ctx, {
        requiresTransformLock: kind === "publish-runs",
      });
      if (transformBlocked) ctx.result.skipped += rootTemps.length;
      else candidates.push(...rootTemps);

      candidates.push(
        ...(await scanWorkspaceDir(join(workDir, "group"), ctx, {
          zip: true,
          materialize: true,
        })),
      );
      if (kind === "publish-shared")
        candidates.push(
          ...(await scanWorkspaceDir(join(workDir, "cars"), ctx, {
            carCache: true,
          })),
        );
      const outStat = await safeLstat(join(workDir, "out")).catch(() => null);
      if (outStat && !outStat.isDirectory()) {
        ctx.result.skipped++;
      } else if (outStat) {
        candidates.push(...(await scanWorkspaceDir(join(workDir, "out"), ctx)));
        candidates.push(
          ...(await scanWorkspaceDir(join(workDir, "out", "hashed"), ctx, {
            zip: true,
          })),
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

async function scanTransformScratch(ctx: SweepCtx): Promise<CandidateBucket[]> {
  const baseDir = join(ctx.root, "transform-work");
  const cutoffMs = ctx.config.retention.abandonedScratchHours * MS_PER_HOUR;
  const buckets: CandidateBucket[] = [];

  for (const fips of await listSubdirs(baseDir, FIPS_RE, ctx)) {
    const fipsDir = join(baseDir, fips);
    for (const commit of await listSubdirs(fipsDir, FULL_COMMIT_RE, ctx)) {
      const commitDir = join(fipsDir, commit);
      for (const dataset of await listSubdirs(commitDir, LOGICAL_ID_RE, ctx)) {
        const datasetDir = join(commitDir, dataset);
        for (const transformId of await listSubdirs(
          datasetDir,
          LOGICAL_ID_RE,
          ctx,
        )) {
          const txDir = join(datasetDir, transformId);
          const items: DirDeleteUnit[] = [];
          for (const attempt of await listSubdirs(
            txDir,
            TRANSFORM_ATTEMPT_RE,
            ctx,
          )) {
            ctx.result.scanned++;
            const attemptDir = join(txDir, attempt);
            if (await isLockedOrUnsafe(attemptDir)) {
              ctx.result.skipped++;
              continue;
            }
            const tree = await inspectContainedTree(attemptDir, {
              scratch: true,
            });
            if (!tree.safe) {
              ctx.result.skipped++;
              continue;
            }
            if (!isOldEnough(tree.newestMtimeMs, ctx.now, cutoffMs)) continue;
            items.push({
              kind: "dir",
              path: attemptDir,
              bytes: tree.bytes,
              mtimeMs: tree.newestMtimeMs,
              scratch: true,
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

async function scanRotatedLogs(ctx: SweepCtx): Promise<CandidateBucket[]> {
  const logsDir = join(ctx.root, "logs");
  const entries = await listDir(logsDir, ctx);
  if (!entries) return [];
  const cutoffMs = ctx.config.retention.logsDays * MS_PER_DAY;
  const items: FileDeleteUnit[] = [];
  for (const entry of entries) {
    ctx.result.scanned++;
    if (!ROTATED_NODE_LOG_RE.test(entry.name)) {
      ctx.result.skipped++;
      continue;
    }
    const unit = await fileUnit(join(logsDir, entry.name), ctx);
    if (!unit || !isOldEnough(unit.mtimeMs, ctx.now, cutoffMs)) continue;
    items.push(unit);
  }
  if (!items.length) return [];
  return [{ category: "logs", key: "logs", items: sortUnits(items) }];
}

async function scanSingleCliCache(
  cacheDir: string,
  bucketKey: string,
  ctx: SweepCtx,
): Promise<CandidateBucket | null> {
  const entries = await listDir(cacheDir, ctx);
  if (!entries) return null;

  const binaries: { version: string; hash: string; unit: FileDeleteUnit }[] =
    [];
  const archives = new Map<string, FileDeleteUnit>();
  const items: FileDeleteUnit[] = [];
  const tempCutoffMs = ctx.config.retention.temporaryFilesHours * MS_PER_HOUR;
  // MortgagePublisher journals an executable path between Restate steps.
  // Its workspace can outlive this process and cannot tell us which pin is live.
  const mayResumeMortgage =
    bucketKey === "cli:publish" &&
    (await readdir(dirname(cacheDir), { withFileTypes: true })).some(
      (entry) => entry.isDirectory() && !entry.name.startsWith("."),
    );
  for (const entry of entries) {
    ctx.result.scanned++;
    const unit = await fileUnit(join(cacheDir, entry.name), ctx);
    if (!unit) continue;

    const binMatch = CLI_BINARY_RE.exec(entry.name);
    if (binMatch && SEMVER_RE.test(binMatch[1])) {
      binaries.push({ version: binMatch[1], hash: binMatch[2], unit });
      continue;
    }
    const archiveMatch = CLI_ARCHIVE_RE.exec(entry.name);
    if (archiveMatch) {
      archives.set(archiveMatch[1], unit);
      continue;
    }
    if (CLI_STAGE_TMP_RE.test(entry.name)) {
      if (isOldEnough(unit.mtimeMs, ctx.now, tempCutoffMs)) items.push(unit);
      continue;
    }
    ctx.result.skipped++;
  }

  // Group by semver; if duplicate hashes exist for one version, skip all as anomalous.
  const retainedHashes = new Set<string>();
  const evictedHashes = new Set<string>();
  const cleanVersions: (typeof binaries)[number][] = [];

  for (const group of Map.groupBy(binaries, (b) => b.version).values()) {
    if (group.length > 1) {
      ctx.result.skipped += group.length;
      for (const b of group) retainedHashes.add(b.hash);
    } else {
      cleanVersions.push(group[0]);
    }
  }

  cleanVersions.sort((a, b) => compareSemver(b.version, a.version));
  // Retain at least 2 versions so an in-flight or resumed publish pinning the
  // prior CLI across an upgrade never loses its executable.
  const requestedKeep = ctx.config.retention.cliVersions;
  const effectiveKeep = Math.max(2, requestedKeep);
  ctx.result.skipped += Math.max(
    0,
    Math.min(cleanVersions.length, effectiveKeep) - requestedKeep,
  );

  for (let i = 0; i < cleanVersions.length; i++) {
    const bin = cleanVersions[i];
    if (i < effectiveKeep || isCliInUse(bin.unit.path) || mayResumeMortgage) {
      retainedHashes.add(bin.hash);
      if (i >= effectiveKeep) ctx.result.skipped++;
    } else {
      evictedHashes.add(bin.hash);
      items.push(bin.unit);
    }
  }

  for (const [hash, archiveUnit] of archives) {
    if (retainedHashes.has(hash)) continue;
    if (
      evictedHashes.has(hash) ||
      isOldEnough(archiveUnit.mtimeMs, ctx.now, tempCutoffMs)
    ) {
      items.push(archiveUnit);
    }
  }

  if (!items.length) return null;
  return { category: "cli", key: bucketKey, items: sortUnits(items) };
}

async function scanCliCaches(ctx: SweepCtx): Promise<CandidateBucket[]> {
  const buckets: CandidateBucket[] = [];
  const rootCache = await scanSingleCliCache(
    join(ctx.root, ".elephant-cli"),
    "cli:root",
    ctx,
  );
  if (rootCache) buckets.push(rootCache);

  const publishStat = await safeLstat(join(ctx.root, "publish"));
  if (publishStat && !publishStat.isDirectory()) {
    ctx.result.skipped++;
  } else if (publishStat) {
    const publishCache = await scanSingleCliCache(
      join(ctx.root, "publish", ".elephant-cli"),
      "cli:publish",
      ctx,
    );
    if (publishCache) buckets.push(publishCache);
  }
  return buckets;
}

async function readReleaseControlFile(
  releasesDir: string,
  name: "current" | "pending" | "rejected",
): Promise<
  { status: "ok"; value: string } | { status: "missing" } | { status: "unsafe" }
> {
  const filePath = join(releasesDir, name);
  const st = await safeLstat(filePath);
  if (!st) return { status: "missing" };
  if (!st.isFile()) return { status: "unsafe" };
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
  if (!srcStat?.isDirectory()) return false;
  const appStat = await safeLstat(join(dir, "src", "app.ts"));
  if (!appStat?.isFile()) return false;
  const pkgStat = await safeLstat(join(dir, "package.json"));
  return Boolean(pkgStat?.isFile());
}

async function scanNodeReleases(ctx: SweepCtx): Promise<CandidateBucket[]> {
  const releasesDir = join(ctx.root, "releases");
  const entries = await listDir(releasesDir, ctx);
  if (!entries) return [];

  const currentCtl = await readReleaseControlFile(releasesDir, "current");
  if (currentCtl.status !== "ok") {
    ctx.result.skipped++;
    return [];
  }
  const pendingCtl = await readReleaseControlFile(releasesDir, "pending");
  const rejectedCtl = await readReleaseControlFile(releasesDir, "rejected");
  if (pendingCtl.status === "unsafe" || rejectedCtl.status === "unsafe") {
    ctx.result.skipped++;
    return [];
  }

  const current = currentCtl.value;
  const pending = pendingCtl.status === "ok" ? pendingCtl.value : null;
  const rejected = rejectedCtl.status === "ok" ? rejectedCtl.value : null;
  const currentIsSemver = SEMVER_RE.test(current);
  const scratchCutoffMs =
    ctx.config.retention.abandonedScratchHours * MS_PER_HOUR;
  const runningScript = process.argv[1] ? resolve(process.argv[1]) : null;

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
    ctx.result.scanned++;
    if (!entry.isDirectory()) {
      ctx.result.skipped++;
      continue;
    }
    const fullPath = join(releasesDir, entry.name);

    if (INSTALL_TMP_RE.test(entry.name)) {
      const tree = await inspectContainedTree(fullPath);
      if (!tree.safe) {
        ctx.result.skipped++;
        continue;
      }
      if (isOldEnough(tree.newestMtimeMs, ctx.now, scratchCutoffMs)) {
        items.push({
          kind: "dir",
          path: fullPath,
          bytes: tree.bytes,
          mtimeMs: tree.newestMtimeMs,
        });
      }
      continue;
    }

    if (!SEMVER_RE.test(entry.name)) {
      ctx.result.skipped++;
      continue;
    }
    if (entry.name === current || entry.name === pending) continue;

    if (runningScript && runningScript.startsWith(resolve(fullPath) + sep)) {
      ctx.result.skipped++;
      continue;
    }
    const isRejected = entry.name === rejected;
    if (
      !isRejected &&
      (!currentIsSemver || compareSemver(entry.name, current) > 0)
    ) {
      ctx.result.skipped++;
      continue;
    }
    if (!(await isManagedNodeReleaseDir(fullPath))) {
      ctx.result.skipped++;
      continue;
    }
    const tree = await inspectContainedTree(fullPath);
    if (!tree.safe) {
      ctx.result.skipped++;
      continue;
    }
    const unit: DirDeleteUnit = {
      kind: "dir",
      path: fullPath,
      bytes: tree.bytes,
      mtimeMs: tree.newestMtimeMs,
      releaseCheck: { releasesDir, version: entry.name },
    };
    // Evict failed rejected releases directly so they never displace a known-good rollback release.
    if (isRejected) items.push(unit);
    else belowCurrent.push({ version: entry.name, unit });
  }

  belowCurrent.sort((a, b) => compareSemver(b.version, a.version));
  const requestedBelow = Math.max(0, ctx.config.retention.nodeVersions - 1);
  // Always keep at least one known-good rollback release below current.
  const effectiveBelow = Math.max(1, requestedBelow);
  if (requestedBelow < 1 && belowCurrent.length > 0) ctx.result.skipped++;
  for (let i = effectiveBelow; i < belowCurrent.length; i++) {
    items.push(belowCurrent[i].unit);
  }

  if (!items.length) return [];
  return [{ category: "releases", key: "releases", items: sortUnits(items) }];
}

async function verifyContainedFile(
  ctx: SweepCtx,
  candidate: FileDeleteUnit,
): Promise<"ok" | "missing" | "unsafe"> {
  const st = await safeLstat(candidate.path);
  if (!st) return "missing";
  if (!st.isFile()) return "unsafe";
  if (!(await noSymlinkSegments(ctx.root, candidate.path))) return "unsafe";
  const realParent = await realpath(dirname(candidate.path)).catch(() => null);
  if (!realParent || !isWithinDir(ctx.canonicalRoot, realParent))
    return "unsafe";
  if (
    st.dev !== candidate.dev ||
    st.ino !== candidate.ino ||
    freedBytes(st) !== candidate.bytes ||
    st.mtimeMs !== candidate.mtimeMs
  )
    return "unsafe";
  return "ok";
}

async function deleteContainedDir(
  ctx: SweepCtx,
  unit: DirDeleteUnit,
): Promise<{ status: "deleted" | "missing" | "unsafe"; bytes: number }> {
  const initialStat = await safeLstat(unit.path);
  if (!initialStat) return { status: "missing", bytes: 0 };
  if (
    !initialStat.isDirectory() ||
    !(await noSymlinkSegments(ctx.root, unit.path))
  ) {
    return { status: "unsafe", bytes: 0 };
  }
  const realDir = await realpath(unit.path).catch(() => null);
  if (
    !realDir ||
    realDir === ctx.canonicalRoot ||
    !isWithinDir(ctx.canonicalRoot, realDir)
  ) {
    return { status: "unsafe", bytes: 0 };
  }

  if (unit.releaseCheck) {
    const { releasesDir, version } = unit.releaseCheck;
    const cur = await readReleaseControlFile(releasesDir, "current");
    const pend = await readReleaseControlFile(releasesDir, "pending");
    const rej = await readReleaseControlFile(releasesDir, "rejected");
    const isRejected = rej.status === "ok" && rej.value === version;
    if (
      cur.status !== "ok" ||
      pend.status === "unsafe" ||
      rej.status === "unsafe" ||
      cur.value === version ||
      (pend.status === "ok" && pend.value === version) ||
      (!isRejected &&
        (!SEMVER_RE.test(cur.value) || compareSemver(version, cur.value) >= 0))
    ) {
      return { status: "unsafe", bytes: 0 };
    }
  }

  let releaseSelf: (() => Promise<void>) | undefined;
  if (unit.scratch) {
    const acquired = await tryAcquireManagedLock(ctx.root, unit.path);
    if (acquired.status === "busy") return { status: "unsafe", bytes: 0 };
    if (acquired.status === "error") throw new Error(acquired.message);
    releaseSelf = acquired.release;
  }

  try {
    const tree = await inspectContainedTree(unit.path, {
      scratch: unit.scratch,
      initialRootMtimeMs: initialStat.mtimeMs,
    });
    if (!tree.safe) return { status: "unsafe", bytes: 0 };
    const cutoffMs = ctx.config.retention.abandonedScratchHours * MS_PER_HOUR;
    if (
      !unit.releaseCheck &&
      !isOldEnough(tree.newestMtimeMs, ctx.now, cutoffMs)
    ) {
      return { status: "unsafe", bytes: 0 };
    }
    // rm -rf unlinks symlinks directly without following targets.
    await rm(unit.path, { recursive: true, force: true });
    return { status: "deleted", bytes: tree.bytes };
  } finally {
    await releaseSelf?.().catch(() => {});
  }
}

function selectFairBatch(
  buckets: CandidateBucket[],
  batchSize: number,
): CandidateBucket[] {
  const ranked = [...Map.groupBy(buckets, (b) => b.category).values()]
    .flatMap((catBuckets, catIdx) =>
      catBuckets
        .flatMap((bucket, bIdx) =>
          bucket.items.map((item, i) => ({
            rank: i * catBuckets.length + bIdx,
            bucket,
            item,
          })),
        )
        .sort((a, b) => a.rank - b.rank)
        .map((entry, pos) => ({ ...entry, pos, catIdx })),
    )
    .sort((a, b) => a.pos - b.pos || a.catIdx - b.catIdx);

  const chosen = new Map<string, CandidateBucket>();
  for (const { bucket, item } of ranked.slice(0, batchSize)) {
    let target = chosen.get(bucket.key);
    if (!target) {
      target = { ...bucket, items: [] };
      chosen.set(bucket.key, target);
    }
    target.items.push(item);
  }
  return [...chosen.values()];
}

async function executeBucket(bucket: CandidateBucket, ctx: SweepCtx) {
  let releaseWork: (() => Promise<void>) | undefined;
  if (bucket.lockDir) {
    const acquired = await tryAcquireManagedLock(ctx.root, bucket.lockDir);
    if (acquired.status === "busy") {
      ctx.result.skipped += bucket.items.length;
      return;
    }
    if (acquired.status === "error") {
      ctx.result.errors.push(`lock ${bucket.key}: ${acquired.message}`);
      return;
    }
    releaseWork = acquired.release;
  }

  try {
    let releaseTransform: (() => Promise<void>) | undefined;
    let skipTransformProtected = false;
    try {
      if (
        bucket.transformLockDir &&
        bucket.items.some(
          (c) => c.kind === "file" && c.requiresTransformLock,
        ) &&
        (await safeLstat(bucket.transformLockDir))
      ) {
        const acquired = await tryAcquireManagedLock(
          ctx.root,
          bucket.transformLockDir,
        );
        if (acquired.status === "acquired") {
          releaseTransform = acquired.release;
        } else {
          skipTransformProtected = true;
          if (acquired.status === "error") {
            ctx.result.errors.push(
              `lock ${bucket.key}/transform: ${acquired.message}`,
            );
          }
        }
      }

      for (const item of bucket.items) {
        if (
          item.kind === "file" &&
          item.requiresTransformLock &&
          skipTransformProtected
        ) {
          ctx.result.skipped++;
          continue;
        }
        try {
          if (item.kind === "dir") {
            const out = await deleteContainedDir(ctx, item);
            if (out.status === "missing") continue;
            if (out.status === "unsafe") {
              ctx.result.skipped++;
              continue;
            }
            ctx.result.deleted++;
            ctx.result.bytesDeleted += out.bytes;
            continue;
          }
          const verdict = await verifyContainedFile(ctx, item);
          if (verdict === "missing") continue;
          if (
            verdict === "unsafe" ||
            (bucket.category === "cli" && isCliInUse(item.path))
          ) {
            ctx.result.skipped++;
            continue;
          }
          await unlink(item.path);
          ctx.result.deleted++;
          ctx.result.bytesDeleted += item.bytes;
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code === "ENOENT") continue;
          ctx.result.errors.push(
            `delete ${relative(ctx.root, item.path)}: ${errorMessage(e)}`,
          );
        }
      }
    } finally {
      await releaseTransform?.();
    }
  } finally {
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
  if (!rootStat.isDirectory()) return { ...emptyResult(), skipped: 1 };

  // install-macos.sh starts the node in the installation root. Only the
  // supervisor's explicit sibling releases path authorizes this layout.
  const installRoot =
    basename(resolvedRoot) === "data" &&
    process.env.MINING_RELEASES === join(dirname(resolvedRoot), "releases")
      ? dirname(resolvedRoot)
      : resolvedRoot;
  const ctx: SweepCtx = {
    root: installRoot,
    canonicalRoot: await realpath(installRoot),
    config,
    now,
    result: emptyResult(),
  };

  const data = { ...ctx, root: resolvedRoot };
  const scan = async (
    label: string,
    fn: () => Promise<CandidateBucket[]>,
  ): Promise<CandidateBucket[]> => {
    try {
      return await fn();
    } catch (e) {
      ctx.result.errors.push(`scan ${label}: ${errorMessage(e)}`);
      return [];
    }
  };

  const buckets: CandidateBucket[] = [
    ...(await scan("publish-shared", () =>
      scanPublisherWorkspaces("publish-shared", FIPS_RE, data),
    )),
    ...(await scan("publish-runs", () =>
      scanPublisherWorkspaces("publish-runs", COUNTY_SLUG_RE, data),
    )),
    ...(await scan("transform-work", () => scanTransformScratch(data))),
    ...(await scan("logs", () => scanRotatedLogs(ctx))),
    ...(await scan("cli", () => scanCliCaches(data))),
    ...(await scan("releases", () => scanNodeReleases(ctx))),
  ];

  for (const bucket of buckets) {
    ctx.result.eligible += bucket.items.length;
    for (const item of bucket.items) ctx.result.bytesEligible += item.bytes;
  }

  if (config.dryRun || config.limits.batchSize === 0) return ctx.result;

  const selected = selectFairBatch(buckets, config.limits.batchSize);
  let cursor = 0;
  const workerCount = Math.min(
    config.limits.maxConcurrentDeletes,
    selected.length,
  );
  await Promise.all(
    Array.from({ length: workerCount }, async () => {
      while (cursor < selected.length) {
        const bucket = selected[cursor++];
        try {
          await executeBucket(bucket, ctx);
        } catch (e) {
          ctx.result.errors.push(`sweep ${bucket.key}: ${errorMessage(e)}`);
        }
      }
    }),
  );

  return ctx.result;
}
