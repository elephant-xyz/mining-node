import { type Dirent, type Stats } from "node:fs";
import {
  lstat,
  readdir,
  readFile,
  realpath,
  rmdir,
  unlink,
} from "node:fs/promises";
import {
  basename,
  dirname,
  isAbsolute,
  join,
  relative,
  resolve,
  sep,
} from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { inspectArtifactFile } from "./artifact-store.ts";
import { isCliInUse } from "./elephant-cli.ts";
import { isTransformAttemptActive } from "./record-workflow.ts";
import { resolveCounty } from "./fips.ts";
import { removeTreeNow } from "./remove-tree.ts";
import {
  groupKey,
  lock,
  lockOwnerAlive,
  LockBusy,
  type Progress as MortgageProgress,
} from "./mortgage-publish.ts";
import {
  isSharedInputCounty,
  type Config,
  type GarbageCollectionConfig as NodeGcConfig,
} from "./config.ts";
import {
  NEWEST_CAR_VERSION,
  type CatalogLegacyAdoption,
} from "./shared-publisher-catalog.ts";

export type GarbageCollectionConfig = Pick<
  NodeGcConfig,
  "enabled" | "dryRun" | "retention" | "limits"
>;

export type GarbageCollectionInput = {
  root: string;
  config: GarbageCollectionConfig;
  now?: number;
  loadCounties?: () => Promise<Config["counties"]>;
  /** Whether the CAR in a shared publisher's folder is complete. */
  carIntact?: (work: string, cid: string) => Promise<boolean>;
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
// An elephant-cli that is stopped leaves its own temporary file, `.tmp` and six
// letters or digits. It can share its blocks with a CAR, whose space then stays taken.
const CAR_TEMP_RE = new RegExp(
  `^\\.(?:(?:download|tmp)-${UUID_RE}\\.car(?:\\.zst)?|tmp[a-z0-9]{6}|validate-${UUID_RE}\\.csv|retired-${UUID_RE}\\.tmp)$`,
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
  | "adopted-legacy"
  | "transform-work"
  | "logs"
  | "cli"
  | "releases";

type AdoptedLegacyKind = "publish-runs" | "publish" | "prepare";

type AdoptedLegacyCheck = {
  kind: AdoptedLegacyKind;
  entry: string;
  group: string;
  fips: string;
  sharedDir: string;
};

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
  adoptedLegacy?: AdoptedLegacyCheck;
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
  dataRoot: string;
  canonicalDataRoot: string;
  config: GarbageCollectionConfig;
  now: number;
  result: GarbageCollectionResult;
  loadCounties?: () => Promise<Config["counties"]>;
  carIntact?: (work: string, cid: string) => Promise<boolean>;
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
    ["adoptedLegacyHours", retention.adoptedLegacyHours],
  ] as const) {
    if (
      value === null
        ? name !== "adoptedLegacyHours"
        : !Number.isFinite(value) || value <= 0
    )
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
    if (e instanceof LockBusy) return { status: "busy" };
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
  options: {
    scratch?: boolean;
    allowSymlinks?: boolean;
    initialDirMtimes?: Map<string, number>;
  } = {},
): Promise<
  { safe: true; bytes: number; newestMtimeMs: number } | { safe: false }
> {
  const rootStat = await safeLstat(rootDir).catch(() => null);
  if (!rootStat || !rootStat.isDirectory()) return { safe: false };
  const allowSymlinks = options.allowSymlinks ?? !options.scratch;
  let bytes = 0;
  let newestMtimeMs =
    options.initialDirMtimes?.get(rootDir) ?? rootStat.mtimeMs;
  const hardlinks = new Map<
    string,
    { size: number; nlink: number; seen: number }
  >();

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
        if (!allowSymlinks) return false;
        // Releases (npm ci --omit=dev) contain node_modules/.bin symlinks;
        // rm -rf unlinks symlinks directly without following targets.
        if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
        continue;
      }
      if (st.isDirectory()) {
        if (options.scratch) return false;
        const dirMtime = options.initialDirMtimes?.get(full) ?? st.mtimeMs;
        if (dirMtime > newestMtimeMs) newestMtimeMs = dirMtime;
        if (!(await walk(full))) return false;
      } else if (st.isFile()) {
        if (options.scratch && !isAllowedTransformScratchFile(entry.name)) {
          return false;
        }
        const isIgnoredLock =
          entry.name === ".lock" &&
          (Boolean(options.scratch && current === rootDir) ||
            Boolean(options.initialDirMtimes?.has(current)));
        if (!isIgnoredLock) {
          if (st.mtimeMs > newestMtimeMs) newestMtimeMs = st.mtimeMs;
          if (st.nlink > 1) {
            const key = `${st.dev}:${st.ino}`;
            const prev = hardlinks.get(key);
            if (prev) prev.seen++;
            else
              hardlinks.set(key, { size: st.size, nlink: st.nlink, seen: 1 });
          } else {
            bytes += st.size;
          }
        }
      } else {
        return false;
      }
    }
    return true;
  }

  if (!(await walk(rootDir))) return { safe: false };
  for (const linkInfo of hardlinks.values()) {
    if (linkInfo.seen >= linkInfo.nlink) bytes += linkInfo.size;
  }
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
    if (
      isTemp &&
      !options.carCache &&
      !isOldEnough(unit.mtimeMs, ctx.now, tempCutoffMs)
    )
      continue;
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
  excludeDirs?: Set<string>,
): Promise<CandidateBucket[]> {
  const baseDir = join(ctx.root, kind);
  const buckets: CandidateBucket[] = [];

  for (const parent of await listSubdirs(baseDir, parentPattern, ctx)) {
    const parentDir = join(baseDir, parent);
    for (const group of await listSubdirs(parentDir, GROUP_KEY_RE, ctx)) {
      const workDir = join(parentDir, group);
      if (excludeDirs?.has(workDir)) continue;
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

type CatalogLegacyRecordRow = {
  sha256: string;
  bytes: number;
  isPublished: boolean;
};

type ParsedAdoptedSource = {
  kind: "publish-runs" | "publish";
  entry: string;
  group: string;
  dir: string;
  prepareDir?: string;
};

type CatalogAdoptionSnapshot = {
  adopted: NonNullable<CatalogLegacyAdoption["adopted"]>;
  parsed: ParsedAdoptedSource;
  legacyRecords: Map<string, CatalogLegacyRecordRow>;
  // The CAR that has the published records whose copies are gone.
  compactedCid?: string;
};

function isProtectedByLegacyConfig(
  counties: Config["counties"],
  target: Pick<AdoptedLegacyCheck, "kind" | "entry" | "group" | "fips">,
): boolean {
  for (const [name, c] of Object.entries(counties)) {
    if (isSharedInputCounty(c)) continue;
    const gKey = groupKey(c.dataGroup);
    if (target.kind === "publish") {
      if (name === target.entry && (!c.prepare || gKey === "mortgage"))
        return true;
    } else if (name === target.entry && gKey === target.group) {
      return true;
    }
    const resolved = resolveCounty(name, c);
    if (resolved.fips === target.fips && gKey === target.group) return true;
  }
  return false;
}

function isFlatZipName(name: string): boolean {
  return (
    name.endsWith(".zip") &&
    name.length > 4 &&
    basename(name) === name &&
    !name.includes("\\")
  );
}

function parseAdoptedSourceWorkDir(
  sourceWorkDir: string,
  sharedGroup: string,
  dataRoot: string,
  canonicalDataRoot: string,
): ParsedAdoptedSource | null {
  if (
    !sourceWorkDir ||
    sourceWorkDir.includes("\0") ||
    sourceWorkDir.includes("\\") ||
    sourceWorkDir.split("/").includes("..")
  ) {
    return null;
  }
  const candidate =
    !isAbsolute(sourceWorkDir) &&
    sourceWorkDir.startsWith(basename(dataRoot) + sep)
      ? resolve(dirname(dataRoot), sourceWorkDir)
      : resolve(sourceWorkDir);
  const rel = isWithinDir(dataRoot, candidate)
    ? relative(dataRoot, candidate)
    : isWithinDir(canonicalDataRoot, candidate)
      ? relative(canonicalDataRoot, candidate)
      : null;
  if (!rel) return null;

  const parts = rel.split(sep);
  if (
    parts.length === 3 &&
    parts[0] === "publish-runs" &&
    COUNTY_SLUG_RE.test(parts[1]) &&
    GROUP_KEY_RE.test(parts[2]) &&
    parts[2] === sharedGroup
  ) {
    return {
      kind: "publish-runs",
      entry: parts[1],
      group: parts[2],
      dir: join(dataRoot, "publish-runs", parts[1], parts[2]),
      prepareDir: join(dataRoot, "prepare", parts[1], parts[2]),
    };
  }
  if (
    parts.length === 2 &&
    parts[0] === "publish" &&
    COUNTY_SLUG_RE.test(parts[1]) &&
    sharedGroup === "mortgage"
  ) {
    return {
      kind: "publish",
      entry: parts[1],
      group: "mortgage",
      dir: join(dataRoot, "publish", parts[1]),
    };
  }
  return null;
}

async function readCatalogAdoption(
  sharedDir: string,
  group: string,
  dataRoot: string,
  canonicalDataRoot: string,
): Promise<CatalogAdoptionSnapshot | null> {
  const dbPath = join(sharedDir, "catalog.sqlite");
  if (!(await noSymlinkSegments(dataRoot, dbPath))) return null;
  const dbStat = await safeLstat(dbPath).catch(() => null);
  if (!dbStat || !dbStat.isFile() || dbStat.size === 0) return null;

  const walStat = await safeLstat(dbPath + "-wal").catch(() => null);
  if (walStat && !walStat.isFile()) return null;

  let db: DatabaseSync | undefined;
  try {
    const location = walStat
      ? dbPath
      : pathToFileURL(dbPath).href + "?immutable=1";
    db = new DatabaseSync(location, { readOnly: true, timeout: 5000 });
    const meta = db
      .prepare(
        `SELECT schema_version, legacy_adoption_json, last_json, op_json
         FROM meta WHERE id = 1`,
      )
      .get() as
      | {
          schema_version: number;
          legacy_adoption_json: string | null;
          last_json: string | null;
          op_json: string | null;
        }
      | undefined;
    if (
      !meta ||
      ![1, NEWEST_CAR_VERSION].includes(meta.schema_version) ||
      meta.op_json !== null ||
      !meta.legacy_adoption_json
    ) {
      return null;
    }

    const adoption = JSON.parse(
      meta.legacy_adoption_json,
    ) as CatalogLegacyAdoption;
    const a = adoption?.checked === true ? adoption.adopted : undefined;
    if (
      !a ||
      typeof a.sourceWorkDir !== "string" ||
      !Number.isSafeInteger(a.recordCount) ||
      a.recordCount < 0 ||
      !Number.isFinite(a.adoptedAt)
    ) {
      return null;
    }
    const parsed = parseAdoptedSourceWorkDir(
      a.sourceWorkDir,
      group,
      dataRoot,
      canonicalDataRoot,
    );
    if (!parsed) return null;

    const hasPrimary = Boolean(await safeLstat(parsed.dir).catch(() => null));
    const hasPrepare = Boolean(
      parsed.prepareDir &&
      (await safeLstat(parsed.prepareDir).catch(() => null)),
    );
    if (!hasPrimary && !hasPrepare) return null;

    const rows = db
      .prepare("SELECT name, sha256, bytes, is_published FROM legacy_records")
      .all() as {
      name: string;
      sha256: string;
      bytes: number;
      is_published: number;
    }[];
    const legacyRecords = new Map<string, CatalogLegacyRecordRow>();
    for (const row of rows) {
      if (
        typeof row.name !== "string" ||
        typeof row.sha256 !== "string" ||
        !Number.isSafeInteger(row.bytes) ||
        row.bytes <= 0
      ) {
        return null;
      }
      legacyRecords.set(row.name, {
        sha256: row.sha256,
        bytes: row.bytes,
        isPublished: row.is_published === 1,
      });
    }

    let compactedCid: string | undefined;
    if (meta.schema_version === NEWEST_CAR_VERSION)
      compactedCid = db.prepare("SELECT cid FROM newest_car").get()
        ?.cid as string;
    else if (
      db
        .prepare(
          "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'car_builds' LIMIT 1",
        )
        .get() &&
      db.prepare("SELECT 1 FROM car_builds WHERE compacted = 1 LIMIT 1").get()
    )
      compactedCid = JSON.parse(meta.last_json ?? "null")?.cid;

    return { adopted: a, parsed, legacyRecords, compactedCid };
  } catch {
    return null;
  } finally {
    try {
      db?.close();
    } catch {}
  }
}

async function verifyCatalogLegacyRecords(
  sharedDir: string,
  dataRoot: string,
  snap: CatalogAdoptionSnapshot,
  verifyHash: boolean,
): Promise<false | "zips" | "car"> {
  if (snap.legacyRecords.size < snap.adopted.recordCount) return false;
  let proof: "zips" | "car" = "zips";
  if (snap.legacyRecords.size === 0) return proof;

  const lvDir = join(sharedDir, "legacy-validated");
  const lvStat = await safeLstat(lvDir).catch(() => null);
  if (
    lvStat &&
    (!lvStat.isDirectory() || !(await noSymlinkSegments(dataRoot, lvDir)))
  ) {
    return false;
  }

  for (const [name, rec] of snap.legacyRecords) {
    if (!isFlatZipName(name)) return false;
    const filePath = join(lvDir, name);
    const st = lvStat ? await safeLstat(filePath).catch(() => null) : null;
    if (st) {
      if (!st.isFile() || st.size !== rec.bytes) return false;
      if (verifyHash) {
        const actual = await inspectArtifactFile(
          filePath,
          "legacy validated file",
        ).catch(() => null);
        if (!actual || actual.sha256 !== rec.sha256) return false;
      }
    } else if (rec.isPublished && snap.compactedCid) {
      proof = "car";
    } else {
      return false;
    }
  }
  return proof;
}

async function verifyCanonicalLegacyTarget(
  targetDir: string,
  dataRoot: string,
  canonicalDataRoot: string,
): Promise<boolean> {
  if (!(await noSymlinkSegments(dataRoot, targetDir))) return false;
  const st = await safeLstat(targetDir).catch(() => null);
  if (!st || !st.isDirectory()) return false;
  const realTarget = await realpath(targetDir).catch(() => null);
  return Boolean(
    realTarget &&
    realTarget !== canonicalDataRoot &&
    isWithinDir(canonicalDataRoot, realTarget),
  );
}

const readDirents = (dir: string) =>
  readdir(dir, { withFileTypes: true }).catch(() => null);

async function verifyAdoptedPublishRunsContents(
  legacyDir: string,
  snap: CatalogAdoptionSnapshot,
): Promise<boolean> {
  const validatedDir = join(legacyDir, "validated");
  const valStat = await safeLstat(validatedDir).catch(() => null);
  if (!valStat) return true;
  if (!valStat.isDirectory()) return false;
  const entries = await readDirents(validatedDir);
  if (!entries) return false;
  for (const entry of entries) {
    if (!entry.name.endsWith(".zip")) continue;
    const full = join(validatedDir, entry.name);
    const st = await safeLstat(full).catch(() => null);
    if (!st || !st.isFile()) return false;
    const rec = snap.legacyRecords.get(entry.name);
    if (!rec || st.size !== rec.bytes) return false;
  }
  return true;
}

async function verifyAdoptedMortgagePublishContents(
  legacyDir: string,
  snap: CatalogAdoptionSnapshot,
): Promise<boolean> {
  const statePath = join(legacyDir, "state.json");
  let progress: MortgageProgress = { loans: {} };
  const stateStat = await safeLstat(statePath).catch(() => null);
  if (stateStat) {
    if (!stateStat.isFile()) return false;
    try {
      const parsed = JSON.parse(await readFile(statePath, "utf8")) as unknown;
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed))
        return false;
      const loans = (parsed as MortgageProgress).loans;
      if (loans !== undefined && (typeof loans !== "object" || !loans))
        return false;
      progress = {
        ...(parsed as MortgageProgress),
        loans: loans ?? {},
      };
    } catch {
      return false;
    }
  }

  const loansDir = join(legacyDir, "loans");
  const loansStat = await safeLstat(loansDir).catch(() => null);
  if (!loansStat) return true;
  if (!loansStat.isDirectory()) return false;

  const entries = await readDirents(loansDir);
  if (!entries) return false;
  for (const entry of entries) {
    const keyDir = join(loansDir, entry.name);
    const keyStat = await safeLstat(keyDir).catch(() => null);
    if (!keyStat || !keyStat.isDirectory()) return false;
    const sLoan = progress.loans[entry.name];
    if (sLoan?.error) continue;
    if (
      progress.plan?.inputs &&
      sLoan?.input !== progress.plan.inputs[entry.name]
    ) {
      continue;
    }
    const zipPath = join(keyDir, "transformed.zip");
    const zipStat = await safeLstat(zipPath).catch(() => null);
    if (!zipStat) continue;
    if (!zipStat.isFile()) return false;
    if (zipStat.size === 0) continue;
    const rec = snap.legacyRecords.get(`${entry.name}.zip`);
    if (!rec || zipStat.size !== rec.bytes) return false;
  }
  return true;
}

async function dirHasAnyZip(dir: string): Promise<boolean | null> {
  const entries = await readDirents(dir);
  if (!entries) return null;
  for (const entry of entries) {
    const full = join(dir, entry.name);
    const st = await safeLstat(full).catch(() => null);
    if (!st || st.isSymbolicLink()) return null;
    if (st.isDirectory()) {
      const nested = await dirHasAnyZip(full);
      if (nested !== false) return nested;
    } else if (st.isFile()) {
      if (entry.name.endsWith(".zip")) return true;
    } else {
      return null;
    }
  }
  return false;
}

async function verifyAdoptedPrepareContents(
  prepareDir: string,
  snap: CatalogAdoptionSnapshot,
): Promise<boolean> {
  const topEntries = await readDirents(prepareDir);
  if (!topEntries) return false;

  for (const entry of topEntries) {
    const full = join(prepareDir, entry.name);
    const st = await safeLstat(full).catch(() => null);
    if (!st || st.isSymbolicLink()) return false;

    if (entry.name === ".workflows") continue;
    if (!st.isDirectory()) {
      if (entry.name.endsWith(".zip")) return false;
      continue;
    }

    // Run directory: only <run>/prepared/*.zip may contain ZIPs, and every one
    // must already be recorded in catalog.sqlite's legacy_records.
    const runEntries = await readDirents(full);
    if (!runEntries) return false;
    for (const runEntry of runEntries) {
      const subPath = join(full, runEntry.name);
      const subStat = await safeLstat(subPath).catch(() => null);
      if (!subStat || subStat.isSymbolicLink()) return false;

      if (runEntry.name === "prepared") {
        if (!subStat.isDirectory()) return false;
        const prepEntries = await readDirents(subPath);
        if (!prepEntries) return false;
        for (const prepEntry of prepEntries) {
          const zipPath = join(subPath, prepEntry.name);
          const zipStat = await safeLstat(zipPath).catch(() => null);
          if (!zipStat || !zipStat.isFile()) return false;
          if (!prepEntry.name.endsWith(".zip")) continue;
          if (!snap.legacyRecords.has(`${entry.name}-${prepEntry.name}`))
            return false;
        }
        continue;
      }

      if (subStat.isDirectory()) {
        if ((await dirHasAnyZip(subPath)) !== false) return false;
      } else if (subStat.isFile()) {
        if (runEntry.name.endsWith(".zip")) return false;
      } else {
        return false;
      }
    }
  }
  return true;
}

async function isPublishRunsBusy(runsDir: string): Promise<boolean> {
  const runsStat = await safeLstat(runsDir).catch(() => null);
  if (!runsStat) return false;
  if (!runsStat.isDirectory() || (await isLockedOrUnsafe(runsDir))) return true;
  const transformDir = join(runsDir, "transform");
  const tStat = await safeLstat(transformDir).catch(() => null);
  return Boolean(
    tStat && (!tStat.isDirectory() || (await isLockedOrUnsafe(transformDir))),
  );
}

async function inspectAdoptedTarget(
  targetDir: string,
  kind: AdoptedLegacyKind,
  snap: CatalogAdoptionSnapshot,
  cutoffMs: number,
  now: number,
  initialDirMtimes?: Map<string, number>,
): Promise<
  | { status: "ready"; bytes: number; newestMtimeMs: number }
  | { status: "young" }
  | { status: "unsafe" }
> {
  const contentsOk = await {
    "publish-runs": verifyAdoptedPublishRunsContents,
    publish: verifyAdoptedMortgagePublishContents,
    prepare: verifyAdoptedPrepareContents,
  }[kind](targetDir, snap);
  if (!contentsOk) return { status: "unsafe" };
  const tree = await inspectContainedTree(targetDir, {
    allowSymlinks: false,
    initialDirMtimes,
  });
  if (!tree.safe) return { status: "unsafe" };
  if (
    !isOldEnough(snap.adopted.adoptedAt, now, cutoffMs) ||
    !isOldEnough(tree.newestMtimeMs, now, cutoffMs)
  ) {
    return { status: "young" };
  }
  return {
    status: "ready",
    bytes: tree.bytes,
    newestMtimeMs: tree.newestMtimeMs,
  };
}

async function scanAdoptedLegacy(
  data: SweepCtx,
  counties: Config["counties"],
  adoptedLegacyHours: number,
): Promise<{ buckets: CandidateBucket[]; claimedPublishRuns: Set<string> }> {
  const sharedBase = join(data.root, "publish-shared");
  const cutoffMs = adoptedLegacyHours * MS_PER_HOUR;

  type AdoptionClaim = {
    fips: string;
    group: string;
    sharedDir: string;
    snap: CatalogAdoptionSnapshot;
  };
  const claims: AdoptionClaim[] = [];
  const claimCounts = new Map<string, number>();
  const bumpClaim = (dir: string) =>
    claimCounts.set(dir, (claimCounts.get(dir) ?? 0) + 1);

  for (const fips of await listSubdirs(sharedBase, FIPS_RE, data)) {
    const fipsDir = join(sharedBase, fips);
    for (const group of await listSubdirs(fipsDir, GROUP_KEY_RE, data)) {
      const sharedDir = join(fipsDir, group);
      if (await isLockedOrUnsafe(sharedDir)) {
        data.result.skipped++;
        continue;
      }
      const snap = await readCatalogAdoption(
        sharedDir,
        group,
        data.dataRoot,
        data.canonicalDataRoot,
      );
      if (!snap) continue;
      claims.push({ fips, group, sharedDir, snap });
      bumpClaim(snap.parsed.dir);
      if (snap.parsed.prepareDir) bumpClaim(snap.parsed.prepareDir);
    }
  }

  const buckets: CandidateBucket[] = [];
  const claimedPublishRuns = new Set<string>();

  for (const { fips, group, sharedDir, snap } of claims) {
    const { parsed, adopted } = snap;
    const bucketItems: DirDeleteUnit[] = [];
    let catalogVerified: false | "zips" | "car" | undefined;
    const checkCatalog = async () => {
      catalogVerified ??= await verifyCatalogLegacyRecords(
        sharedDir,
        data.dataRoot,
        snap,
        false,
      );
      return catalogVerified;
    };

    const consider = async (targetDir: string, kind: AdoptedLegacyKind) => {
      if ((claimCounts.get(targetDir) ?? 0) > 1) {
        data.result.skipped++;
        return;
      }
      if (!(await safeLstat(targetDir).catch(() => null))) return;
      data.result.scanned++;
      const check: AdoptedLegacyCheck = {
        kind,
        entry: parsed.entry,
        group: parsed.group,
        fips,
        sharedDir,
      };
      if (
        isProtectedByLegacyConfig(counties, check) ||
        !(await verifyCanonicalLegacyTarget(
          targetDir,
          data.dataRoot,
          data.canonicalDataRoot,
        )) ||
        (await isLockedOrUnsafe(targetDir)) ||
        (parsed.kind === "publish-runs" &&
          (await isPublishRunsBusy(parsed.dir))) ||
        !(await checkCatalog())
      ) {
        data.result.skipped++;
        return;
      }
      const inspected = await inspectAdoptedTarget(
        targetDir,
        kind,
        snap,
        cutoffMs,
        data.now,
      );
      if (inspected.status === "unsafe") {
        data.result.skipped++;
        return;
      }
      if (inspected.status === "young") return;
      if (kind === "publish-runs") claimedPublishRuns.add(targetDir);
      bucketItems.push({
        kind: "dir",
        path: targetDir,
        bytes: inspected.bytes,
        mtimeMs: Math.max(adopted.adoptedAt, inspected.newestMtimeMs),
        adoptedLegacy: check,
      });
    };

    await consider(parsed.dir, parsed.kind);
    if (parsed.prepareDir) await consider(parsed.prepareDir, "prepare");

    if (bucketItems.length) {
      buckets.push({
        category: "adopted-legacy",
        key: `adopted-legacy:${fips}:${group}`,
        lockDir: sharedDir,
        items: bucketItems,
      });
    }
  }

  return { buckets, claimedPublishRuns };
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
            if (
              isTransformAttemptActive(attempt) ||
              (await isLockedOrUnsafe(attemptDir))
            ) {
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

async function deleteAdoptedLegacyDir(
  ctx: SweepCtx,
  targetPath: string,
  check: AdoptedLegacyCheck,
): Promise<{ status: "deleted" | "missing" | "unsafe"; bytes: number }> {
  const adoptedLegacyHours = ctx.config.retention.adoptedLegacyHours;
  if (!ctx.loadCounties || adoptedLegacyHours === null) {
    return { status: "unsafe", bytes: 0 };
  }

  const initialStat = await safeLstat(targetPath);
  if (!initialStat) return { status: "missing", bytes: 0 };
  if (!initialStat.isDirectory()) return { status: "unsafe", bytes: 0 };

  const snap = await readCatalogAdoption(
    check.sharedDir,
    check.group,
    ctx.dataRoot,
    ctx.canonicalDataRoot,
  );
  if (!snap) return { status: "unsafe", bytes: 0 };

  const expectedDir =
    check.kind === "prepare" ? snap.parsed.prepareDir : snap.parsed.dir;
  if (
    expectedDir !== targetPath ||
    !(await verifyCanonicalLegacyTarget(
      targetPath,
      ctx.dataRoot,
      ctx.canonicalDataRoot,
    ))
  ) {
    return { status: "unsafe", bytes: 0 };
  }

  const initialDirMtimes = new Map<string, number>([
    [targetPath, initialStat.mtimeMs],
  ]);
  const lockDirs: string[] = [targetPath];
  const companionRunsDir =
    snap.parsed.kind === "publish-runs" ? snap.parsed.dir : null;
  if (companionRunsDir) {
    const runsStat = await safeLstat(companionRunsDir).catch(() => null);
    if (runsStat) {
      if (!runsStat.isDirectory()) return { status: "unsafe", bytes: 0 };
      if (companionRunsDir !== targetPath) lockDirs.push(companionRunsDir);
      const transformDir = join(companionRunsDir, "transform");
      const tStat = await safeLstat(transformDir).catch(() => null);
      if (tStat) {
        if (!tStat.isDirectory()) return { status: "unsafe", bytes: 0 };
        if (companionRunsDir === targetPath) {
          initialDirMtimes.set(transformDir, tStat.mtimeMs);
        }
        lockDirs.push(transformDir);
      }
    }
  }

  const releases: (() => Promise<void>)[] = [];
  try {
    for (const dir of lockDirs) {
      const acquired = await tryAcquireManagedLock(ctx.dataRoot, dir);
      if (acquired.status === "busy") return { status: "unsafe", bytes: 0 };
      if (acquired.status === "error") throw new Error(acquired.message);
      releases.push(acquired.release);
    }

    // Verify recovery by SHA-256 under locks before removing the legacy copy.
    const proof = await verifyCatalogLegacyRecords(
      check.sharedDir,
      ctx.dataRoot,
      snap,
      true,
    );
    if (!proof) return { status: "unsafe", bytes: 0 };
    const inspected = await inspectAdoptedTarget(
      targetPath,
      check.kind,
      snap,
      adoptedLegacyHours * MS_PER_HOUR,
      ctx.now,
      initialDirMtimes,
    );
    if (inspected.status !== "ready") return { status: "unsafe", bytes: 0 };

    // Some records are only here and in the CAR. It is read last, because that
    // can take long.
    if (
      proof === "car" &&
      !(await ctx.carIntact?.(check.sharedDir, snap.compactedCid!))
    ) {
      return { status: "unsafe", bytes: 0 };
    }

    // Re-check active config immediately before rm to minimize TOCTOU against a legacy rollback.
    const latestCounties = await ctx.loadCounties().catch(() => null);
    if (!latestCounties || isProtectedByLegacyConfig(latestCounties, check)) {
      return { status: "unsafe", bytes: 0 };
    }

    await removeTreeNow(targetPath);
    if (check.kind !== "publish") {
      await rmdir(dirname(targetPath)).catch(() => {});
    }
    return { status: "deleted", bytes: inspected.bytes };
  } finally {
    for (const release of releases.reverse()) {
      await release().catch(() => {});
    }
  }
}

async function deleteContainedDir(
  ctx: SweepCtx,
  unit: DirDeleteUnit,
): Promise<{ status: "deleted" | "missing" | "unsafe"; bytes: number }> {
  if (unit.adoptedLegacy) {
    return deleteAdoptedLegacyDir(ctx, unit.path, unit.adoptedLegacy);
  }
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
    if (isTransformAttemptActive(basename(unit.path)))
      return { status: "unsafe", bytes: 0 };
    const acquired = await tryAcquireManagedLock(ctx.root, unit.path);
    if (acquired.status === "busy") return { status: "unsafe", bytes: 0 };
    if (acquired.status === "error") throw new Error(acquired.message);
    releaseSelf = acquired.release;
  }

  try {
    const tree = await inspectContainedTree(unit.path, {
      scratch: unit.scratch,
      initialDirMtimes: new Map([[unit.path, initialStat.mtimeMs]]),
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
    await removeTreeNow(unit.path);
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
  loadCounties,
  carIntact,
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
  const canonicalDataRoot = await realpath(resolvedRoot);
  const ctx: SweepCtx = {
    root: installRoot,
    canonicalRoot: await realpath(installRoot),
    dataRoot: resolvedRoot,
    canonicalDataRoot,
    config,
    now,
    result: emptyResult(),
    loadCounties,
    carIntact,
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

  let claimedPublishRuns: Set<string> | undefined;
  const adoptedLegacyBuckets =
    loadCounties && config.retention.adoptedLegacyHours !== null
      ? await scan("adopted-legacy", async () => {
          const scanned = await scanAdoptedLegacy(
            data,
            await loadCounties(),
            config.retention.adoptedLegacyHours!,
          );
          claimedPublishRuns = scanned.claimedPublishRuns;
          return scanned.buckets;
        })
      : [];

  const buckets: CandidateBucket[] = [
    ...(await scan("publish-shared", () =>
      scanPublisherWorkspaces("publish-shared", FIPS_RE, data),
    )),
    ...(await scan("publish-runs", () =>
      scanPublisherWorkspaces(
        "publish-runs",
        COUNTY_SLUG_RE,
        data,
        claimedPublishRuns,
      ),
    )),
    ...adoptedLegacyBuckets,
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
