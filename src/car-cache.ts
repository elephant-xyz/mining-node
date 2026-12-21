import { randomUUID } from "node:crypto";
import {
  constants as fsConstants,
  createReadStream,
  createWriteStream,
} from "node:fs";
import {
  link,
  lstat,
  mkdir,
  open,
  readdir,
  readFile,
  rename,
  statfs,
  unlink,
} from "node:fs/promises";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { short, type Cli } from "./mortgage-publish.ts";

const SAFE_CID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
const MS_PER_DAY = 86_400_000;
const RETIRED_META_FILE = ".retired.json";
const DEFAULT_TIMEOUT_MS = 60 * 60_000;
const DEFAULT_MAX_BYTES = 512 * 1024 ** 3;
const DEFAULT_MIN_FREE_BYTES = 256 * 1024 * 1024;
const DISK_RECHECK_INTERVAL_BYTES = 16 * 1024 * 1024;

export const DEFAULT_IPFS_GATEWAY = "https://ipfs.io";

export type RequireBaselineOptions = {
  previousOutput?: string;
  timeoutMs?: number;
  maxBytes?: number;
  minFreeBytes?: number;
  fetch?: typeof fetch;
};

function assertSafeCid(cid: string): void {
  if (typeof cid !== "string" || !SAFE_CID.test(cid))
    throw new Error(`Invalid CAR CID: ${JSON.stringify(cid)}`);
}

function assertWorkDir(work: string): void {
  if (typeof work !== "string" || !work.trim())
    throw new Error("Invalid CAR cache work directory");
}

async function lstatOrNull(filePath: string) {
  return lstat(filePath).catch((e) => {
    if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw e;
  });
}

async function fsyncDir(dir: string): Promise<void> {
  const fh = await open(dir, "r");
  try {
    await fh.sync();
  } finally {
    await fh.close();
  }
}

async function ensureCarsDir(work: string): Promise<string> {
  assertWorkDir(work);
  const carsDir = join(work, "cars");
  const existing = await lstatOrNull(carsDir);
  if (existing) {
    if (existing.isSymbolicLink() || !existing.isDirectory())
      throw new Error(
        `CAR cache directory is not a regular directory: ${carsDir}`,
      );
    return carsDir;
  }
  await mkdir(carsDir, { recursive: true });
  return carsDir;
}

async function assertNotSymlinkOrNonRegular(
  filePath: string,
  label: string,
): Promise<void> {
  const st = await lstatOrNull(filePath);
  if (st && (st.isSymbolicLink() || !st.isFile()))
    throw new Error(`${label} is not a regular file: ${filePath}`);
}

async function copyRegularNoFollow(src: string, dst: string): Promise<void> {
  const fh = await open(
    src,
    fsConstants.O_RDONLY | fsConstants.O_NOFOLLOW | fsConstants.O_NONBLOCK,
  );
  try {
    const st = await fh.stat();
    if (!st.isFile() || st.size <= 0)
      throw new Error(`Candidate CAR must be a non-empty regular file: ${src}`);
    await pipeline(
      createReadStream(src, { fd: fh, autoClose: false }),
      createWriteStream(dst, { flags: "wx", flush: true }),
    );
  } finally {
    await fh.close();
  }
}

async function validateCar(
  carsDir: string,
  path: string,
  cid: string,
  cli: Cli,
) {
  const csv = join(carsDir, `.validate-${randomUUID()}.csv`);
  try {
    const res = await cli([
      "validate",
      path,
      "--expected-root",
      cid,
      "--output-csv",
      csv,
    ]);
    const report = res.report as { valid?: boolean; root?: string };
    return {
      ok: res.ok && report?.valid === true && report.root === cid,
      report,
    };
  } finally {
    await unlink(csv).catch(() => {});
  }
}

class InvalidCar extends Error {}

async function commitValidatedCar(
  carsDir: string,
  stagedPath: string,
  destPath: string,
  cid: string,
  cli: Cli,
): Promise<void> {
  const res = await validateCar(carsDir, stagedPath, cid, cli);
  if (!res.ok)
    throw new InvalidCar(
      `CAR validation failed for ${cid}: ${short(res.report)}`,
    );
  await assertNotSymlinkOrNonRegular(destPath, "Cached CAR");
  await rename(stagedPath, destPath);
  await fsyncDir(carsDir);
  await clearRetirement(carsDir, cid);
}

export async function cacheCandidate(
  work: string,
  car: string,
  cid: string,
  cli: Cli,
): Promise<void> {
  assertWorkDir(work);
  assertSafeCid(cid);
  const srcStat = await lstat(car);
  if (srcStat.isSymbolicLink() || !srcStat.isFile() || srcStat.size <= 0)
    throw new Error(`Candidate CAR must be a non-empty regular file: ${car}`);

  const carsDir = await ensureCarsDir(work);
  const destPath = join(carsDir, `${cid}.car`);
  await assertNotSymlinkOrNonRegular(destPath, "Cached CAR");

  const stagePath = join(carsDir, `.tmp-${randomUUID()}.car`);
  try {
    try {
      await link(car, stagePath);
    } catch (e) {
      if ((e as NodeJS.ErrnoException).code !== "EXDEV") throw e;
      await copyRegularNoFollow(car, stagePath);
    }
    const stagedStat = await lstat(stagePath);
    if (
      stagedStat.isSymbolicLink() ||
      !stagedStat.isFile() ||
      stagedStat.size <= 0
    ) {
      throw new Error(
        `Staged CAR must be a non-empty regular file: ${stagePath}`,
      );
    }
    await commitValidatedCar(carsDir, stagePath, destPath, cid, cli);
  } finally {
    await unlink(stagePath).catch(() => {});
  }
}

function buildGatewayUrl(gateway: string, cid: string): URL {
  let url: URL;
  try {
    url = new URL(gateway);
  } catch {
    throw new Error(`Invalid IPFS gateway URL: ${gateway}`);
  }
  if (url.protocol !== "http:" && url.protocol !== "https:")
    throw new Error(`Unsupported IPFS gateway protocol: ${url.protocol}`);
  if (url.search || url.hash)
    throw new Error(
      `IPFS gateway URL must not include query or hash: ${gateway}`,
    );
  url.pathname = `${url.pathname.replace(/\/+$/, "")}/ipfs/${encodeURIComponent(cid)}`;
  url.searchParams.set("format", "car");
  return url;
}

function parseContentLength(raw: string | null): number | null {
  if (raw === null) return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  if (!/^\d+$/.test(trimmed))
    throw new Error(`Invalid Content-Length header: ${raw}`);
  const len = Number(trimmed);
  if (!Number.isSafeInteger(len))
    throw new Error(`Content-Length out of range: ${raw}`);
  return len;
}

async function availableDiskBytes(dir: string): Promise<bigint> {
  const st = await statfs(dir, { bigint: true });
  return st.bavail * st.bsize;
}

async function downloadCarFromGateway(
  carsDir: string,
  cid: string,
  gateway: string,
  tempPath: string,
  options?: RequireBaselineOptions,
): Promise<void> {
  const timeoutMs = options?.timeoutMs ?? DEFAULT_TIMEOUT_MS;
  const maxBytes = options?.maxBytes ?? DEFAULT_MAX_BYTES;
  const minFreeBytes = options?.minFreeBytes ?? DEFAULT_MIN_FREE_BYTES;
  const send = options?.fetch ?? fetch;

  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0)
    throw new Error(`Invalid timeoutMs: ${timeoutMs}`);
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0)
    throw new Error(`Invalid maxBytes: ${maxBytes}`);
  if (!Number.isSafeInteger(minFreeBytes) || minFreeBytes < 0)
    throw new Error(`Invalid minFreeBytes: ${minFreeBytes}`);

  const url = buildGatewayUrl(gateway, cid);
  const minFreeBig = BigInt(minFreeBytes);
  const initialFree = await availableDiskBytes(carsDir);
  if (initialFree < minFreeBig) {
    throw new Error(
      `Insufficient disk space for CAR download (${initialFree} bytes available, require at least ${minFreeBig})`,
    );
  }

  const controller = new AbortController();
  const timer = setTimeout(() => {
    controller.abort(
      new Error(`Timed out downloading CAR ${cid} after ${timeoutMs}ms`),
    );
  }, timeoutMs);
  timer.unref();

  let body: ReadableStream<Uint8Array> | null = null;
  try {
    const res = await send(url.toString(), {
      method: "GET",
      headers: { accept: "application/vnd.ipld.car" },
      signal: controller.signal,
    });
    body = res.body;
    if (res.status !== 200)
      throw new Error(
        `IPFS gateway GET ${url.pathname} failed: HTTP ${res.status}`,
      );
    if (!body) throw new Error(`IPFS gateway returned empty body for ${cid}`);

    const declaredLength = parseContentLength(
      res.headers.get("content-length"),
    );
    if (declaredLength !== null) {
      if (declaredLength === 0)
        throw new Error(`IPFS gateway returned empty CAR for ${cid}`);
      if (declaredLength > maxBytes) {
        throw new Error(
          `CAR ${cid} exceeds max size limit (${declaredLength} > ${maxBytes} bytes)`,
        );
      }
      if (initialFree - BigInt(declaredLength) < minFreeBig) {
        throw new Error(
          `Insufficient disk space for CAR ${cid} (${declaredLength} bytes needed, ${initialFree} available)`,
        );
      }
    }

    let written = 0;
    let nextDiskCheck = DISK_RECHECK_INTERVAL_BYTES;
    const source = body;
    body = null;
    await pipeline(
      async function* () {
        for await (const chunk of source) {
          written += chunk.byteLength;
          if (written > maxBytes) {
            throw new Error(
              `CAR ${cid} exceeds max size limit (>${maxBytes} bytes)`,
            );
          }
          if (initialFree - BigInt(written) < minFreeBig) {
            throw new Error(
              `Insufficient disk space while downloading CAR ${cid}`,
            );
          }
          if (written >= nextDiskCheck) {
            const freeNow = await availableDiskBytes(carsDir);
            if (freeNow < minFreeBig) {
              throw new Error(
                `Insufficient disk space while downloading CAR ${cid}`,
              );
            }
            nextDiskCheck = written + DISK_RECHECK_INTERVAL_BYTES;
          }
          yield chunk;
        }
      },
      createWriteStream(tempPath, { flags: "wx", flush: true }),
      { signal: controller.signal },
    );

    if (written === 0)
      throw new Error(`IPFS gateway returned empty CAR for ${cid}`);
    if (declaredLength !== null && written !== declaredLength) {
      throw new Error(
        `Truncated CAR download for ${cid}: expected ${declaredLength} bytes, got ${written}`,
      );
    }
  } catch (e) {
    if (
      controller.signal.aborted &&
      controller.signal.reason instanceof Error
    ) {
      throw controller.signal.reason;
    }
    controller.abort();
    throw e;
  } finally {
    clearTimeout(timer);
    if (body) await body.cancel().catch(() => {});
  }
}

export async function requireBaseline(
  work: string,
  cid: string,
  cli: Cli,
  gateway = DEFAULT_IPFS_GATEWAY,
  options?: RequireBaselineOptions,
): Promise<string> {
  assertWorkDir(work);
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const destPath = join(carsDir, `${cid}.car`);
  const existing = await lstatOrNull(destPath);
  if (existing) {
    if (existing.isSymbolicLink() || !existing.isFile())
      throw new Error(`Cached CAR is not a regular file: ${destPath}`);
    if (existing.size > 0) {
      const checked = await validateCar(carsDir, destPath, cid, cli);
      if (checked.ok) {
        await clearRetirement(carsDir, cid);
        return destPath;
      }
    }
  }

  // Upgrade from a pre-cache node. The last output may be an unrelated
  // dry run, so only adopt it after checking the entire CAR against Atlas.
  if (!existing && options?.previousOutput) {
    const file = await lstatOrNull(options.previousOutput);
    if (file?.isFile() && file.size > 0) {
      try {
        await cacheCandidate(work, options.previousOutput, cid, cli);
        return destPath;
      } catch (error) {
        if (!(error instanceof InvalidCar)) throw error;
      }
    }
  }

  const tempPath = join(carsDir, `.download-${randomUUID()}.car`);
  try {
    await downloadCarFromGateway(carsDir, cid, gateway, tempPath, options);
    await commitValidatedCar(carsDir, tempPath, destPath, cid, cli);
    return destPath;
  } finally {
    await unlink(tempPath).catch(() => {});
  }
}

type RetirementMeta = {
  exists: boolean;
  retiredAt: Map<string, number>;
};

async function readRetirementMeta(carsDir: string): Promise<RetirementMeta> {
  const metaPath = join(carsDir, RETIRED_META_FILE);
  const st = await lstatOrNull(metaPath);
  if (!st) return { exists: false, retiredAt: new Map() };
  if (st.isSymbolicLink() || !st.isFile())
    throw new Error(
      `CAR retirement metadata is not a regular file: ${metaPath}`,
    );
  let parsed: unknown;
  try {
    parsed = JSON.parse(await readFile(metaPath, "utf8"));
  } catch (e) {
    throw new Error(
      `Corrupt CAR retirement metadata at ${metaPath}: ${String(e)}`,
    );
  }
  if (
    !parsed ||
    typeof parsed !== "object" ||
    (parsed as { version?: unknown }).version !== 1 ||
    typeof (parsed as { retiredAt?: unknown }).retiredAt !== "object" ||
    (parsed as { retiredAt?: unknown }).retiredAt === null ||
    Array.isArray((parsed as { retiredAt?: unknown }).retiredAt)
  ) {
    throw new Error(`Invalid CAR retirement metadata format at ${metaPath}`);
  }
  const raw = (parsed as { retiredAt: Record<string, unknown> }).retiredAt;
  const retiredAt = new Map<string, number>();
  for (const [cid, ts] of Object.entries(raw)) {
    if (
      !SAFE_CID.test(cid) ||
      typeof ts !== "number" ||
      !Number.isFinite(ts) ||
      ts < 0
    ) {
      throw new Error(`Invalid CAR retirement entry in ${metaPath}`);
    }
    retiredAt.set(cid, ts);
  }
  return { exists: true, retiredAt };
}

async function writeRetirementMeta(
  carsDir: string,
  existed: boolean,
  retiredAt: ReadonlyMap<string, number>,
): Promise<boolean> {
  const metaPath = join(carsDir, RETIRED_META_FILE);
  await assertNotSymlinkOrNonRegular(metaPath, "CAR retirement metadata");
  if (!retiredAt.size) {
    if (!existed) return false;
    await unlink(metaPath).catch((e) => {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    });
    await fsyncDir(carsDir);
    return true;
  }
  const ordered = Object.fromEntries(
    [...retiredAt.entries()].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
  );
  const payload =
    JSON.stringify({ version: 1, retiredAt: ordered }, null, 2) + "\n";
  const tmpPath = join(carsDir, `.retired-${randomUUID()}.tmp`);
  try {
    const fh = await open(tmpPath, "wx");
    try {
      await fh.writeFile(payload, "utf8");
      await fh.sync();
    } finally {
      await fh.close();
    }
    await assertNotSymlinkOrNonRegular(metaPath, "CAR retirement metadata");
    await rename(tmpPath, metaPath);
    await fsyncDir(carsDir);
    return true;
  } finally {
    await unlink(tmpPath).catch(() => {});
  }
}

async function clearRetirement(carsDir: string, cid: string): Promise<void> {
  const meta = await readRetirementMeta(carsDir);
  if (!meta.exists || !meta.retiredAt.has(cid)) return;
  meta.retiredAt.delete(cid);
  await writeRetirementMeta(carsDir, meta.exists, meta.retiredAt);
}

function sameRetirementMap(
  a: ReadonlyMap<string, number>,
  b: ReadonlyMap<string, number>,
): boolean {
  if (a.size !== b.size) return false;
  for (const [k, v] of a) if (b.get(k) !== v) return false;
  return true;
}

export async function pruneCars(
  work: string,
  keep: ReadonlySet<string>,
  retentionDays: number,
  now: number,
  beforeDelete?: () => Promise<void>,
): Promise<void> {
  assertWorkDir(work);
  for (const cid of keep) assertSafeCid(cid);
  if (!Number.isFinite(retentionDays) || retentionDays < 0)
    throw new Error(`Invalid retentionDays: ${retentionDays}`);
  if (!Number.isFinite(now) || now < 0)
    throw new Error(`Invalid now timestamp: ${now}`);

  const carsDir = join(work, "cars");
  const dirStat = await lstatOrNull(carsDir);
  if (!dirStat) return;
  if (dirStat.isSymbolicLink() || !dirStat.isDirectory())
    throw new Error(
      `CAR cache directory is not a regular directory: ${carsDir}`,
    );

  const meta = await readRetirementMeta(carsDir);
  const retentionMs = retentionDays * MS_PER_DAY;
  const entries = await readdir(carsDir);
  const nextRetiredAt = new Map<string, number>();
  const toDelete: string[] = [];

  for (const name of entries) {
    if (!name.endsWith(".car")) continue;
    const cid = name.slice(0, -4);
    if (!SAFE_CID.test(cid)) continue;

    const filePath = join(carsDir, name);
    const st = await lstatOrNull(filePath);
    if (!st || st.isSymbolicLink() || !st.isFile()) continue;

    if (keep.has(cid)) continue;

    const retiredAt = meta.retiredAt.get(cid) ?? now;
    if (now - retiredAt >= retentionMs) {
      toDelete.push(filePath);
    } else {
      nextRetiredAt.set(cid, retiredAt);
    }
  }

  if (toDelete.length) await beforeDelete?.();
  let deletedAny = false;
  for (const filePath of toDelete) {
    const st = await lstatOrNull(filePath);
    if (!st || st.isSymbolicLink() || !st.isFile()) continue;
    await unlink(filePath).catch((e) => {
      if ((e as NodeJS.ErrnoException).code !== "ENOENT") throw e;
    });
    deletedAny = true;
  }

  let metaSynced = false;
  if (!sameRetirementMap(meta.retiredAt, nextRetiredAt)) {
    metaSynced = await writeRetirementMeta(carsDir, meta.exists, nextRetiredAt);
  }
  if (deletedAny && !metaSynced) {
    await fsyncDir(carsDir);
  }
}
