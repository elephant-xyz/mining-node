// Durable content-addressed CAR cache under <work>/cars/<cid>.car.
// All exported operations must run under the caller's publisher lock.
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import {
  link,
  lstat,
  mkdir,
  open,
  readdir,
  rename,
  unlink,
} from "node:fs/promises";
import { dirname, join } from "node:path";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { zstdCompress } from "node:zlib";
import { carFormatError } from "./cli-serve.ts";
import { completeCar, NotACar } from "./complete-car.ts";
import { fsyncDir } from "./artifact-store.ts";
import {
  cachedCid,
  DamagedCar,
  freeDiskBytes,
  isCompressed,
  NoRoom,
  PACK_MIN_FREE_BYTES,
  packedCars,
  readPacked,
} from "./pack-car.ts";
import {
  NoSpace,
  throwIfNoSpace,
  readJson,
  short,
  withoutSources,
  writeJson,
  type Cli,
} from "./mortgage-publish.ts";

const SAFE_CID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
const MS_PER_DAY = 86_400_000;
const RETIRED_META_FILE = ".retired.json";
const DEFAULT_TIMEOUT_MS = 60 * 60_000;
const DEFAULT_MAX_BYTES = 512 * 1024 ** 3;
const DEFAULT_MIN_FREE_BYTES = 256 * 1024 * 1024;
const DISK_RECHECK_BYTES = 16 * 1024 * 1024;
// A download that was cut off, for the next attempt, unless none came in a week.
const PARTIAL_RE = /^\.partial-.+\.car$/;
const PARTIAL_MAX_AGE_MS = 7 * MS_PER_DAY;

// Atlas CARs are pinned on Filebase, whose public gateway serves them as CARs.
// ipfs.io often answers scripts with 429 or 5xx, so it is only the fallback.
export const DEFAULT_IPFS_GATEWAYS = [
  "https://ipfs.filebase.io",
  "https://ipfs.io",
] as const;

export type RequireBaselineOptions = {
  previousOutput?: string;
  timeoutMs?: number;
  maxBytes?: number;
  minFreeBytes?: number;
  /** The pause when a gateway asks for fewer requests. */
  waitMs?: number;
  fetch?: typeof fetch;
};

function assertSafeCid(cid: string): void {
  if (typeof cid !== "string" || !SAFE_CID.test(cid))
    throw new Error(`Invalid CAR CID: ${JSON.stringify(cid)}`);
}

const ignoreEnoent = (e: unknown) => {
  if ((e as NodeJS.ErrnoException).code === "ENOENT") return null;
  throw e;
};

export const lstatOrNull = (filePath: string) =>
  lstat(filePath).catch(ignoreEnoent);

async function ensureCarsDir(work: string): Promise<string> {
  const carsDir = join(work, "cars");
  await mkdir(carsDir, { recursive: true });
  if (!(await lstat(carsDir)).isDirectory())
    throw new Error(
      `CAR cache directory is not a regular directory: ${carsDir}`,
    );
  return carsDir;
}

async function assertRegularOrMissing(
  filePath: string,
  label: string,
): Promise<void> {
  const st = await lstatOrNull(filePath);
  if (st && !st.isFile())
    throw new Error(`${label} is not a regular file: ${filePath}`);
}

async function validateCar(
  carsDir: string,
  path: string,
  cid: string | undefined,
  cli: Cli,
) {
  const csv = join(carsDir, `.validate-${randomUUID()}.csv`);
  try {
    const res = await cli([
      "validate",
      path,
      ...(cid ? ["--expected-root", cid] : []),
      "--output-csv",
      csv,
    ]);
    throwIfNoSpace(res.report);
    const report = res.report as {
      error?: string;
      valid?: boolean;
      root?: string;
      errors?: { lexicon?: number };
      error_count?: number;
      data_groups?: number;
    };
    if (report?.root && typeof report.data_groups === "number")
      recordCounts.set(report.root, report.data_groups);
    // The CLI includes unavailable schemas in lexicon findings. Fetching
    // the same intact root again cannot fix a schema-only failure.
    if (
      (!cid || report?.root === cid) &&
      report?.error_count &&
      report.error_count === report.errors?.lexicon
    )
      throw Error(
        `CAR lexicon validation failed for ${cid ?? path}: ${short(report)}`,
      );
    return {
      ok: res.ok && report?.valid === true && (!cid || report.root === cid),
      report,
    };
  } finally {
    await unlink(csv).catch(() => {});
  }
}

class InvalidCar extends Error {}

// A root always has the same records, so one check of any copy counts them.
const recordCounts = new Map<string, number>();

/** How many records a CAR has that was checked here before. */
export function recordsIn(cid: string): number {
  const records = recordCounts.get(cid);
  if (records === undefined)
    throw new Error(`CAR ${cid} has not been checked yet`);
  return records;
}

async function commitValidatedCar(
  carsDir: string,
  stagedPath: string,
  destPath: string,
  cid: string,
  cli: Cli | "validated-build",
): Promise<void> {
  // Only the current build has just been validated, with the hash report
  // checked against the same root under this lock.
  if (cli !== "validated-build") {
    const res = await validateCar(carsDir, stagedPath, cid, cli);
    if (!res.ok)
      throw new InvalidCar(
        `CAR validation failed for ${cid}: ${short(res.report)}`,
      );
  }
  await assertRegularOrMissing(destPath, "Cached CAR");
  // The ZIPs in it are deleted later. The CLI does not flush its output.
  const file = await open(stagedPath);
  try {
    await file.sync();
  } finally {
    await file.close();
  }
  await rename(stagedPath, destPath);
  await fsyncDir(carsDir);
  await fsyncDir(dirname(carsDir));
}

// Older builds can have their only copy under out/. The last build in
// status need not describe that file (dry runs and interrupted builds).
export async function protectOutput(
  work: string,
  output: string,
  keep: ReadonlySet<string>,
  cli: Cli,
) {
  if (!keep.size) return;
  const file = await lstatOrNull(output);
  if (!file?.isFile() || !file.size) return;
  const cars = await ensureCarsDir(work);
  for (const cid of keep) {
    assertSafeCid(cid);
    const cached = await lstatOrNull(join(cars, cid + ".car"));
    if (cached?.dev === file.dev && cached.ino === file.ino) return;
  }
  const { ok, report } = await validateCar(cars, output, undefined, cli);
  // A torn write is disposable. Ambiguous or schema-only failures must retry.
  if (carFormatError(report?.error)) return;
  if (
    report?.valid === false &&
    report.error_count &&
    report.errors?.lexicon === 0
  )
    return;
  if (!ok || !report.root)
    throw Error("Cannot verify previous CAR before replacing out");
  if (keep.has(report.root))
    await cacheCandidate(work, output, report.root, "validated-build");
}

// A dry run or an interrupted build can leave an unrelated CAR in out/.
export async function discardFailedBuild(
  work: string,
  output: string,
  cid: string,
  verify: () => Promise<void>,
) {
  assertSafeCid(cid);
  const cached = join(await ensureCarsDir(work), cid + ".car");
  const car = await lstatOrNull(cached);
  const out = await lstatOrNull(output);
  if (
    !car?.isFile() ||
    !out?.isFile() ||
    car.dev !== out.dev ||
    car.ino !== out.ino
  )
    return;
  await verify();
  await unlink(output);
  await unlink(cached);
}

export async function cacheCandidate(
  work: string,
  car: string,
  cid: string,
  cli: Cli | "validated-build",
): Promise<void> {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const destPath = join(carsDir, `${cid}.car`);
  const stagePath = join(carsDir, `.tmp-${randomUUID()}.car`);
  try {
    await link(car, stagePath);
    const st = await lstat(stagePath);
    if (!st.isFile() || st.size <= 0)
      throw new Error(`Candidate CAR must be a non-empty regular file: ${car}`);
    await commitValidatedCar(carsDir, stagePath, destPath, cid, cli);
  } finally {
    await unlink(stagePath).catch(() => {});
  }
}

function gatewayUrl(gateway: string, cid: string): URL {
  const url = new URL(`ipfs/${cid}?format=car`, gateway.replace(/\/*$/, "/"));
  if (!/^https?:$/.test(url.protocol))
    throw new Error(`Unsupported IPFS gateway protocol: ${url.protocol}`);
  return url;
}

/** The size of a compressed copy, judged by a few samples. */
async function packedSize(path: string, size: number): Promise<number> {
  const file = await open(path);
  try {
    let read = 0;
    let packed = 0;
    for (let i = 0; i < 8; i++) {
      const sample = Buffer.alloc(Math.min(1024 * 1024, size));
      const at = Math.floor(((size - sample.length) * i) / 7);
      const { bytesRead } = await file.read(sample, 0, sample.length, at);
      read += bytesRead;
      packed += (await promisify(zstdCompress)(sample.subarray(0, bytesRead)))
        .length;
    }
    return (packed / read) * size;
  } finally {
    await file.close();
  }
}

/** Returns the hash of the CAR that the copy was checked against. */
async function runPack(car: string, to: string, signal?: AbortSignal) {
  const child = fork(
    fileURLToPath(new URL("./pack-car.ts", import.meta.url)),
    ["pack", car, to],
    { signal, stdio: ["ignore", "ignore", "pipe", "ipc"] },
  );
  let sha256: string | undefined;
  let stderr = "";
  await new Promise<void>((resolve, reject) => {
    // Once it runs, wait for its end: until then it can still write.
    child.on("error", (error) => {
      stderr += String(error);
      if (!child.pid) reject(error);
    });
    child.on("close", () => resolve());
    child.on("message", (message) => (sha256 = String(message)));
    child.stderr?.on("data", (chunk) => (stderr += chunk));
  });
  if (!sha256) throw new Error(`Packing ${car} failed: ${stderr}`);
  return sha256;
}

/**
 * Replaces a cached CAR by a compressed copy, once that copy is on the disk and
 * has given the same bytes back. `localBaseline` unpacks it when a build needs
 * it. A CAR that would stay almost as large, like the PDFs of mortgages, or
 * whose copy has no room is left as it is, and so is a damaged one.
 */
export async function packCar(
  work: string,
  cid: string,
  output: string,
  cli: Cli,
  signal?: AbortSignal,
) {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const car = join(carsDir, cid + ".car");
  const file = await lstatOrNull(car);
  if (!file?.isFile() || !file.size) return;
  if (await isCompressed(car)) {
    // The CLI wrote it. A build of the same records can have left its base.
    const older = await packedOf(carsDir, cid);
    if (!older.length || !(await validateCar(carsDir, car, cid, cli)).ok)
      return;
    // After this attempt a build may be using the older one.
    signal?.throwIfAborted();
    for (const { path } of older) await unlink(path);
    return;
  }
  const needed = await packedSize(car, file.size);
  if (
    needed > file.size * 0.8 ||
    (await freeDiskBytes(carsDir)) < needed * 1.2 + PACK_MIN_FREE_BYTES ||
    !(await validateCar(carsDir, car, cid, cli)).ok
  )
    return;
  const stagePath = join(carsDir, `.tmp-${randomUUID()}.car.zst`);
  try {
    const sha256 = await runPack(car, stagePath, signal);
    // After this attempt a build may be using the original.
    signal?.throwIfAborted();
    const older = await packedOf(carsDir, cid);
    const packed = join(carsDir, `${cid}.${sha256}.car.zst`);
    await rename(stagePath, packed);
    await fsyncDir(carsDir);
    for (const { path } of older) if (path !== packed) await unlink(path);
  } finally {
    await unlink(stagePath).catch(() => {});
  }
  const out = await lstatOrNull(output);
  if (out?.dev === file.dev && out.ino === file.ino) await unlink(output);
  await unlink(car);
}

/**
 * Replaces a cached CAR by one with the same records and root, but without the
 * source archives of `year`. The space comes back when the old file is gone,
 * which can also have a name under out/. Without `replacing` it only tries: the
 * new file is made and checked, and then deleted. Returns false if the CAR is
 * not there.
 */
export async function dropSources(
  work: string,
  cid: string,
  output: string,
  cli: Cli,
  o: {
    identity: string[];
    field: string;
    year: string;
    /** The last look before the old file goes. From then on the year can lack them. */
    replacing?: () => Promise<void>;
  },
): Promise<boolean> {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const car = join(carsDir, cid + ".car");
  const file = await lstatOrNull(car);
  if (!file?.isFile() || !file.size) return false;
  const id = randomUUID();
  const stagePath = join(carsDir, `.tmp-${id}.car`);
  const csv = join(carsDir, `.validate-${id}.csv`);
  try {
    const { ok, report } = await cli([
      "hash",
      ...o.identity.flatMap((field) => ["--identity-field", field]),
      "--base-car",
      car,
      "--base-cid",
      cid,
      "--by-year",
      o.field,
      "--drop-sources",
      o.year,
      "--no-output-zip",
      "--output-csv",
      csv,
      "--output-car",
      stagePath,
    ]);
    const root = (report as { car?: { root?: string } } | null)?.car?.root;
    if (!ok || root !== cid)
      throw new Error(
        `Dropping the sources of ${o.year} from ${cid} failed: ${short(report)}`,
      );
    const checked = await validateCar(
      carsDir,
      stagePath,
      cid,
      withoutSources(cli, o.field, [o.year]),
    );
    if (!checked.ok)
      throw new InvalidCar(
        `CAR validation failed for ${cid} without ${o.year}: ${short(checked.report)}`,
      );
    if (!o.replacing) return true;
    await o.replacing();
    await commitValidatedCar(carsDir, stagePath, car, cid, "validated-build");
  } finally {
    await unlink(stagePath).catch(() => {});
    await unlink(csv).catch(() => {});
  }
  const out = await lstatOrNull(output);
  if (out?.dev === file.dev && out.ino === file.ino) await unlink(output);
  return true;
}

const packedOf = async (carsDir: string, cid: string) =>
  (await packedCars(carsDir)).filter((packed) => packed.cid === cid);

/**
 * The packed copy of a CAR that is only here packed, if it is complete. The CLI
 * reads it: here each of its thousands of frames would wait for the node's other
 * work. A CLI that cannot read packed CARs finds none complete.
 */
export async function packedBaseline(work: string, cid: string, cli: Cli) {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  if (await lstatOrNull(join(carsDir, cid + ".car"))) return null;
  return intactCopy(carsDir, cid, cli);
}

async function intactCopy(carsDir: string, cid: string, cli: Cli) {
  for (const { path } of await packedOf(carsDir, cid)) {
    // The CLI checks a root only in a file with this ending.
    const car = join(carsDir, `.tmp-${randomUUID()}.car`);
    try {
      await link(path, car);
      if ((await validateCar(carsDir, car, cid, cli)).ok) return path;
    } finally {
      await unlink(car).catch(() => {});
    }
  }
  return null;
}

// The CARs that were damaged when they were last read, with the files as they
// were then. A CAR can have 100 GB, too much to read it every hour in vain.
const notIntact = new Map<string, string>();

/** Whether a CAR is here, packed or not, and complete. It changes nothing. */
export async function cachedCarIntact(work: string, cid: string, cli: Cli) {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const car = join(carsDir, cid + ".car");
  const files = (await readdir(carsDir)).filter(
    (name) => cachedCid(name) === cid,
  );
  if (!files.length) return false;
  const seen = JSON.stringify(
    await Promise.all(
      files.sort().map(async (name) => {
        const { ino, size, mtimeMs } = await lstat(join(carsDir, name));
        return [name, ino, size, mtimeMs];
      }),
    ),
  );
  if (notIntact.get(car) === seen) return false;
  if (
    ((await lstatOrNull(car))?.isFile() &&
      (await validateCar(carsDir, car, cid, cli)).ok) ||
    (await intactCopy(carsDir, cid, cli))
  )
    return true;
  notIntact.set(car, seen);
  return false;
}

async function unpackCar(
  carsDir: string,
  cid: string,
  cli: Cli,
  minFreeBytes = DEFAULT_MIN_FREE_BYTES,
) {
  const car = join(carsDir, cid + ".car");
  for (const packed of await packedOf(carsDir, cid)) {
    const tempPath = join(carsDir, `.tmp-${randomUUID()}.car`);
    try {
      await readPacked(packed, { path: tempPath, minFreeBytes });
      await commitValidatedCar(carsDir, tempPath, car, cid, cli);
    } catch (error) {
      if (error instanceof DamagedCar || error instanceof InvalidCar) continue;
      // Other work can fill the disk between two looks at it.
      if (
        error instanceof NoRoom ||
        (error as NodeJS.ErrnoException).code === "ENOSPC"
      )
        throw new NoSpace(
          await freeDiskBytes(carsDir),
          undefined,
          `Cannot unpack CAR ${cid}`,
        );
      throw error;
    } finally {
      await unlink(tempPath).catch(() => {});
    }
    await unlink(packed.path);
    return car;
  }
  return null;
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
  const url = gatewayUrl(gateway, cid);

  const free = await freeDiskBytes(carsDir);
  if (free < minFreeBytes)
    throw new Error(`Insufficient disk space for CAR download (${cid})`);

  const signal = AbortSignal.timeout(timeoutMs);
  const res = await send(url, { signal });
  if (res.status !== 200) {
    await res.body?.cancel().catch(() => {});
    throw new Error(
      `IPFS gateway GET ${url.pathname} failed: HTTP ${res.status}`,
    );
  }
  if (!res.body) throw new Error(`IPFS gateway returned empty body for ${cid}`);
  if (Number(res.headers.get("content-length")) > maxBytes) {
    await res.body.cancel().catch(() => {});
    throw new Error(`CAR ${cid} exceeds max size limit (>${maxBytes} bytes)`);
  }

  // Opened first: a body that fails at once would otherwise leave an empty file.
  const file = await open(tempPath, "wx");
  let written = 0;
  let nextDiskCheck = DISK_RECHECK_BYTES;
  const body = res.body;
  await pipeline(
    async function* () {
      for await (const chunk of body) {
        written += chunk.byteLength;
        if (written > maxBytes)
          throw new Error(
            `CAR ${cid} exceeds max size limit (>${maxBytes} bytes)`,
          );
        if (free - written < minFreeBytes)
          throw new Error(
            `Insufficient disk space while downloading CAR ${cid}`,
          );
        if (written >= nextDiskCheck) {
          if ((await freeDiskBytes(carsDir)) < minFreeBytes)
            throw new Error(
              `Insufficient disk space while downloading CAR ${cid}`,
            );
          nextDiskCheck = written + DISK_RECHECK_BYTES;
        }
        yield chunk;
      }
    },
    file.createWriteStream(),
    { signal },
  );
  if (written === 0)
    throw new Error(`IPFS gateway returned empty CAR for ${cid}`);
}

async function completeDownload(
  carsDir: string,
  cid: string,
  gateway: string,
  path: string,
  options: RequireBaselineOptions = {},
) {
  const send = options.fetch ?? fetch;
  const minFreeBytes = options.minFreeBytes ?? DEFAULT_MIN_FREE_BYTES;
  const maxBytes = options.maxBytes ?? DEFAULT_MAX_BYTES;
  let size = (await lstat(path)).size;
  let nextDiskCheck = size;
  return completeCar(
    path,
    cid,
    (part, signal) => send(gatewayUrl(gateway, part), { signal }),
    {
      signal: AbortSignal.timeout(options.timeoutMs ?? DEFAULT_TIMEOUT_MS),
      waitMs: options.waitMs,
      room: async (bytes) => {
        size += bytes;
        if (size > maxBytes)
          throw new Error(
            `CAR ${cid} exceeds max size limit (>${maxBytes} bytes)`,
          );
        if (size < nextDiskCheck) return;
        nextDiskCheck = size + DISK_RECHECK_BYTES;
        if ((await freeDiskBytes(carsDir)) < minFreeBytes)
          throw new Error(
            `Insufficient disk space while completing CAR ${cid}`,
          );
      },
    },
  );
}

/** The verified local copy of a CAR, or null. */
export async function localBaseline(
  work: string,
  cid: string,
  cli: Cli,
  { previousOutput, minFreeBytes }: RequireBaselineOptions = {},
): Promise<string | null> {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const destPath = join(carsDir, `${cid}.car`);
  const existing = await lstatOrNull(destPath);
  if (existing) {
    if (!existing.isFile())
      throw new Error(`Cached CAR is not a regular file: ${destPath}`);
    if (existing.size > 0) {
      const checked = await validateCar(carsDir, destPath, cid, cli);
      if (checked.ok) return destPath;
    }
  }
  const path = await unpackCar(carsDir, cid, cli, minFreeBytes);
  if (path) return path;

  // Upgrade from a pre-cache node. The last output may be an unrelated
  // dry run, so only adopt it after checking the entire CAR against Atlas.
  if (previousOutput) {
    const file = await lstatOrNull(previousOutput);
    if (file?.isFile() && file.size > 0) {
      try {
        await cacheCandidate(work, previousOutput, cid, cli);
        return destPath;
      } catch (error) {
        if (!(error instanceof InvalidCar)) throw error;
      }
    }
  }
  return null;
}

export async function requireBaseline(
  work: string,
  cid: string,
  cli: Cli,
  gateway?: string,
  options?: RequireBaselineOptions,
): Promise<string> {
  return (
    (await localBaseline(work, cid, cli, options)) ??
    (await downloadBaseline(work, cid, cli, gateway, options))
  );
}

export async function downloadBaseline(
  work: string,
  cid: string,
  cli: Cli,
  gateway?: string,
  options?: RequireBaselineOptions,
): Promise<string> {
  assertSafeCid(cid);
  const carsDir = await ensureCarsDir(work);
  const destPath = join(carsDir, `${cid}.car`);
  // A configured gateway is used alone. Otherwise each default is tried in
  // turn. A failed download or a copy that fails validation moves on to the
  // next one; problems on this machine stop at once.
  const gateways = gateway ? [gateway] : DEFAULT_IPFS_GATEWAYS;
  const partialPath = join(carsDir, `.partial-${cid}.car`);
  const commit = (path: string) =>
    commitValidatedCar(carsDir, path, destPath, cid, cli).catch((error) => {
      if (error instanceof InvalidCar) return error;
      throw error;
    });
  const failures: string[] = [];
  for (const base of gateways) {
    const tempPath = join(carsDir, `.download-${randomUUID()}.car`);
    let failure: unknown;
    try {
      if (!(await lstatOrNull(partialPath))?.isFile()) {
        try {
          await downloadCarFromGateway(carsDir, cid, base, tempPath, options);
        } catch (error) {
          failure = error;
        }
        failure ??= await commit(tempPath);
        if (!failure) return destPath;
        if (!isHopeless(failure) && (await lstatOrNull(tempPath))?.size)
          await rename(tempPath, partialPath);
      }
    } finally {
      await unlink(tempPath).catch(() => {});
    }
    // A gateway can cut a large CAR off. What it sent is good, and it serves the
    // rest in parts. An attempt that fails leaves its file to the next one.
    if (await lstatOrNull(partialPath)) {
      let asked = 0;
      let keep = true;
      try {
        try {
          asked = await completeDownload(
            carsDir,
            cid,
            base,
            partialPath,
            options,
          );
          keep = false;
        } catch (error) {
          keep = !(error instanceof NotACar || isHopeless(error));
          if (!(error instanceof NotACar)) failure = error;
        }
        // If nothing was missing, this is what just failed the check.
        if (!keep && (asked || !failure)) failure = await commit(partialPath);
      } finally {
        if (!keep) await unlink(partialPath).catch(() => {});
      }
      if (!failure) return destPath;
    }
    if (gateways.length === 1 || isLocalFailure(failure)) throw failure;
    failures.push(new URL(base).host + ": " + errorMessage(failure));
  }
  throw new Error(
    `IPFS gateway GET /ipfs/${cid} failed on every gateway: ` +
      failures.join("; "),
  );
}

const errorMessage = (error: unknown) =>
  error instanceof Error ? error.message : String(error);
// Another gateway cannot help when this machine is out of disk space.
const isLocalFailure = (error: unknown) =>
  /Insufficient disk space/.test(errorMessage(error));
// More of the same CAR cannot help either.
const isHopeless = (error: unknown) =>
  isLocalFailure(error) || /exceeds max size/.test(errorMessage(error));

export async function pruneCars(
  work: string,
  keep: ReadonlySet<string>,
  retentionDays: number,
  now: number,
  mayDelete?: () => Promise<boolean>,
): Promise<void> {
  for (const cid of keep) assertSafeCid(cid);
  if (!Number.isFinite(retentionDays) || retentionDays < 0)
    throw new Error(`Invalid retentionDays: ${retentionDays}`);
  if (!Number.isFinite(now) || now < 0)
    throw new Error(`Invalid now timestamp: ${now}`);

  if (!(await lstatOrNull(join(work, "cars")))) return;
  const carsDir = await ensureCarsDir(work);

  const metaPath = join(carsDir, RETIRED_META_FILE);
  await assertRegularOrMissing(metaPath, "CAR retirement metadata");
  await assertRegularOrMissing(
    metaPath + ".tmp",
    "CAR retirement metadata temp",
  );
  const prev = await readJson<Record<string, number>>(metaPath, {});
  if (
    !prev ||
    typeof prev !== "object" ||
    Array.isArray(prev) ||
    !Object.values(prev).every((t) => Number.isFinite(t) && t >= 0)
  ) {
    throw new Error(`Invalid CAR retirement metadata at ${metaPath}`);
  }

  const retentionMs = retentionDays * MS_PER_DAY;
  const next: Record<string, number> = {};

  for (const name of await readdir(carsDir)) {
    const filePath = join(carsDir, name);
    if (PARTIAL_RE.test(name)) {
      const file = await lstatOrNull(filePath);
      if (!file?.isFile() || now - file.mtimeMs < PARTIAL_MAX_AGE_MS) continue;
      if (mayDelete && !(await mayDelete())) return;
      mayDelete = undefined;
      await unlink(filePath).catch(ignoreEnoent);
      continue;
    }
    const cid = cachedCid(name);
    if (!cid || !SAFE_CID.test(cid)) continue;
    if (!(await lstatOrNull(filePath))?.isFile()) continue;
    if (keep.has(cid)) continue;

    const retiredAt = Object.hasOwn(prev, cid) ? prev[cid] : now;
    if (now - retiredAt >= retentionMs) {
      if (mayDelete && !(await mayDelete())) return;
      mayDelete = undefined;
      await unlink(filePath).catch(ignoreEnoent);
    } else next[cid] = retiredAt;
  }

  await writeJson(metaPath, next);
}
