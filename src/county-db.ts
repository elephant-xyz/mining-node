import { execFile } from "node:child_process";
import {
  closeSync,
  constants,
  existsSync,
  fsyncSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  promises as fsPromises,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { backup, DatabaseSync } from "node:sqlite";
import { promisify } from "node:util";
import { Worker } from "node:worker_threads";
import { and, eq, sql, type Query } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-sqlite";
import { migrate } from "drizzle-orm/node-sqlite/migrator";
import { migrations } from "./county-migrations.ts";
import { scriptsOf, type CountyPlan } from "./county-plan.ts";
import { county, sources } from "./county-schema.ts";
import { availableBytesAt, type DiskProbe } from "./disk-pressure.ts";
import { assertFips } from "./input-state.ts";

export type CountyDb = ReturnType<typeof openCountyDb>;

const BACKUPS_KEPT = 3;
const CHECKPOINT_WAL_BYTES = 16 * 1024 * 1024;
const CHECKPOINT_INTERVAL_MS = 5000;
const JOURNAL_SIZE_LIMIT = 64 * 1024 * 1024;
// Runs PASSIVE only (never acquires WAL_WRITE_LOCK) off the main JS event loop
// so APFS F_FULLFSYNC checkpoints never stall Node or foreground writers.
const CHECKPOINT_WORKER = `
import { existsSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { parentPort } from "node:worker_threads";
parentPort.on("message", ({ path, minBytes }) => {
  if (!existsSync(path)) {
    parentPort.postMessage({ path, complete: true });
    return;
  }
  try {
    using client = new DatabaseSync(path, { timeout: 0 });
    client.exec("PRAGMA checkpoint_fullfsync = ON;");
    // The file keeps its size when the log starts over, so ask how full it is.
    // SQLite before 3.51 does not know NOOP and checkpoints right away.
    const { log } = client.prepare("PRAGMA wal_checkpoint(NOOP)").get();
    if (log >= 0 && log * 4096 < minBytes) {
      parentPort.postMessage({ path, complete: true });
      return;
    }
    const p = client.prepare("PRAGMA wal_checkpoint(PASSIVE)").get();
    parentPort.postMessage({
      path,
      complete: !!p && p.busy === 0 && p.log >= 0 && p.checkpointed === p.log,
    });
  } catch (e) {
    parentPort.postMessage({
      path,
      complete: false,
      error: e instanceof Error ? e.message : String(e),
    });
  }
});
`;
// WAL + NORMAL stays corruption-proof without running a synchronous F_FULLFSYNC
// on the event loop for every record commit. Moving the log into the file (and
// restarting the WAL header) needs checkpoint_fullfsync = ON on macOS. Keep temp
// B-tree subjournals in memory, give each county a 64 MB page cache, and raise
// the foreground auto-checkpoint threshold to 40 MB behind the 16 MiB background
// worker. The -wal file stays that long: on APFS a write that extends a file
// waits for every fsync in progress on the disk, a write over old frames does not.
const WAL_NORMAL = `PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA checkpoint_fullfsync = ON; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -65536; PRAGMA wal_autocheckpoint = 10000; PRAGMA journal_size_limit = ${JOURNAL_SIZE_LIMIT};`;
// For commits that must survive power loss. macOS needs fullfsync for that.
export const DURABLE =
  "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA fullfsync = ON;";

/**
 * SQLite's WAL-reset bug (fixed in 3.51.3 and backported to 3.50.7 and 3.44.6)
 * can skip committed frames when another thread checkpoints concurrently with writers.
 */
export function isWalResetSafe(version: string): boolean {
  const [major, minor, patch] = version.split(".").map(Number);
  return (
    major > 3 ||
    (major === 3 &&
      (minor > 51 ||
        (minor === 51 && patch >= 3) ||
        (minor === 50 && patch >= 7) ||
        (minor === 44 && patch >= 6)))
  );
}

/**
 * Whether all threads share locks in this SQLite, although each has a database
 * of its own: it counts every allocation or keeps one page cache for all. More
 * threads then make the node slower. Homebrew's does both, Node.js's own none.
 */
export function sharesSqliteLocks(options = compileOptions()): boolean {
  return (
    !options.includes("DEFAULT_MEMSTATUS=0") ||
    options.includes("ENABLE_MEMORY_MANAGEMENT")
  );
}

function compileOptions(): string[] {
  using client = new DatabaseSync(":memory:");
  return client
    .prepare("PRAGMA compile_options")
    .all()
    .map((row) => String(row.compile_options));
}

const countyDbPath = (root: string, fips: string) =>
  join(root, "counties", fips + ".sqlite");

const migrated = new Set<string>();
const syncedWalInodes = new WeakMap<CountyDb["$client"], string>();
let runtimeWalResetSafe: boolean | undefined;
/**
 * Whether several threads may write and checkpoint one database. Checked against
 * SELECT sqlite_version() (not compile-time process.versions.sqlite) because
 * Homebrew node@24 dynamically links libsqlite3 on macOS.
 */
export function threadsMayWrite(): boolean {
  if (runtimeWalResetSafe === undefined) {
    using client = new DatabaseSync(":memory:");
    const { v } = client.prepare("SELECT sqlite_version() AS v").get() as {
      v: string;
    };
    runtimeWalResetSafe = isWalResetSafe(v);
  }
  return runtimeWalResetSafe;
}

/**
 * Whether the county's old progress has been moved into its database. Until
 * then its work must stand still and must not open the database for writing:
 * calls queued by the previous release arrive before the migration has run.
 */
export function countyMigrated(root: string, fips: string): boolean {
  assertFips(fips);
  const path = countyDbPath(root, fips);
  if (migrated.has(path)) return true;
  if (!existsSync(path)) return false;
  const client = new DatabaseSync(path, { readOnly: true, timeout: 5000 });
  try {
    const done = client
      .prepare("SELECT 1 FROM county WHERE migrated_at IS NOT NULL")
      .get();
    if (done) migrated.add(path);
    return !!done;
  } finally {
    client.close();
  }
}

export function countyDbClient(db: object): object {
  if ("$client" in db && db.$client && typeof db.$client === "object")
    return db.$client;
  return (db as { session?: { client?: object } }).session?.client ?? db;
}

type CurrentVersionQuery = {
  get: () => { now: string | null; scripts: string | null } | undefined;
};
const currentVersionQueries = new WeakMap<object, CurrentVersionQuery>();

/**
 * Says which scripts a county runs whose rows stayed under an older version. No
 * source has this id, and no version this name. A row and not a new column:
 * that would copy every county's database once more before the update.
 */
const scriptsRow = and(
  eq(sources.sourceId, ""),
  eq(sources.configCommit, sql`'scripts:' || ${county.configCommit}`),
);

/** Ask in a transaction. Clears what an earlier change left behind. */
export function setScripts(
  tx: Pick<CountyDb, "delete" | "insert">,
  { configCommit, scriptsCommit }: CountyPlan,
) {
  tx.delete(sources).where(eq(sources.sourceId, "")).run();
  if (scriptsCommit)
    tx.insert(sources)
      .values({
        sourceId: "",
        configCommit: "scripts:" + configCommit,
        progress: { configCommit: scriptsCommit },
      })
      .run();
}

/**
 * False for work that still carries a configuration the county has left. Ask in
 * the transaction that writes, so nothing is stored under the old version.
 */
export function isCurrentVersion(
  db: Pick<CountyDb, "select">,
  version: Pick<CountyPlan, "configCommit" | "scriptsCommit">,
): boolean {
  const key = countyDbClient(db);
  let stmt = currentVersionQueries.get(key);
  if (!stmt) {
    stmt = db
      .select({
        now: county.configCommit,
        scripts: sql<string | null>`${sources.progress} ->> 'configCommit'`,
      })
      .from(county)
      .leftJoin(sources, scriptsRow)
      .prepare();
    currentVersionQueries.set(key, stmt);
  }
  const row = stmt.get();
  if (!row?.now) return true;
  return (
    row.now === version.configCommit &&
    (row.scripts ?? row.now) === scriptsOf(version)
  );
}

/**
 * Puts everything committed so far on disk, where a power cut cannot undo it.
 * Call it before deleting files that the stored results were made from.
 *
 * Opens only the `-wal` file with `r+` (never the main `.sqlite` or `-shm`
 * files, whose POSIX fcntl locks would be dropped by `close()`) and calls
 * `FileHandle.sync()` asynchronously on the libuv threadpool, which issues
 * `F_FULLFSYNC` on macOS (with libuv's standard fallback on filesystems that
 * reject `F_FULLFSYNC`, matching SQLite's own `full_fsync`) without blocking
 * the JS event loop or acquiring SQLite's write lock. A passive checkpoint is
 * no substitute: it skips frames behind an active reader's snapshot.
 */
export async function syncCountyDb({ $client }: Pick<CountyDb, "$client">) {
  if (!$client.isOpen) throw Error("county database is closed");
  if ($client.isTransaction)
    throw Error("cannot sync county database inside a transaction");
  const dbPath = $client.location();
  if (!dbPath) return;
  const walPath = dbPath + "-wal";
  await fsPromises.access(dbPath);
  let dev: bigint;
  let ino: bigint;
  {
    await using handle = await fsPromises.open(walPath, "r+");
    await handle.sync();
    ({ dev, ino } = await handle.stat({ bigint: true }));
  }
  const inodeKey = `${dev}:${ino}`;
  const prior = syncedWalInodes.get($client);
  if (prior !== undefined && prior !== inodeKey)
    throw Error("county database WAL inode changed while connection was open");
  if (prior === undefined) {
    await using dir = await fsPromises.open(dirname(walPath), "r");
    await dir.sync();
  }
  const [liveWal] = await Promise.all([
    fsPromises.stat(walPath, { bigint: true }),
    fsPromises.access(dbPath),
  ]);
  if (liveWal.dev !== dev || liveWal.ino !== ino)
    throw Error("county database WAL was replaced during sync");
  syncedWalInodes.set($client, inodeKey);
}

const READER = `
import { DatabaseSync } from "node:sqlite";
import { parentPort, workerData } from "node:worker_threads";
const { path, sql, params, arrays, other } = workerData;
const client = new DatabaseSync(path, { readOnly: true, timeout: 5000 });
if (other) client.prepare("ATTACH ? AS other").run(other);
const query = client.prepare(sql);
query.setReturnArrays(arrays);
const rows = query.all(...params);
client.close();
parentPort.postMessage(rows);
`;

/** The one message of a thread that only counts or reads. */
export function answerOf<T>(worker: Worker, limitMs = 120_000) {
  return new Promise<T>((resolve, reject) => {
    // A stuck one must not hold up what waits for it. It ends only after the
    // SQLite call it is in, so do not wait for that.
    const limit = setTimeout(() => {
      reject(Error("The count took too long"));
      void worker.terminate();
    }, limitMs).unref();
    worker.once("message", resolve);
    worker.once("error", reject);
    worker.once("exit", () => {
      clearTimeout(limit);
      reject(Error("The count was stopped"));
    });
  });
}

/**
 * Runs a query in a thread of its own and returns the columns of each row. For
 * queries that read much of a table: from a busy disk that takes seconds, and
 * on the main thread everything else waits.
 * ponytail: one thread per call, about 11 MB each. Limit them if hundreds of
 * sources ever end a turn at once.
 */
export function readAside<Row extends unknown[]>(
  { $client }: Pick<CountyDb, "$client">,
  query: { toSQL(): Query },
): Promise<Row[]> {
  const { sql, params } = query.toSQL();
  return rowsAside($client, sql, params, true, 120_000);
}

/**
 * `readAside` for plain SQL. Its rows are objects unless `arrays` is set. A
 * query may search a whole catalog for a few rows, so it gets an hour. It can
 * use the tables of a second database as `other`.
 */
export function rowsAside<Row>(
  client: DatabaseSync,
  sql: string,
  params: unknown[],
  arrays = false,
  limitMs = 3_600_000,
  other?: DatabaseSync,
): Promise<Row[]> {
  return answerOf<Row[]>(
    new Worker(READER, {
      eval: true,
      workerData: {
        path: client.location(),
        sql,
        params,
        arrays,
        other: other?.location(),
      },
    }),
    limitMs,
  );
}

/** Opens the county's database, creating it on first use. */
export function openCountyDb(root: string, fips: string) {
  assertFips(fips);
  const path = countyDbPath(root, fips);
  let client: DatabaseSync | undefined;
  try {
    if (!existsSync(path)) create(path);
    client = new DatabaseSync(path, { timeout: 5000 });
    // Changing tables needs the database to itself, so only startup does it.
    if (!isCurrent(appliedMigrations(client)))
      throw Error("its tables are outdated, restart the node to update them");
    client.exec(WAL_NORMAL);
    // Ensure the WAL file is initialized so syncCountyDb can fail closed on ENOENT.
    client.prepare("SELECT 1 FROM sqlite_schema LIMIT 1").get();
    return drizzle({ client });
  } catch (e) {
    client?.close();
    throw countyError(fips, e);
  }
}

export type CountyDbs = ReturnType<typeof countyDbs>;

/**
 * Opens each county's database once, keeps it open, and checkpoints growing
 * WAL files off the main thread when the bundled SQLite is WAL-reset safe.
 */
export function countyDbs(
  root: string,
  options?: { checkpointBytes?: number; checkpointIntervalMs?: number },
) {
  const checkpointBytes = options?.checkpointBytes ?? CHECKPOINT_WAL_BYTES;
  const checkpointIntervalMs =
    options?.checkpointIntervalMs ?? CHECKPOINT_INTERVAL_MS;
  const open = new Map<string, CountyDb>();
  let worker: Worker | undefined;
  let timer: ReturnType<typeof setInterval> | undefined;
  let closed = false;
  let sweepPromise: Promise<void> | undefined;
  const pending = new Map<
    string,
    { stamp: string; done: () => void; promise: Promise<void> }
  >();
  const checkpointed = new Map<string, string>();

  const ensureWorker = () => {
    if (worker) return worker;
    const w = new Worker(CHECKPOINT_WORKER, { eval: true });
    w.on(
      "message",
      (msg: { path: string; complete: boolean; error?: string }) => {
        const job = pending.get(msg.path);
        if (!job) return;
        pending.delete(msg.path);
        if (msg.error !== undefined) {
          if (!closed)
            console.warn("County WAL checkpoint failed:", msg.path, msg.error);
        } else if (msg.complete) {
          checkpointed.set(msg.path, job.stamp);
        }
        job.done();
      },
    );
    w.on("error", (err) => {
      if (!closed) console.warn("County WAL checkpoint worker error:", err);
    });
    w.on("exit", () => {
      if (worker === w) worker = undefined;
      for (const job of pending.values()) job.done();
      pending.clear();
    });
    // Must be called after attaching the "message" listener, which re-refs the port.
    w.unref();
    worker = w;
    return w;
  };

  const sweep = () => {
    if (closed || sweepPromise) return;
    sweepPromise = (async () => {
      for (const db of open.values()) {
        if (closed) return;
        const dbPath = db.$client.isOpen ? db.$client.location() : null;
        if (!dbPath || pending.has(dbPath)) continue;
        let st;
        try {
          st = await fsPromises.stat(dbPath + "-wal", { bigint: true });
        } catch (e) {
          if ((e as NodeJS.ErrnoException).code !== "ENOENT" && !closed)
            console.warn("County WAL stat failed:", dbPath, e);
          continue;
        }
        if (closed || st.size < BigInt(checkpointBytes)) continue;
        const stamp = `${st.size}:${st.mtimeNs}`;
        if (checkpointed.get(dbPath) === stamp) continue;
        const { promise, resolve } = Promise.withResolvers<void>();
        pending.set(dbPath, { stamp, done: resolve, promise });
        try {
          ensureWorker().postMessage({
            path: dbPath,
            minBytes: checkpointBytes,
          });
        } catch (e) {
          pending.delete(dbPath);
          if (!closed)
            console.warn("County WAL checkpoint dispatch failed:", dbPath, e);
        }
      }
    })()
      .catch((e) => {
        if (!closed) console.warn("County WAL checkpoint sweep failed:", e);
      })
      .finally(() => {
        sweepPromise = undefined;
      });
  };

  return {
    migrated: (fips: string) => countyMigrated(root, fips),
    get(fips: string) {
      if (closed) throw Error("county databases are closed");
      let db = open.get(fips);
      if (!db) {
        db = openCountyDb(root, fips);
        if (threadsMayWrite() && !timer) {
          timer = setInterval(sweep, checkpointIntervalMs);
          timer.unref();
        }
        open.set(fips, db);
      }
      return db;
    },
    async close() {
      closed = true;
      clearInterval(timer);
      worker?.ref();
      await sweepPromise;
      await Promise.all([...pending.values()].map((p) => p.promise));
      if (worker) {
        const w = worker;
        worker = undefined;
        await w.terminate();
      }
      for (const db of open.values()) if (db.$client.isOpen) db.$client.close();
      open.clear();
    },
  };
}

/**
 * Brings every existing county database up to date, after backing it up.
 * Runs at startup, while nothing else has the databases open.
 */
export async function upgradeCountyDbs(
  root: string,
  probe: DiskProbe = availableBytesAt,
) {
  const dir = join(root, "counties");
  if (!existsSync(dir)) return;
  for (const file of readdirSync(dir).filter((f) => f.endsWith(".sqlite"))) {
    const fips = file.slice(0, -".sqlite".length);
    try {
      await upgrade(dir, fips, probe);
    } catch (e) {
      throw countyError(fips, e);
    }
  }
}

async function upgrade(dir: string, fips: string, probe: DiskProbe) {
  assertFips(fips);
  const path = join(dir, fips + ".sqlite");
  const open = () => new DatabaseSync(path, { timeout: 5000 });
  let client = open();
  try {
    const applied = appliedMigrations(client);
    // Also when nothing changes: closing it moves a leftover log into the file.
    client.exec(DURABLE);
    if (isCurrent(applied)) return;
    const backups = join(dir, "backups");
    mkdirSync(backups, { recursive: true });
    // Named after the tables it holds, so a retried start replaces its own
    // backup instead of filling the disk.
    const saved = join(backups, `${fips}-${applied.at(-1)}.sqlite`);
    const whole = await readyToBackUp(client, path, saved, probe);
    // Closing a file that is being copied would drop SQLite's locks on it.
    if (whole) client.close();
    await backUp(whole ? path : client, saved);
    if (whole) {
      client = open();
      client.exec(DURABLE);
    }
    applyMigrations(client);
    removeOldBackups(backups, fips);
    console.log(`County database ${fips} updated, previous copy in ${saved}`);
  } finally {
    if (client.isOpen) client.close();
  }
}

/**
 * Checks for space. Returns whether the file alone has everything, so that it
 * can be copied as it is: nobody writes to it now, but a reader may keep a part
 * in the log.
 */
async function readyToBackUp(
  client: DatabaseSync,
  path: string,
  saved: string,
  probe: DiskProbe,
) {
  const { bytes } = client
    .prepare(
      "SELECT page_count * page_size AS bytes FROM pragma_page_count, pragma_page_size",
    )
    .get() as { bytes: number };
  // One copy, and as much again for what the migration writes.
  const free = await probe(dirname(saved));
  if (free < 2 * bytes)
    throw Error(
      `updating needs ${2 * bytes} bytes free, only ${free} are left`,
    );
  const { busy } = client.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get()!;
  const log = statSync(path + "-wal", { throwIfNoEntry: false })?.size ?? 0;
  // SQLite tells what is wrong with a file of another size.
  return busy === 0 && log === 0 && statSync(path).size === bytes;
}

async function backUp(from: DatabaseSync | string, path: string) {
  const partial = path + ".partial";
  rmSync(partial, { force: true });
  try {
    // On APFS a clone takes no time. The start has a minute for all counties,
    // and SQLite's own backup needs longer than that for 20 GB.
    if (typeof from !== "string") await backup(from, partial);
    // Node copies every byte on a Mac, also with COPYFILE_FICLONE.
    else if (process.platform === "darwin")
      await promisify(execFile)("/bin/cp", ["-c", from, partial]);
    else await fsPromises.copyFile(from, partial, constants.COPYFILE_FICLONE);
    moveIntoPlace(partial, path);
  } finally {
    rmSync(partial, { force: true });
  }
}

function removeOldBackups(dir: string, fips: string) {
  // Migration names start with a timestamp, so the newest sort last.
  const old = readdirSync(dir)
    .filter((f) => f.startsWith(fips + "-") && f.endsWith(".sqlite"))
    .sort()
    .slice(0, -BACKUPS_KEPT);
  for (const file of old) rmSync(join(dir, file));
}

// Built under another name: a crash halfway must not leave a file that looks
// like a county whose data was lost.
function create(path: string) {
  // SQLite would replay an old log into the new file.
  if (existsSync(path + "-wal"))
    throw Error("the file is missing but its -wal file is still there");
  mkdirSync(dirname(path), { recursive: true });
  const fresh = path + ".new";
  rmSync(fresh, { force: true });
  const client = new DatabaseSync(fresh);
  try {
    applyMigrations(client);
  } finally {
    client.close();
  }
  moveIntoPlace(fresh, path);
}

function syncPathSync(path: string, flags: string) {
  const fd = openSync(path, flags);
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

function moveIntoPlace(from: string, to: string) {
  syncPathSync(from, "r+");
  renameSync(from, to);
  syncPathSync(dirname(to), "r");
}

/**
 * Applies all missing migrations in one transaction, or none of them.
 * Drizzle reads migrations from a folder; releases carry them as code.
 */
function applyMigrations(client: DatabaseSync) {
  const folder = mkdtempSync(join(tmpdir(), "county-migrations-"));
  try {
    for (const [name, sql] of Object.entries(migrations)) {
      mkdirSync(join(folder, name));
      writeFileSync(join(folder, name, "migration.sql"), sql);
    }
    migrate(drizzle({ client }), { migrationsFolder: folder });
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
}

function appliedMigrations(client: DatabaseSync) {
  const applied = client
    .prepare("SELECT 1 FROM sqlite_schema WHERE name = '__drizzle_migrations'")
    .get()
    ? client
        .prepare("SELECT name FROM __drizzle_migrations ORDER BY name")
        .all()
        .map((row) => String(row.name))
    : [];
  if (!applied.includes(Object.keys(migrations)[0]))
    throw Error("this is not a county database");
  return applied;
}

// A newer release may have applied more than this one knows. That is fine.
const isCurrent = (applied: string[]) =>
  Object.keys(migrations).every((name) => applied.includes(name));

// Drizzle's own message has only the SQL; the reason is in its cause.
function countyError(fips: string, e: unknown) {
  const { message, cause } = e as Error;
  const reason =
    cause instanceof Error ? `${message}: ${cause.message}` : message;
  return Error(`County database ${fips}: ${reason}`, { cause: e });
}
