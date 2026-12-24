import {
  closeSync,
  existsSync,
  fsyncSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { backup, DatabaseSync } from "node:sqlite";
import { drizzle } from "drizzle-orm/node-sqlite";
import { migrate } from "drizzle-orm/node-sqlite/migrator";
import { migrations } from "./county-migrations.ts";
import { county } from "./county-schema.ts";
import { availableBytesAt, type DiskProbe } from "./disk-pressure.ts";
import { assertFips } from "./input-state.ts";

export type CountyDb = ReturnType<typeof openCountyDb>;

const BACKUPS_KEPT = 3;
// WAL + NORMAL stays corruption-proof without running a synchronous F_FULLFSYNC
// on the event loop for every record commit. Moving the log into the file is
// rare and overwrites the log, so macOS needs the full sync there.
const WAL_NORMAL =
  "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA checkpoint_fullfsync = ON;";
const SYNC = "PRAGMA synchronous = FULL; PRAGMA fullfsync = ON;";
// For commits that must survive power loss. macOS needs fullfsync for that.
export const DURABLE = "PRAGMA journal_mode = WAL; " + SYNC;

const countyDbPath = (root: string, fips: string) =>
  join(root, "counties", fips + ".sqlite");

const migrated = new Set<string>();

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
  get: () => { now: string | null } | undefined;
};
const currentVersionQueries = new WeakMap<object, CurrentVersionQuery>();

/**
 * False for work that still carries a configuration the county has left. Ask in
 * the transaction that writes, so nothing is stored under the old version.
 */
export function isCurrentVersion(
  db: Pick<CountyDb, "select">,
  configCommit: string,
): boolean {
  const key = countyDbClient(db);
  let stmt = currentVersionQueries.get(key);
  if (!stmt) {
    stmt = db.select({ now: county.configCommit }).from(county).prepare();
    currentVersionQueries.set(key, stmt);
  }
  const row = stmt.get();
  return !row?.now || row.now === configCommit;
}

/**
 * Puts everything committed so far on disk, where a power cut cannot undo it.
 * Call it before deleting files that the stored results were made from.
 *
 * SQLite syncs the log when a commit adds to it, so this has to write. Updating
 * a row to what it already holds adds nothing, but setting user_version, which
 * nothing else uses, always does. A passive checkpoint is no substitute: it
 * skips the sync, without saying so, while another connection is reading.
 */
export function syncCountyDb({ $client }: Pick<CountyDb, "$client">) {
  let syncError: unknown;
  let failed = false;
  try {
    $client.exec(SYNC + " PRAGMA user_version = 0;");
  } catch (e) {
    failed = true;
    syncError = e;
  }
  try {
    $client.exec("PRAGMA fullfsync = OFF; PRAGMA synchronous = NORMAL;");
  } catch (restoreError) {
    if (!failed) throw restoreError;
    throw new AggregateError(
      [syncError, restoreError],
      `${syncError instanceof Error ? syncError.message : String(syncError)} (also failed to restore NORMAL durability)`,
    );
  }
  if (failed) throw syncError;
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
    return drizzle({ client });
  } catch (e) {
    client?.close();
    throw countyError(fips, e);
  }
}

export type CountyDbs = ReturnType<typeof countyDbs>;

/** Opens each county's database once and keeps it open. */
export function countyDbs(root: string) {
  const open = new Map<string, CountyDb>();
  return {
    migrated: (fips: string) => countyMigrated(root, fips),
    get(fips: string) {
      const db = open.get(fips) ?? openCountyDb(root, fips);
      open.set(fips, db);
      return db;
    },
    close() {
      for (const db of open.values()) db.$client.close();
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
  const client = new DatabaseSync(join(dir, fips + ".sqlite"), {
    timeout: 5000,
  });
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
    await backUp(client, saved, probe);
    applyMigrations(client);
    removeOldBackups(backups, fips);
    console.log(`County database ${fips} updated, previous copy in ${saved}`);
  } finally {
    client.close();
  }
}

async function backUp(client: DatabaseSync, path: string, probe: DiskProbe) {
  // One copy, and as much again for what the migration writes.
  const { needed } = client
    .prepare(
      "SELECT 2 * page_count * page_size AS needed FROM pragma_page_count, pragma_page_size",
    )
    .get() as { needed: number };
  const free = await probe(dirname(path));
  if (free < needed)
    throw Error(`updating needs ${needed} bytes free, only ${free} are left`);
  const partial = path + ".partial";
  rmSync(partial, { force: true });
  try {
    await backup(client, partial);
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

function moveIntoPlace(from: string, to: string) {
  renameSync(from, to);
  const dir = openSync(dirname(to), "r");
  try {
    fsyncSync(dir);
  } finally {
    closeSync(dir);
  }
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
