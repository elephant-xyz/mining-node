import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import fsPromises, {
  access,
  mkdtemp,
  readdir,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { once } from "node:events";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/node-sqlite";
import {
  countyDbs,
  countyMigrated,
  isCurrentVersion,
  isWalResetSafe,
  openCountyDb,
  readAside,
  sharesSqliteLocks,
  syncCountyDb,
  threadsMayWrite,
  upgradeCountyDbs,
  type CountyDb,
} from "../src/county-db.ts";
import { migrations } from "../src/county-migrations.ts";
import { county } from "../src/county-schema.ts";
import { start } from "../src/main.ts";

async function tempRoot(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "county-db-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}
/** Stands in for a later release that ships one more migration. */
function release(t: TestContext, name: string, sql: string) {
  migrations[name] = sql;
  t.after(() => delete migrations[name]);
}
const latest = Object.keys(migrations).at(-1)!;
const ADD_NOTE = "ALTER TABLE `county` ADD `note` text;";
const columns = (db: CountyDb) =>
  db.$client
    .prepare("SELECT name FROM pragma_table_info('county')")
    .all()
    .map((c) => c.name);
/** Starts a node whose port is taken, so it can never get past listening. */
async function startNode(t: TestContext, root: string) {
  const taken = createServer().listen(0, "127.0.0.1");
  t.after(() => taken.close());
  await once(taken, "listening");
  const { port } = taken.address() as AddressInfo;
  const config = join(root, "config.yaml");
  const storage = { provider: "filesystem", root: join(root, "archive") };
  await writeFile(
    config,
    JSON.stringify({ nodeId: "test", storage, counties: {} }),
  );
  return start({
    config,
    admin: "http://127.0.0.1:1",
    ingress: "http://127.0.0.1:1",
    port,
    serviceOptions: { root },
  });
}
const backups = (root: string) =>
  readdir(join(root, "counties", "backups")).catch((): string[] => []);
const sacramento = {
  fips: "06067",
  state: "CA",
  county: "Sacramento",
  scriptCounty: "sacramento",
};

const durability = ({ $client }: CountyDb) => [
  $client.prepare("PRAGMA synchronous").get()!.synchronous,
  $client.prepare("PRAGMA fullfsync").get()!.fullfsync,
];
const NORMAL = [1, 0];

test("a county database keeps its data when it is opened again", async (t) => {
  const root = await tempRoot(t);
  const first = openCountyDb(root, "06067");
  assert.equal(
    (
      first.$client.prepare("PRAGMA journal_mode").get() as {
        journal_mode: string;
      }
    ).journal_mode,
    "wal",
  );
  assert.deepEqual(durability(first), NORMAL);
  // Moving the log into the file is rare, and must not undo what was flushed.
  assert.equal(
    first.$client.prepare("PRAGMA checkpoint_fullfsync").get()!
      .checkpoint_fullfsync,
    1,
  );
  // Keep temp B-tree subjournals off APFS, cache hot pages, and cap WAL size.
  assert.equal(first.$client.prepare("PRAGMA temp_store").get()!.temp_store, 2);
  assert.equal(
    first.$client.prepare("PRAGMA cache_size").get()!.cache_size,
    -65536,
  );
  assert.equal(
    first.$client.prepare("PRAGMA wal_autocheckpoint").get()!
      .wal_autocheckpoint,
    10000,
  );
  first.insert(county).values(sacramento).run();
  first.$client.close();

  const second = openCountyDb(root, "06067");
  t.after(() => second.$client.close());
  assert.equal(second.select().from(county).get()?.county, "Sacramento");
});

test("a sync flushes the WAL asynchronously without blocking reads, writes, or the event loop", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client[Symbol.dispose]());
  db.insert(county).values(sacramento).run();
  const reader = openCountyDb(root, "06067");
  t.after(() => reader.$client[Symbol.dispose]());
  reader.$client.exec("BEGIN");
  reader.select().from(county).all();
  // Behind the reader's snapshot, where a passive checkpoint does not get.
  db.update(county).set({ migratedAt: 1 }).run();
  const wal = db.$client.location()! + "-wal";
  const walDir = dirname(wal);

  const synced: [string, string][] = [];
  const { open } = fsPromises;
  let hold: PromiseWithResolvers<void> | undefined;
  let syncStarted: PromiseWithResolvers<void> | undefined;
  let failDirOnce = false;
  t.mock.method(
    fsPromises,
    "open",
    async (
      path: Parameters<typeof open>[0],
      flags?: Parameters<typeof open>[1],
    ) => {
      const handle = await open(path, flags);
      const realSync = handle.sync.bind(handle);
      handle.sync = async () => {
        if (String(path) === walDir && failDirOnce) {
          failDirOnce = false;
          throw Error("dir sync failed");
        }
        if (String(path) === wal && hold) {
          syncStarted?.resolve();
          await hold.promise;
        }
        await realSync();
        synced.push([String(path), String(flags ?? "r")]);
      };
      return handle;
    },
  );

  // If the initial parent-directory sync fails, the inode is not cached as synced.
  failDirOnce = true;
  await assert.rejects(() => syncCountyDb(db), /dir sync failed/);
  synced.length = 0;

  // Next sync flushes the WAL opened r+ (required for macOS F_FULLFSYNC) and
  // retries the parent directory sync while timers continue firing on the loop.
  hold = Promise.withResolvers();
  syncStarted = Promise.withResolvers();
  let syncResolved = false;
  const firstSync = syncCountyDb(db).then(() => {
    syncResolved = true;
  });
  await syncStarted.promise;
  await delay(5);
  assert.equal(
    syncResolved,
    false,
    "event loop ran timers while WAL sync was still in flight",
  );
  hold.resolve();
  await firstSync;
  hold = undefined;

  assert.deepEqual(synced, [
    [wal, "r+"],
    [walDir, "r"],
  ]);
  assert.deepEqual(durability(db), NORMAL);

  // Second sync on the same WAL inode skips the directory sync, and succeeds
  // even while another connection holds a write lock (no SQLITE_BUSY).
  synced.length = 0;
  const writer = openCountyDb(root, "06067");
  t.after(() => writer.$client[Symbol.dispose]());
  writer.$client.exec("BEGIN IMMEDIATE");
  await syncCountyDb(db);
  writer.$client.exec("ROLLBACK");

  assert.deepEqual(synced, [[wal, "r+"]]);
  assert.deepEqual(durability(db), NORMAL);

  // Reopening after close creates a fresh WAL inode, which gets dir-synced again.
  reader.$client.exec("ROLLBACK");
  reader.$client.close();
  writer.$client.close();
  db.$client.close();
  synced.length = 0;
  const reopened = openCountyDb(root, "06067");
  t.after(() => reopened.$client.close());
  reopened.update(county).set({ migratedAt: 2 }).run();
  await syncCountyDb(reopened);
  assert.deepEqual(synced, [
    [wal, "r+"],
    [walDir, "r"],
  ]);
});

test("a sync fails closed inside a transaction, on a closed or missing DB/WAL, or on I/O failure", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client[Symbol.dispose]());

  // Freshly opened DB already has its WAL initialized and syncs cleanly.
  await syncCountyDb(db);
  assert.deepEqual(durability(db), NORMAL);

  // Cannot sync uncommitted work inside an open transaction.
  db.$client.exec("BEGIN");
  await assert.rejects(() => syncCountyDb(db), /inside a transaction/);
  db.$client.exec("ROLLBACK");
  assert.deepEqual(durability(db), NORMAL);

  // Underlying I/O failure propagates and closes the handle.
  db.insert(county).values(sacramento).run();
  let closedHandle = false;
  const { open } = fsPromises;
  const mockOpen = t.mock.method(
    fsPromises,
    "open",
    async (
      path: Parameters<typeof open>[0],
      flags?: Parameters<typeof open>[1],
    ) => {
      const handle = await open(path, flags);
      const realClose = handle.close.bind(handle);
      handle.sync = async () => {
        throw Error("disk full");
      };
      handle.close = async () => {
        closedHandle = true;
        return realClose();
      };
      return handle;
    },
  );
  await assert.rejects(() => syncCountyDb(db), /disk full/);
  mockOpen.mock.restore();
  assert.equal(closedHandle, true);
  assert.deepEqual(durability(db), NORMAL);

  // Missing -wal while the database is open fails closed.
  const walGone = openCountyDb(root, "12031");
  t.after(() => walGone.$client[Symbol.dispose]());
  walGone
    .insert(county)
    .values({ ...sacramento, fips: "12031" })
    .run();
  await rm(walGone.$client.location()! + "-wal");
  await assert.rejects(() => syncCountyDb(walGone), { code: "ENOENT" });

  // Unlinking -wal mid-sync (during handle.sync or dir.sync) also fails closed.
  const walRaced = openCountyDb(root, "12086");
  t.after(() => walRaced.$client[Symbol.dispose]());
  walRaced
    .insert(county)
    .values({ ...sacramento, fips: "12086" })
    .run();
  const racedWal = walRaced.$client.location()! + "-wal";
  const mockRace = t.mock.method(
    fsPromises,
    "open",
    async (
      path: Parameters<typeof open>[0],
      flags?: Parameters<typeof open>[1],
    ) => {
      const handle = await open(path, flags);
      if (String(path) === dirname(racedWal)) {
        const realSync = handle.sync.bind(handle);
        handle.sync = async () => {
          await realSync();
          await rm(racedWal);
        };
      }
      return handle;
    },
  );
  await assert.rejects(() => syncCountyDb(walRaced), { code: "ENOENT" });
  mockRace.mock.restore();

  // Replacing -wal with a new inode between syncs on the same open connection fails closed.
  const walSwapped = openCountyDb(root, "12099");
  t.after(() => walSwapped.$client[Symbol.dispose]());
  walSwapped
    .insert(county)
    .values({ ...sacramento, fips: "12099" })
    .run();
  await syncCountyDb(walSwapped);
  const swappedWal = walSwapped.$client.location()! + "-wal";
  await rm(swappedWal);
  await writeFile(swappedWal, "");
  await assert.rejects(() => syncCountyDb(walSwapped), /WAL inode changed/);

  // Missing .sqlite while -wal remains also fails closed.
  const dbGone = openCountyDb(root, "12057");
  t.after(() => dbGone.$client[Symbol.dispose]());
  dbGone
    .insert(county)
    .values({ ...sacramento, fips: "12057" })
    .run();
  await rm(dbGone.$client.location()!);
  await assert.rejects(() => syncCountyDb(dbGone), { code: "ENOENT" });

  // Closed connection fails loudly.
  db.$client.close();
  await assert.rejects(() => syncCountyDb(db), /closed/);
});

const execFileAsync = promisify(execFile);

/** Reads `migrated_at` from a copy of `.sqlite` taken by a separate process. */
async function readMainDbMigratedAt(root: string, fips: string) {
  const standalone = join(root, `snap-${Date.now()}-${Math.random()}.sqlite`);
  // Separate process avoids opening/closing the live .sqlite in-process, which
  // would cancel SQLite's POSIX fcntl advisory locks.
  await execFileAsync("cp", [
    join(root, "counties", fips + ".sqlite"),
    standalone,
  ]);
  const check = new DatabaseSync(standalone, { readOnly: true });
  try {
    return (
      check.prepare("SELECT migrated_at FROM county").get() as
        | { migrated_at: number | null }
        | undefined
    )?.migrated_at;
  } finally {
    check.close();
    await rm(standalone, { force: true });
  }
}

/** Writes until the log starts over, then once more; answers that last value. */
async function restartLog(db: CountyDb) {
  const write = (migratedAt: number) =>
    db.update(county).set({ migratedAt }).run();
  const checkpoint = db.$client.prepare("PRAGMA wal_checkpoint(PASSIVE)");
  const deadline = Date.now() + 5000;
  for (let i = 100; ; i++) {
    write(i);
    const { log } = checkpoint.get() as { log: number };
    if (log >= 0 && log < 100) return (write(i + 1), i + 1);
    assert.ok(Date.now() < deadline);
    await delay(25);
  }
}

test("isWalResetSafe gates concurrent checkpointing on patched SQLite versions", () => {
  for (const unsafe of [
    "3.44.5",
    "3.45.0",
    "3.50.4",
    "3.50.6",
    "3.51.0",
    "3.51.2",
  ])
    assert.equal(isWalResetSafe(unsafe), false, unsafe);
  for (const safe of ["3.44.6", "3.50.7", "3.51.3", "3.54.1", "4.0.0"])
    assert.equal(isWalResetSafe(safe), true, safe);
});

test("countyDbs enables background checkpointing by default and rejects get() after close()", async (t) => {
  const root = await tempRoot(t);
  const timer = t.mock.method(globalThis, "setInterval");
  const defaults = countyDbs(root);
  const first = defaults.get("06067");
  const { v } = first.$client.prepare("SELECT sqlite_version() AS v").get() as {
    v: string;
  };
  assert.equal(
    first.$client.prepare("PRAGMA checkpoint_fullfsync").get()!
      .checkpoint_fullfsync,
    1,
  );
  assert.equal(
    first.$client.prepare("PRAGMA wal_autocheckpoint").get()!
      .wal_autocheckpoint,
    10000,
  );
  assert.deepEqual(
    timer.mock.calls.map((call) => call.arguments[1]),
    isWalResetSafe(v) ? [5000] : [],
  );
  first.insert(county).values(sacramento).run();
  await defaults.close();
  assert.throws(() => defaults.get("06067"), /closed/);
});

test("a long read leaves the main thread free and sees what was just written", async (t) => {
  const db = openCountyDb(await tempRoot(t), "12021");
  t.after(() => db.$client.close());
  db.insert(county)
    .values({
      fips: "12021",
      state: "FL",
      county: "Collier",
      scriptCounty: "x",
    })
    .run();
  const slow = db
    .select({
      fips: county.fips,
      counted: sql<number>`(WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL
        SELECT i + 1 FROM n WHERE i < 3000000) SELECT count(*) FROM n)`,
    })
    .from(county);
  let ticks = 0;
  const timer = setInterval(() => ticks++, 5);
  t.after(() => clearInterval(timer));
  assert.deepEqual(await readAside(db, slow), [["12021", 3000000]]);
  assert.ok(ticks > 5, `the main thread ran ${ticks} times`);
  await assert.rejects(
    readAside(db, { toSQL: () => ({ sql: "SELECT missing", params: [] }) }),
    /no such column/,
  );
});

test("countyDbs checkpoints WAL off the main thread without blocking readers, writers, or syncs", async (t) => {
  const root = await tempRoot(t);
  const seed = openCountyDb(root, "06067");
  const { v } = seed.$client.prepare("SELECT sqlite_version() AS v").get() as {
    v: string;
  };
  seed.insert(county).values(sacramento).run();
  seed.$client.close();
  if (!isWalResetSafe(v)) {
    t.skip(`SQLite ${v} is affected by the WAL-reset bug`);
    return;
  }

  const waitForMigratedAt = async (expected: number) => {
    const deadline = Date.now() + 5000;
    let last: number | null | undefined;
    while (Date.now() < deadline) {
      last = await readMainDbMigratedAt(root, "06067");
      if (last === expected) return;
      await delay(20);
    }
    assert.equal(last, expected);
  };

  const dbs = countyDbs(root, { checkpointBytes: 1, checkpointIntervalMs: 20 });
  t.after(() => dbs.close());
  const db = dbs.get("06067");
  const wal = db.$client.location()! + "-wal";

  // Commit row 41 and wait deterministically for background PASSIVE to land it
  // in the main .sqlite file while the connection remains open.
  db.update(county).set({ migratedAt: 41 }).run();
  await waitForMigratedAt(41);

  // Hold a reader snapshot at 41, commit 42 and 43 behind it, and run
  // syncCountyDb concurrently: PASSIVE stays blocked by the reader without
  // marking the WAL complete, while writes and syncs proceed unblocked.
  const reader = openCountyDb(root, "06067");
  t.after(() => reader.$client[Symbol.dispose]());
  reader.$client.exec("BEGIN");
  assert.equal(reader.select().from(county).get()?.migratedAt, 41);
  db.update(county).set({ migratedAt: 42 }).run();
  db.update(county).set({ migratedAt: 43 }).run();
  await syncCountyDb(db);
  await delay(80);
  assert.equal(await readMainDbMigratedAt(root, "06067"), 41);
  reader.$client.exec("COMMIT");
  reader.$client.close();

  // Once the reader finishes, the next sweep backfills row 43 into .sqlite.
  await waitForMigratedAt(43);

  // After PASSIVE publishes backfill completion, a foreground write starts the
  // log over. The file keeps its size: making it longer again is slow on APFS.
  const grown = 5 * 1024 * 1024;
  db.run(sql`CREATE TABLE filler AS SELECT zeroblob(${grown}) AS x`);
  const lastWritten = await restartLog(db);
  assert.ok((await fsPromises.stat(wal)).size > grown);

  // Closing immediately after a write cleanly awaits any in-flight checkpoint.
  await dbs.close();
  assert.equal(await readMainDbMigratedAt(root, "06067"), lastWritten);
});

test("a long WAL file with few new frames is not checkpointed", async (t) => {
  const memory = new DatabaseSync(":memory:");
  const { old } = memory
    .prepare("SELECT sqlite_version() < '3.51' AS old")
    .get()!;
  memory.close();
  if (old || !threadsMayWrite()) return t.skip("SQLite is too old");
  const root = await tempRoot(t);
  const checkpointBytes = 1024 * 1024;
  const dbs = countyDbs(root, { checkpointBytes, checkpointIntervalMs: 20 });
  t.after(() => dbs.close());
  const db = dbs.get("06067");
  db.insert(county).values(sacramento).run();
  db.run(sql`CREATE TABLE filler AS SELECT zeroblob(${checkpointBytes}) AS x`);
  const lastWritten = await restartLog(db);
  await delay(200);
  assert.notEqual(await readMainDbMigratedAt(root, "06067"), lastWritten);
});

test("a county counts as migrated only once its marker is saved, and asking creates nothing", async (t) => {
  const root = await tempRoot(t);
  assert.equal(countyMigrated(root, "06067"), false);
  await assert.rejects(access(join(root, "counties")), { code: "ENOENT" });

  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  assert.equal(countyMigrated(root, "06067"), false);
  db.insert(county).values(sacramento).run();
  assert.equal(countyMigrated(root, "06067"), false);
  db.update(county).set({ migratedAt: 1 }).run();
  assert.equal(countyMigrated(root, "06067"), true);
});

test("starting the node brings existing databases up to date", async (t) => {
  const root = await tempRoot(t);
  const before = openCountyDb(root, "06067");
  before.insert(county).values(sacramento).run();
  before.$client.close();
  release(t, "20990101000000_note", ADD_NOTE);

  await assert.rejects(startNode(t, root), /EADDRINUSE/);

  // Read with the plain driver: openCountyDb must not get the credit.
  const file = new DatabaseSync(join(root, "counties", "06067.sqlite"));
  t.after(() => file.close());
  assert.deepEqual(
    { ...file.prepare("SELECT fips, note FROM county").get() },
    {
      fips: "06067",
      note: null,
    },
  );
});

test("a failed migration leaves the database as it was and stops the start", async (t) => {
  const root = await tempRoot(t);
  const before = openCountyDb(root, "06067");
  before.insert(county).values(sacramento).run();
  const contents = [columns(before), before.select().from(county).all()];
  before.$client.close();
  release(t, "20990101000000_note", ADD_NOTE);
  release(
    t,
    "20990102000000_broken",
    "ALTER TABLE `county` ADD `extra` text;--> statement-breakpoint\nALTER TABLE `missing` ADD `x` text;",
  );

  await assert.rejects(startNode(t, root), /06067.*no such table: missing/s);

  delete migrations["20990101000000_note"];
  delete migrations["20990102000000_broken"];
  const after = openCountyDb(root, "06067");
  t.after(() => after.$client.close());
  assert.deepEqual(
    [columns(after), after.select().from(county).all()],
    contents,
  );
});

test("a database is backed up before it changes, and only then", async (t) => {
  const root = await tempRoot(t);
  // Left open, so its row is still in the write-ahead log and not in the file.
  const before = openCountyDb(root, "06067");
  t.after(() => before.$client.close());
  before.insert(county).values(sacramento).run();

  await upgradeCountyDbs(root);
  assert.deepEqual(await backups(root), []);

  release(t, "20990101000000_note", ADD_NOTE);
  await upgradeCountyDbs(root);
  assert.deepEqual(await backups(root), [`06067-${latest}.sqlite`]);
  const copy = new DatabaseSync(
    join(root, "counties", "backups", `06067-${latest}.sqlite`),
  );
  t.after(() => copy.close());
  const saved = drizzle({ client: copy });
  assert.deepEqual(
    columns(saved),
    columns(before).filter((c) => c !== "note"),
  );
  assert.equal(saved.select().from(county).get()?.county, "Sacramento");
});

test("a backup is whole while a reader holds a part of the database in its log", async (t) => {
  const root = await tempRoot(t);
  const before = openCountyDb(root, "06067");
  t.after(() => before.$client.close());
  const reader = new DatabaseSync(join(root, "counties", "06067.sqlite"));
  t.after(() => reader.close());
  reader.exec("BEGIN; SELECT count(*) FROM county");
  reader.prepare("SELECT count(*) FROM county").get();
  before.insert(county).values(sacramento).run();
  release(t, "20990101000000_note", ADD_NOTE);
  await upgradeCountyDbs(root);
  const [name] = await backups(root);
  const copy = new DatabaseSync(join(root, "counties", "backups", name));
  t.after(() => copy.close());
  assert.equal(
    drizzle({ client: copy }).select().from(county).get()?.county,
    "Sacramento",
  );
});

test("a backup that cannot be made stops the migration", async (t) => {
  const root = await tempRoot(t);
  openCountyDb(root, "06067").$client.close();
  const file = join(root, "counties", "06067.sqlite");
  const before = await readFile(file);
  release(t, "20990101000000_note", ADD_NOTE);

  await assert.rejects(
    upgradeCountyDbs(root, async () => 100_000),
    /06067.*free/,
  );
  // A file where the backup folder belongs.
  await rm(join(root, "counties", "backups"), { recursive: true });
  await writeFile(join(root, "counties", "backups"), "");
  await assert.rejects(upgradeCountyDbs(root), /06067/);
  assert.deepEqual(await readFile(file), before);
});

test("a damaged or foreign file is refused and left alone", async (t) => {
  const root = await tempRoot(t);
  openCountyDb(root, "06067").$client.close();
  const file = join(root, "counties", "06067.sqlite");
  const ours = await readFile(file);
  release(t, "20990101000000_note", ADD_NOTE);

  const other = join(root, "other.sqlite");
  const foreign = new DatabaseSync(other);
  foreign.exec("CREATE TABLE loans (id text)");
  foreign.close();

  for (const [bytes, reason] of [
    [Buffer.from("not a database at all"), /06067.*not a database/s],
    [Buffer.alloc(0), /06067.*not a county database/],
    [await readFile(other), /06067.*not a county database/],
    [ours.subarray(0, -4096), /06067.*malformed/],
  ] as const) {
    await writeFile(file, bytes);
    await assert.rejects(upgradeCountyDbs(root), reason);
    assert.throws(() => openCountyDb(root, "06067"), /06067/);
    assert.deepEqual(await readFile(file), bytes);
  }
  assert.deepEqual(await backups(root), []);
});

test("the previous release still works on an updated database", async (t) => {
  const root = await tempRoot(t);
  openCountyDb(root, "06067").$client.close();
  release(t, "20990101000000_note", ADD_NOTE);
  await upgradeCountyDbs(root);
  assert.equal(countyMigrated(root, "06067"), false);

  delete migrations["20990101000000_note"];
  await upgradeCountyDbs(root);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  db.insert(county)
    .values({ ...sacramento, migratedAt: 1 })
    .run();
  assert.equal(countyMigrated(root, "06067"), true);
  assert.equal((await backups(root)).length, 1);
});

test("only the newest backups of each county are kept, once an update succeeds", async (t) => {
  const root = await tempRoot(t);
  for (const fips of ["06067", "12031"])
    openCountyDb(root, fips).$client.close();
  for (const day of [1, 2, 3]) {
    release(
      t,
      `2099010${day}000000_v${day}`,
      `ALTER TABLE \`county\` ADD \`v${day}\` text;`,
    );
    await upgradeCountyDbs(root);
  }
  const held = await backups(root);
  assert.equal(held.length, 6);

  release(t, "20990104000000_v4", "ALTER TABLE `missing` ADD `x` text;");
  await assert.rejects(upgradeCountyDbs(root), /06067/);
  for (const file of held) assert.ok((await backups(root)).includes(file));

  migrations["20990104000000_v4"] = ADD_NOTE;
  await upgradeCountyDbs(root);
  assert.deepEqual(
    (await backups(root)).sort(),
    ["06067", "12031"].flatMap((fips) =>
      ["20990101000000_v1", "20990102000000_v2", "20990103000000_v3"].map(
        (name) => `${fips}-${name}.sqlite`,
      ),
    ),
  );
});

test("opening never changes tables, except to create a new county", async (t) => {
  const root = await tempRoot(t);
  openCountyDb(root, "06067").$client.close();
  release(t, "20990101000000_note", ADD_NOTE);
  assert.throws(() => openCountyDb(root, "06067"), /06067.*restart the node/);

  // What a crash during creation leaves behind.
  await writeFile(join(root, "counties", "12031.sqlite.new"), "half written");
  const fresh = openCountyDb(root, "12031");
  t.after(() => fresh.$client.close());
  assert.ok(columns(fresh).includes("note"));
});

test("a county whose file went missing is not started over", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  db.insert(county).values(sacramento).run();
  const file = join(root, "counties", "06067.sqlite");
  await rm(file);

  assert.throws(() => openCountyDb(root, "06067"), /06067.*missing/);
  assert.equal(existsSync(file), false);
});

// The previous release must still run on an updated database, so a migration may
// only add. One statement per breakpoint: Drizzle silently skips a second one.
const ADDS = [
  /^CREATE TABLE `\w+` \([^;]*\);$/,
  /^CREATE INDEX [^;]*;$/,
  /^ALTER TABLE `\w+` ADD (?![^;]*NOT NULL)[^;]*;$/,
  /^ALTER TABLE `\w+` ADD [^;]* DEFAULT [^;]*;$/,
];
function notAdditive(sql: string) {
  return sql
    .split("--> statement-breakpoint")
    .map((statement) => statement.trim())
    .filter((statement) => {
      // On an older table, the previous release could insert duplicates.
      const unique = /^CREATE UNIQUE INDEX `\w+` ON (`\w+`)[^;]*;$/.exec(
        statement,
      );
      return unique
        ? !sql.includes(`CREATE TABLE ${unique[1]}`)
        : !ADDS.some((allowed) => allowed.test(statement));
    });
}

test("the check for additive migrations rejects what breaks the previous release", () => {
  for (const sql of [
    "ALTER TABLE `county` ADD `a` text;",
    "ALTER TABLE `county` ADD `a` integer DEFAULT 3 NOT NULL;",
    "CREATE INDEX `i` ON `county` (`state`);",
    "CREATE TABLE `t` (\n\t`a` text NOT NULL\n);\n--> statement-breakpoint\nCREATE UNIQUE INDEX `i` ON `t` (`a`);",
  ])
    assert.deepEqual(notAdditive(sql), []);
  for (const sql of [
    "ALTER TABLE `county` ADD `a` integer NOT NULL;",
    "ALTER TABLE `county` DROP COLUMN `differences`;",
    "ALTER TABLE `county` RENAME COLUMN `a` TO `b`;",
    "ALTER TABLE `__new_county` RENAME TO `county`;",
    "INSERT INTO `__new_county`(`fips`) SELECT `fips` FROM `county`;",
    "DROP TABLE `county`;",
    "DROP INDEX `records_dataset`;",
    "PRAGMA foreign_keys=OFF;",
    "CREATE UNIQUE INDEX `i` ON `county` (`state`);",
    "ALTER TABLE `county` ADD `a` text; DROP TABLE `county`;",
  ])
    assert.deepEqual(notAdditive(sql), [sql]);
});

test("every migration only adds tables, columns and indexes", () => {
  for (const [name, sql] of Object.entries(migrations))
    assert.deepEqual(notAdditive(sql), [], name);
});

test("isCurrentVersion reuses its prepared statement per database connection and reflects live updates", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  const commitA = "a".repeat(40);
  const commitB = "b".repeat(40);
  db.insert(county)
    .values({ ...sacramento, configCommit: commitA })
    .run();

  const prepare = t.mock.method(db.$client, "prepare");
  assert.equal(isCurrentVersion(db, { configCommit: commitA }), true);
  assert.equal(isCurrentVersion(db, { configCommit: commitB }), false);
  db.transaction((tx) => {
    assert.equal(isCurrentVersion(tx, { configCommit: commitA }), true);
    assert.equal(isCurrentVersion(tx, { configCommit: commitB }), false);
  });
  const countyPrepares = prepare.mock.calls.filter((call) =>
    String(call.arguments[0]).includes("county"),
  ).length;
  assert.equal(
    countyPrepares,
    1,
    `expected 1 prepared county query across repeated db/tx calls, got ${countyPrepares}`,
  );

  // Updating configCommit is immediately observed through the cached statement.
  db.update(county).set({ configCommit: commitB }).run();
  assert.equal(isCurrentVersion(db, { configCommit: commitA }), false);
  assert.equal(isCurrentVersion(db, { configCommit: commitB }), true);
});

test("the node knows a SQLite whose locks all threads share, such as Homebrew's", () => {
  assert.equal(
    sharesSqliteLocks(["DEFAULT_MEMSTATUS=0", "THREADSAFE=1"]),
    false,
  );
  assert.equal(sharesSqliteLocks(["THREADSAFE=1"]), true);
  assert.equal(
    sharesSqliteLocks(["DEFAULT_MEMSTATUS=0", "ENABLE_MEMORY_MANAGEMENT"]),
    true,
  );
  // The official builds, which bring their own SQLite.
  if (!(
    "node_shared_sqlite" in process.config.variables &&
    process.config.variables.node_shared_sqlite
  ))
    assert.equal(sharesSqliteLocks(), false);
});
