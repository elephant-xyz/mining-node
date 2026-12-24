import assert from "node:assert/strict";
import { existsSync, statSync } from "node:fs";
import {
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
import { join } from "node:path";
import { constants, DatabaseSync } from "node:sqlite";
import { test, type TestContext } from "node:test";
import { drizzle } from "drizzle-orm/node-sqlite";
import {
  countyMigrated,
  isCurrentVersion,
  openCountyDb,
  syncCountyDb,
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
  first.insert(county).values(sacramento).run();
  first.$client.close();

  const second = openCountyDb(root, "06067");
  t.after(() => second.$client.close());
  assert.equal(second.select().from(county).get()?.county, "Sacramento");
});

test("a sync commits with full durability even while another connection reads", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  db.insert(county).values(sacramento).run();
  const reader = openCountyDb(root, "06067");
  t.after(() => reader.$client.close());
  reader.$client.exec("BEGIN");
  reader.select().from(county).all();
  // Behind the reader's snapshot, where a passive checkpoint does not get.
  db.update(county).set({ migratedAt: 1 }).run();
  const wal = join(root, "counties", "06067.sqlite-wal");

  // Twice: a write that changes nothing would leave the log as it is, and
  // SQLite only syncs the log when a commit adds to it.
  for (let i = 0; i < 2; i++) {
    const before = statSync(wal).size;
    const pragmas: string[] = [];
    db.$client.setAuthorizer((action, name, value) => {
      if (action === constants.SQLITE_PRAGMA) pragmas.push(`${name}=${value}`);
      return constants.SQLITE_OK;
    });
    syncCountyDb(db);
    db.$client.setAuthorizer(null);

    assert.ok(statSync(wal).size > before, "nothing was committed to the log");
    assert.deepEqual(pragmas, [
      "synchronous=FULL",
      "fullfsync=ON",
      "user_version=0",
      "fullfsync=OFF",
      "synchronous=NORMAL",
    ]);
    assert.deepEqual(durability(db), NORMAL);
  }
});

test("a sync that fails says so and leaves later writes fast", async (t) => {
  const root = await tempRoot(t);
  const db = openCountyDb(root, "06067");
  t.after(() => db.$client.close());
  const writer = openCountyDb(root, "06067");
  t.after(() => writer.$client.close());
  writer.$client.exec("BEGIN IMMEDIATE");
  db.$client.exec("PRAGMA busy_timeout = 0");

  assert.throws(() => syncCountyDb(db), /locked/);
  assert.deepEqual(durability(db), NORMAL);
  writer.$client.exec("ROLLBACK");

  // SQLite cannot change `synchronous` halfway through a transaction.
  db.$client.exec("BEGIN");
  assert.throws(() => syncCountyDb(db), /inside a transaction/);
  db.$client.exec("ROLLBACK");
  assert.deepEqual(durability(db), NORMAL);

  // If restoring NORMAL also fails, both errors are preserved.
  const syncErr = Error("disk full");
  const restoreErr = Error("i/o error");
  let call = 0;
  assert.throws(
    () =>
      syncCountyDb({
        $client: {
          exec() {
            throw call++ === 0 ? syncErr : restoreErr;
          },
        } as unknown as CountyDb["$client"],
      }),
    (err: unknown) => {
      assert.ok(err instanceof AggregateError);
      assert.deepEqual(err.errors, [syncErr, restoreErr]);
      assert.match(err.message, /disk full/);
      return true;
    },
  );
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
  assert.equal(isCurrentVersion(db, commitA), true);
  assert.equal(isCurrentVersion(db, commitB), false);
  db.transaction((tx) => {
    assert.equal(isCurrentVersion(tx, commitA), true);
    assert.equal(isCurrentVersion(tx, commitB), false);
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
  assert.equal(isCurrentVersion(db, commitA), false);
  assert.equal(isCurrentVersion(db, commitB), true);
});
