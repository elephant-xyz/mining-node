import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { drizzle } from "drizzle-orm/node-sqlite";
import { migrate } from "drizzle-orm/node-sqlite/migrator";
import { migrations } from "./county-migrations.ts";
import { assertFips } from "./input-state.ts";

export type CountyDb = ReturnType<typeof openCountyDb>;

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

/** Opens the county's database, creating it or bringing its tables up to date. */
export function openCountyDb(root: string, fips: string) {
  assertFips(fips);
  mkdirSync(join(root, "counties"), { recursive: true });
  const client = new DatabaseSync(countyDbPath(root, fips), {
    timeout: 5000,
  });
  try {
    // macOS needs fullfsync for a commit to survive a power loss.
    client.exec(
      "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA fullfsync = ON;",
    );
    const db = drizzle({ client });
    applyMigrations(db);
    return db;
  } catch (e) {
    client.close();
    throw e;
  }
}

// Drizzle reads migrations from a folder; releases carry them as code.
function applyMigrations(db: Parameters<typeof migrate>[0]) {
  const folder = mkdtempSync(join(tmpdir(), "county-migrations-"));
  try {
    for (const [name, sql] of Object.entries(migrations)) {
      mkdirSync(join(folder, name));
      writeFileSync(join(folder, name, "migration.sql"), sql);
    }
    migrate(db, { migrationsFolder: folder });
  } finally {
    rmSync(folder, { recursive: true, force: true });
  }
}
