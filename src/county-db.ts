import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { drizzle } from "drizzle-orm/node-sqlite";
import { migrate } from "drizzle-orm/node-sqlite/migrator";
import { migrations } from "./county-migrations.ts";
import { assertFips } from "./input-state.ts";

export type CountyDb = ReturnType<typeof openCountyDb>;

/** Opens the county's database, creating it or bringing its tables up to date. */
export function openCountyDb(root: string, fips: string) {
  assertFips(fips);
  mkdirSync(join(root, "counties"), { recursive: true });
  const client = new DatabaseSync(join(root, "counties", fips + ".sqlite"), {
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
