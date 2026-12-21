import assert from "node:assert/strict";
import { access, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { countyMigrated, openCountyDb } from "../src/county-db.ts";
import { county } from "../src/county-schema.ts";

async function tempRoot(t: TestContext) {
  const root = await mkdtemp(join(tmpdir(), "county-db-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}
const sacramento = {
  fips: "06067",
  state: "CA",
  county: "Sacramento",
  scriptCounty: "sacramento",
};

test("a county database keeps its data when it is opened again", async (t) => {
  const root = await tempRoot(t);
  const first = openCountyDb(root, "06067");
  first.insert(county).values(sacramento).run();
  first.$client.close();

  const second = openCountyDb(root, "06067");
  t.after(() => second.$client.close());
  assert.equal(second.select().from(county).get()?.county, "Sacramento");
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
