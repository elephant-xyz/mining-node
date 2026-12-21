import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { openCountyDb } from "../src/county-db.ts";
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
