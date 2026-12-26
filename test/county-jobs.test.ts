import assert from "node:assert/strict";
import { test } from "node:test";
import { threadsMayWrite } from "../src/county-db.ts";
import { countyJobs } from "../src/county-jobs.ts";
import {
  openMigratedCounty,
  pinalPlan,
  seedRecords,
  tmpRoot,
} from "./shared-input-harness.ts";

test("a county whose database is busy does not hold up the others", async (t) => {
  if (!threadsMayWrite()) return t.skip("no thread may write");
  const root = await tmpRoot(t, "county-jobs-");
  const plans = [
    pinalPlan(),
    { ...pinalPlan(), fips: "04019", county: "pima" },
  ];
  const dbs = plans.map((plan) => openMigratedCounty(t, root, plan));
  const ids: string[] = [];
  for (const [i, plan] of plans.entries())
    ids.push((await seedRecords(root, dbs[i], plan, ["P-1"]))[0]);
  const { job, close } = countyJobs(root, () => assert.fail("not here"));
  const c = { retryMs: 1000 } as never;
  const store = (i: number) =>
    job("storeResults", plans[i].fips, { c, plan: plans[i] }, ids[i], 0, [], 1);

  t.after(close);
  // Both threads run before one of them has to wait.
  await Promise.all([store(0), store(1)]);

  dbs[0].$client.exec("BEGIN IMMEDIATE");
  const both = [0, 1].map((i) => store(i).then(() => i));
  const first = await Promise.race(both).finally(() =>
    dbs[0].$client.exec("COMMIT"),
  );
  assert.equal(first, 1);
  await Promise.all(both);
  await close();
  await assert.rejects(store(0), /closed/);
});
